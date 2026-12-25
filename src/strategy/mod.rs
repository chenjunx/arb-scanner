pub mod cross_exchange;
pub mod cross_funding;
pub mod kstar_store;
pub mod manual;
pub mod spread_wait;
pub mod subscription;
pub mod triangular;

use std::sync::Arc;

use async_trait::async_trait;
use futures_util::stream::select_all;
use rust_decimal::Decimal;
use tokio::sync::mpsc;

use crate::market_data::now_ms;
use crate::market_data::orderbook::OrderBookLevels;
use crate::order::types::{OrderAmount, OrderSide};
use crate::order_manager::types::{
    AnyOrderRequest, CancelRequest, OrderEvent, OrderKind, OrderRequest, TransferRequest,
};
use crate::report::ReportEvent;
use crate::topic::{BoxTopicStream, Topic, TopicBus};
use crate::types::{Quote, Symbol, Venue};

pub use subscription::{DynamicSubscriber, EngineStreamAction, MarketStreamKind, SubscriptionManager};

/// 某个 venue 的手续费配置，用于在计算套利收益时扣除成本。`maker_bps` 默认
/// 等于 `taker_bps`（未显式配置更优的挂单费率时，不擅自假设成本更低）。
#[derive(Debug, Clone, Copy)]
pub struct FeeSchedule {
    pub taker_bps: Decimal,
    pub maker_bps: Decimal,
}

impl FeeSchedule {
    pub fn new(taker_bps: impl Into<Decimal>) -> Self {
        let taker_bps = taker_bps.into();
        Self {
            taker_bps,
            maker_bps: taker_bps,
        }
    }

    /// 覆盖 maker 费率（挂单成交时实际适用的费率，通常低于 taker）。
    pub fn with_maker_bps(mut self, maker_bps: impl Into<Decimal>) -> Self {
        self.maker_bps = maker_bps.into();
        self
    }

    /// 买入时实际付出的价格 = ask * buy_multiplier（手续费推高实际成本）。
    pub fn buy_multiplier(&self) -> Decimal {
        Decimal::ONE + self.taker_bps / Decimal::from(10_000)
    }

    /// 卖出时实际收到的价格 = bid * sell_multiplier（手续费压低实际收益）。
    pub fn sell_multiplier(&self) -> Decimal {
        Decimal::ONE - self.taker_bps / Decimal::from(10_000)
    }

    /// 挂单(maker)买入时实际付出的价格 = ask * maker_buy_multiplier。
    pub fn maker_buy_multiplier(&self) -> Decimal {
        Decimal::ONE + self.maker_bps / Decimal::from(10_000)
    }

    /// 挂单(maker)卖出时实际收到的价格 = bid * maker_sell_multiplier。
    pub fn maker_sell_multiplier(&self) -> Decimal {
        Decimal::ONE - self.maker_bps / Decimal::from(10_000)
    }
}

#[derive(Debug, Clone)]
pub enum OpportunityKind {
    CrossExchange {
        symbol: Symbol,
        buy_venue: Venue,
        sell_venue: Venue,
    },
    Triangular {
        venue: Venue,
        legs: [Symbol; 3],
    },
}

#[derive(Debug, Clone)]
pub struct Opportunity {
    pub strategy: &'static str,
    pub kind: OpportunityKind,
    pub expected_profit_bps: Decimal,
    pub detail: String,
    pub ts_ms: u64,
}

/// [`Strategy::init`] 里订阅行情用的句柄。内部委托给绑定了当前策略名与共享
/// [`SubscriptionManager`] 的 [`DynamicSubscriber`]：
/// - 传统静态策略继续在 `init` 里调 `subscribe_quote` / `subscribe_order_book` 即可自动纳入多策略总管；
/// - 需要运行期动态增删订阅的策略可通过 [`Self::dynamic_handle`] 取得 [`DynamicSubscriber`] 在任意回调中使用。
pub struct StrategySubscriber {
    topics: Vec<Topic>,
    dynamic: DynamicSubscriber,
    action_rx: mpsc::UnboundedReceiver<EngineStreamAction>,
}

impl StrategySubscriber {
    pub fn new(bus: Arc<TopicBus>) -> Self {
        let manager = SubscriptionManager::new(bus.clone());
        Self::with_manager(bus, "anonymous", manager)
    }

    pub fn with_manager(
        bus: Arc<TopicBus>,
        strategy_id: impl Into<String>,
        manager: Arc<SubscriptionManager>,
    ) -> Self {
        let (dynamic, action_rx) = DynamicSubscriber::new(strategy_id.into(), bus, manager);
        Self {
            topics: Vec::new(),
            dynamic,
            action_rx,
        }
    }

    /// 获取可在策略整个运行期任意回调中动态订阅/退订行情的句柄。
    pub fn dynamic_handle(&self) -> DynamicSubscriber {
        self.dynamic.clone()
    }

    pub fn subscribe_quote(&mut self, topic: Topic) {
        let Topic::Quote { ref venue, ref symbol } = topic else {
            return;
        };
        if !self.dynamic.is_quote_active(&topic) {
            self.dynamic.subscribe_quote(venue.clone(), symbol.clone());
            self.topics.push(topic);
        }
    }

    pub fn subscribe_quotes(&mut self, topics: impl IntoIterator<Item = Topic>) {
        for topic in topics {
            self.subscribe_quote(topic);
        }
    }

    pub fn subscribe_order_book(&mut self, topic: Topic) {
        let Topic::OrderBook { ref venue, ref symbol } = topic else {
            return;
        };
        if !self.dynamic.is_order_book_active(&topic) {
            self.dynamic.subscribe_order_book(venue.clone(), symbol.clone());
            self.topics.push(topic);
        }
    }

    pub fn subscribe_order_books(&mut self, topics: impl IntoIterator<Item = Topic>) {
        for topic in topics {
            self.subscribe_order_book(topic);
        }
    }

    /// `init` 阶段直接通过 `StrategySubscriber` 订阅的行情 topic，按订阅顺序排列。
    pub fn topics(&self) -> &[Topic] {
        &self.topics
    }

    /// 供 `ArbitrageEngine` 取出动态句柄与流增删动作接收端（包含 `init` 阶段已排队的全部订阅流）。
    pub fn into_dynamic(self) -> (DynamicSubscriber, mpsc::UnboundedReceiver<EngineStreamAction>) {
        (self.dynamic, self.action_rx)
    }

    /// 把已订阅的行情/订单簿分别合并成一条静态流（兼容独立单测调用）。
    pub fn into_streams(mut self) -> (BoxTopicStream<Quote>, BoxTopicStream<OrderBookLevels>) {
        let mut quotes = Vec::new();
        let mut order_books = Vec::new();
        while let Ok(action) = self.action_rx.try_recv() {
            match action {
                EngineStreamAction::AddQuote(_, stream) => quotes.push(stream),
                EngineStreamAction::AddOrderBook(_, stream) => order_books.push(stream),
                EngineStreamAction::RemoveQuote(_) | EngineStreamAction::RemoveOrderBook(_) => {}
            }
        }
        (Box::pin(select_all(quotes)), Box::pin(select_all(order_books)))
    }
}

/// 套利策略扩展点：策略在 `init` 里通过 [`StrategySubscriber`] 订阅自己关心的
/// 行情，`ArbitrageEngine` 驱动这些行情流，收到行情后调用 `on_quote` 回调。
/// 策略维护内部状态（用内部可变性如 `Mutex`/`DashMap`），发现机会时直接打日志。
#[async_trait]
pub trait Strategy: Send + Sync {
    fn name(&self) -> &str;

    /// 启动初始化：`ArbitrageEngine::run` 在进入事件循环之前调用一次。策略在这里
    /// 通过 `subscriber` 订阅行情，并加载启动时需要的状态（拉取资金费率、恢复
    /// 未完结订单、预热缓存等）。`Topic::order_event(self.name())` 由引擎在调用
    /// `init` 之前自动订阅，策略不用自己订阅。
    ///
    /// 订阅是即时生效的，`init` 期间到达的订单事件/已订阅的行情会在事件循环开始
    /// 后依次送到 `on_order_event`/`on_quote`，不会丢；但 `init` 耗时过长时行情
    /// 可能因 broadcast 缓冲写满而被跳过(`Lagged`)，所以耗时操作尽量放在订阅之前。
    ///
    /// 返回 `Err` 时整个引擎不启动（`run` 直接返回该错误），避免带着半初始化的
    /// 状态上线交易。默认什么都不订阅、什么都不做。
    async fn init(&self, subscriber: &mut StrategySubscriber) -> anyhow::Result<()> {
        let _ = subscriber;
        Ok(())
    }

    /// 行情回调：收到订阅的 topic 行情时被调用。策略内部维护状态，发现机会时打日志。
    fn on_quote(&self, topic: &Topic, quote: &Quote);

    /// 订单簿回调：收到订阅的 `Topic::OrderBook` 快照时被调用。默认空实现——只有
    /// 需要多档深度(比如下单前的滑点/流动性判断)的策略才需要覆盖它并在 `init`
    /// 里通过 `subscriber.subscribe_order_book(s)` 订阅，其余策略不受影响。
    fn on_order_book(&self, topic: &Topic, book: &OrderBookLevels) {
        let _ = (topic, book);
    }

    /// 订单事件回调：引擎为策略订阅了 `Topic::order_event(self.name())`，
    /// 收到该策略名下任意订单的状态变化时被调用。默认空实现——只有需要被动
    /// 感知订单状态（更新内部状态/记日志/触发后续动作）的策略才需要覆盖它；
    /// 像 `cross_exchange.rs::try_execute` 那样"下单后原地等这一笔的终态"的
    /// 同步流程不受影响，那是另一条独立的临时订阅。
    fn on_order_event(&self, event: &OrderEvent) {
        let _ = event;
    }

    /// 策略构造时存下的 `TopicBus` 引用，供默认方法 `submit_order` 发布订单请求。
    fn bus(&self) -> &Arc<TopicBus>;

    /// 提交订单到风控层：拼好 `OrderRequest`（`strategy_id` 用 `self.name()`，
    /// `client_order_id` 未指定时自动生成，`order_id` 留空待 `RiskService` 分配），
    /// 发布到 `Topic::OrderSubmit`。调用方（各策略实现）只需要关心订单本身的信息，
    /// 不用管 bus/topic 细节。
    fn submit_order(
        &self,
        venue: Venue,
        symbol: Symbol,
        side: OrderSide,
        amount: OrderAmount,
        reduce_only: bool,
        client_order_id: Option<String>,
        group_id: Option<String>,
        metadata: Option<String>,
    ) {
        let client_order_id = client_order_id.unwrap_or_else(|| self.generate_client_order_id());
        let request = OrderRequest {
            strategy_id: self.name().to_string(),
            venue,
            symbol,
            side,
            amount,
            order_kind: OrderKind::Market,
            reduce_only,
            client_order_id: Some(client_order_id),
            group_id,
            metadata,
            order_id: None,
        };
        self.bus().publish(Topic::order_submit(), AnyOrderRequest::Trade(request));
    }

    /// 提交限价 IOC 单到风控层：与 `submit_order` 相同的字段/发布逻辑，
    /// 只是 `amount` 固定按基础币数量、`order_kind` 带上限价。
    #[allow(clippy::too_many_arguments)]
    fn submit_limit_ioc_order(
        &self,
        venue: Venue,
        symbol: Symbol,
        side: OrderSide,
        quantity: Decimal,
        price: Decimal,
        reduce_only: bool,
        client_order_id: Option<String>,
        group_id: Option<String>,
        metadata: Option<String>,
    ) {
        let client_order_id = client_order_id.unwrap_or_else(|| self.generate_client_order_id());
        let request = OrderRequest {
            strategy_id: self.name().to_string(),
            venue,
            symbol,
            side,
            amount: OrderAmount::Base(quantity),
            order_kind: OrderKind::LimitIoc { price },
            reduce_only,
            client_order_id: Some(client_order_id),
            group_id,
            metadata,
            order_id: None,
        };
        self.bus().publish(Topic::order_submit(), AnyOrderRequest::Trade(request));
    }

    /// 提交 GTC 限价单到风控层：与 `submit_limit_ioc_order` 相同的字段/发布
    /// 逻辑，只是 `order_kind` 换成 `Limit`（挂单直到主动撤单或完全成交）。
    /// `post_only=true` 时订单若会立即吃单，交易所直接拒绝/取消。
    #[allow(clippy::too_many_arguments)]
    fn submit_limit_order(
        &self,
        venue: Venue,
        symbol: Symbol,
        side: OrderSide,
        quantity: Decimal,
        price: Decimal,
        post_only: bool,
        reduce_only: bool,
        client_order_id: Option<String>,
        group_id: Option<String>,
        metadata: Option<String>,
    ) {
        let client_order_id = client_order_id.unwrap_or_else(|| self.generate_client_order_id());
        let request = OrderRequest {
            strategy_id: self.name().to_string(),
            venue,
            symbol,
            side,
            amount: OrderAmount::Base(quantity),
            order_kind: OrderKind::Limit { price, post_only },
            reduce_only,
            client_order_id: Some(client_order_id),
            group_id,
            metadata,
            order_id: None,
        };
        self.bus().publish(Topic::order_submit(), AnyOrderRequest::Trade(request));
    }

    /// 撤销一笔已提交的订单（通常是 `submit_limit_order` 挂出的 GTC 单）。
    /// 发布 `CancelRequest` 到 `Topic::order_cancel()`，真正的撤单执行和终态
    /// 确认由 `ExecutionService`/`OrderManager` 完成，策略只管发起请求。
    fn cancel_order(
        &self,
        venue: Venue,
        client_order_id: String,
        group_id: Option<String>,
        metadata: Option<String>,
    ) {
        let request = CancelRequest {
            strategy_id: self.name().to_string(),
            venue,
            client_order_id,
            group_id,
            metadata,
        };
        self.bus().publish(Topic::order_cancel(), request);
    }

    /// 提交划转单到风控层：在 `from_venue` 提币 `amount` 数量的 `symbol.base`，
    /// 划转到 `to_venue`；成功后仓位自动更新（由 ExecutionService 在提币成功时调用
    /// PositionManager::on_transfer 完成）。
    fn submit_transfer(
        &self,
        from_venue: Venue,
        to_venue: Venue,
        symbol: Symbol,
        amount: Decimal,
        network: Option<String>,
        dry_run: bool,
        client_order_id: Option<String>,
        group_id: Option<String>,
        metadata: Option<String>,
    ) {
        let client_order_id = client_order_id.unwrap_or_else(|| self.generate_client_order_id());
        let request = TransferRequest {
            strategy_id: self.name().to_string(),
            from_venue,
            to_venue,
            symbol,
            amount,
            network,
            dry_run,
            client_order_id: Some(client_order_id),
            group_id,
            metadata,
            order_id: None,
        };
        self.bus().publish(Topic::order_submit(), AnyOrderRequest::Transfer(request));
    }

    /// 发布策略状态快照到 `Topic::report()`，`ReportTracker` 订阅后按策略名只保留
    /// 最新一份，下次出报告时作为一节输出(标题用 `self.name()`)。没有订阅者时
    /// 消息直接丢弃，不影响策略。
    fn publish_report_snapshot(&self, body: String) {
        self.bus().publish(Topic::report(), ReportEvent::snapshot(self.name(), self.name(), body));
    }

    /// 发布即时通知事件到 `Topic::report()`，`ReportTracker` 收到后立即分发给所有已注册的
    /// `ReportChannel`（如 `LogChannel` / `TelegramChannel`），不参与快照覆盖、不等待定时周期。
    fn publish_report_notification(&self, title: String, body: String) {
        self.bus()
            .publish(Topic::report(), ReportEvent::notification(self.name(), title, body));
    }

    /// 生成 client_order_id，带随机后缀避免同一策略在同一毫秒内提交多笔订单时
    /// 撞车（`RiskService` 不再兜底生成，见 `risk_service.rs` 的改动）。
    fn generate_client_order_id(&self) -> String {
        format!("{}-{}-{:05}", self.name(), now_ms(), rand::random::<u32>() % 100000)
    }
}
