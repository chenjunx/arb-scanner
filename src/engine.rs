use std::collections::HashMap;
use std::sync::Arc;

use anyhow::Context;
use futures_util::StreamExt;
use log::info;
use tokio_stream::StreamMap;

use crate::market_data::orderbook::OrderBookLevels;
use crate::order_manager::types::OrderEvent;
use crate::strategy::{EngineStreamAction, Strategy, StrategySubscriber, SubscriptionManager};
use crate::topic::{BoxTopicStream, Topic, TopicBus};
use crate::types::{Quote, Symbol, Venue};

/// 套利引擎：编排器。持有所有策略共享的 [`SubscriptionManager`]，为每个策略订阅其名下的
/// `Topic::order_event`，调用 [`Strategy::init`] 让策略订阅初始行情（或取出 `DynamicSubscriber`
/// 在运行期动态增删订阅），然后各自独立跑一个 tokio task 驱动回调。
pub struct ArbitrageEngine {
    strategies: Vec<Box<dyn Strategy>>,
    pinned_symbols: HashMap<Venue, Vec<Symbol>>,
}

impl ArbitrageEngine {
    pub fn new(strategies: Vec<Box<dyn Strategy>>) -> Self {
        Self {
            strategies,
            pinned_symbols: HashMap::new(),
        }
    }

    /// 配置各交易所启动静态固定的合约集（纳入 `SubscriptionManager` 保底，永不被动态退订移除）。
    pub fn with_pinned_symbols(mut self, pinned_symbols: HashMap<Venue, Vec<Symbol>>) -> Self {
        self.pinned_symbols = pinned_symbols;
        self
    }

    /// 依次为每个策略订阅订单事件并调用 [`Strategy::init`]，全部成功后进入各自的事件循环；
    /// 任一策略初始化失败则返回错误、不启动任何策略。
    pub async fn run(self, bus: Arc<TopicBus>) -> anyhow::Result<()> {
        let sub_manager = SubscriptionManager::with_pinned(bus.clone(), self.pinned_symbols);

        // 订阅流不是 `Sync`，只按值持有、不跨 await 借用，否则 `run` 的 future 不是 `Send`。
        let mut prepared = Vec::with_capacity(self.strategies.len());
        for strategy in self.strategies {
            let order_events = bus.subscribe::<OrderEvent>(Topic::order_event(strategy.name().to_string()));
            let mut subscriber =
                StrategySubscriber::with_manager(bus.clone(), strategy.name().to_string(), sub_manager.clone());
            info!("strategy {}: init start", strategy.name());
            strategy
                .init(&mut subscriber)
                .await
                .with_context(|| format!("strategy {} init failed", strategy.name()))?;
            info!(
                "strategy {}: init done, subscribed {} initial quote/orderbook topics",
                strategy.name(),
                subscriber.topics().len()
            );
            let (dynamic, action_rx) = subscriber.into_dynamic();
            prepared.push((strategy, dynamic, action_rx, order_events));
        }

        let mut strategy_handles = Vec::new();
        for (strategy, dynamic, mut action_rx, mut order_events) in prepared {
            strategy_handles.push(tokio::spawn(async move {
                let mut quote_streams: StreamMap<Topic, BoxTopicStream<Quote>> = StreamMap::new();
                let mut order_book_streams: StreamMap<Topic, BoxTopicStream<OrderBookLevels>> = StreamMap::new();
                let mut actions_done = false;
                let mut order_events_done = false;

                while !(order_events_done
                    && actions_done
                    && quote_streams.is_empty()
                    && order_book_streams.is_empty())
                {
                    while let Ok(action) = action_rx.try_recv() {
                        apply_stream_action(action, &mut quote_streams, &mut order_book_streams);
                    }

                    tokio::select! {
                        action = action_rx.recv(), if !actions_done => match action {
                            Some(act) => apply_stream_action(act, &mut quote_streams, &mut order_book_streams),
                            None => actions_done = true,
                        },
                        quote = quote_streams.next(), if !quote_streams.is_empty() => {
                            if let Some((_, (topic, quote))) = quote
                                && dynamic.is_quote_active(&topic)
                            {
                                strategy.on_quote(&topic, &quote);
                            }
                        },
                        book = order_book_streams.next(), if !order_book_streams.is_empty() => {
                            if let Some((_, (topic, book))) = book
                                && dynamic.is_order_book_active(&topic)
                            {
                                strategy.on_order_book(&topic, &book);
                            }
                        },
                        event = order_events.next(), if !order_events_done => match event {
                            Some((_, event)) => strategy.on_order_event(&event),
                            None => order_events_done = true,
                        },
                    }
                }
            }));
        }

        for handle in strategy_handles {
            let _ = handle.await;
        }
        Ok(())
    }
}

fn apply_stream_action(
    action: EngineStreamAction,
    quote_streams: &mut StreamMap<Topic, BoxTopicStream<Quote>>,
    order_book_streams: &mut StreamMap<Topic, BoxTopicStream<OrderBookLevels>>,
) {
    match action {
        EngineStreamAction::AddQuote(topic, stream) => {
            quote_streams.insert(topic, stream);
        }
        EngineStreamAction::RemoveQuote(topic) => {
            quote_streams.remove(&topic);
        }
        EngineStreamAction::AddOrderBook(topic, stream) => {
            order_book_streams.insert(topic, stream);
        }
        EngineStreamAction::RemoveOrderBook(topic) => {
            order_book_streams.remove(&topic);
        }
    }
}
