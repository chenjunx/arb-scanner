//! 策略模块内部的多策略行情订阅总管（[`SubscriptionManager`]）与运行期动态订阅句柄（[`DynamicSubscriber`]）。
//!
//! 职责边界：
//! - 汇总引擎内所有策略（静态 `init` 订阅与运行期动态增删订阅）对各 `(venue, symbol)` 的需求；
//! - 按 `(strategy_id, MarketStreamKind)` 记名登记（外加启动配置的静态 `pinned` 保底集），
//!   保证某策略退订或重复退订绝不误伤仍在使用同一合约的其他策略；
//! - 仅当某个 `venue` 的全局生效合约集合真正发生变化时，向 [`TopicBus`] 发布
//!   `Topic::VenueSubscription { venue }`，驱动下游 WS 行情源与 `MarketDataCache`。

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex};

use tokio::sync::mpsc;

use crate::market_data::orderbook::OrderBookLevels;
use crate::topic::{BoxTopicStream, Topic, TopicBus};
use crate::types::{Quote, Symbol, Venue, VenueSubscription};

/// 策略订阅的行情流类别：同一策略可独立订阅/退订 BBO `Quote` 与多档 `OrderBook`，互不干扰。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MarketStreamKind {
    Quote,
    OrderBook,
}

#[derive(Default)]
struct ManagerState {
    /// 每个 `venue` 下各 `symbol` 当前的记名订阅者集合：`(strategy_id, kind)`。
    subscribers: HashMap<Venue, HashMap<Symbol, HashSet<(String, MarketStreamKind)>>>,
    /// 每个 `venue` 最近一次已广播到总线的生效合约集，用于过滤无变化的重复通知。
    published: HashMap<Venue, Arc<BTreeSet<Symbol>>>,
}

/// 策略模块的多策略订阅总管：由 `ArbitrageEngine` 统一持有并在所有策略间共享。
pub struct SubscriptionManager {
    bus: Arc<TopicBus>,
    pinned: HashMap<Venue, BTreeSet<Symbol>>,
    state: Mutex<ManagerState>,
}

impl SubscriptionManager {
    pub fn new(bus: Arc<TopicBus>) -> Arc<Self> {
        Self::with_pinned(bus, HashMap::new())
    }

    pub fn with_pinned(bus: Arc<TopicBus>, pinned: HashMap<Venue, Vec<Symbol>>) -> Arc<Self> {
        let pinned_sets: HashMap<Venue, BTreeSet<Symbol>> = pinned
            .into_iter()
            .map(|(venue, syms)| (venue, syms.into_iter().collect()))
            .collect();
        let initial_published: HashMap<Venue, Arc<BTreeSet<Symbol>>> = pinned_sets
            .iter()
            .map(|(venue, set)| (venue.clone(), Arc::new(set.clone())))
            .collect();
        Arc::new(Self {
            bus,
            pinned: pinned_sets,
            state: Mutex::new(ManagerState {
                subscribers: HashMap::new(),
                published: initial_published,
            }),
        })
    }

    /// 查询某 `venue` 当前合并后的期望订阅合约集快照。
    pub fn desired_symbols(&self, venue: &Venue) -> Arc<BTreeSet<Symbol>> {
        let guard = self.state.lock().unwrap();
        if let Some(current) = guard.published.get(venue) {
            return current.clone();
        }
        Arc::new(self.pinned.get(venue).cloned().unwrap_or_default())
    }

    /// 为指定策略批量登记订阅：单次锁内合并全部合约，仅在 `venue` 全局生效集合扩大时向总线广播一次。
    pub fn subscribe(
        &self,
        strategy_id: &str,
        venue: &Venue,
        symbols: &[Symbol],
        kind: MarketStreamKind,
    ) {
        if symbols.is_empty() {
            return;
        }
        let to_publish = {
            let mut guard = self.state.lock().unwrap();
            let venue_map = guard.subscribers.entry(venue.clone()).or_default();
            for sym in symbols {
                venue_map
                    .entry(sym.clone())
                    .or_default()
                    .insert((strategy_id.to_string(), kind));
            }
            self.recompute_if_changed(&mut guard, venue)
        };
        if let Some(desired) = to_publish {
            self.bus.publish(
                Topic::venue_subscription(venue.clone()),
                VenueSubscription::new(desired),
            );
        }
    }

    /// 为指定策略批量注销订阅：仅当某合约不再被任何策略需要（且不在 `pinned` 中）时移出生效集合并向总线广播一次。
    pub fn unsubscribe(
        &self,
        strategy_id: &str,
        venue: &Venue,
        symbols: &[Symbol],
        kind: MarketStreamKind,
    ) {
        if symbols.is_empty() {
            return;
        }
        let to_publish = {
            let mut guard = self.state.lock().unwrap();
            if let Some(venue_map) = guard.subscribers.get_mut(venue) {
                let tag = (strategy_id.to_string(), kind);
                for sym in symbols {
                    if let Some(holders) = venue_map.get_mut(sym) {
                        holders.remove(&tag);
                        if holders.is_empty() {
                            venue_map.remove(sym);
                        }
                    }
                }
            }
            self.recompute_if_changed(&mut guard, venue)
        };
        if let Some(desired) = to_publish {
            self.bus.publish(
                Topic::venue_subscription(venue.clone()),
                VenueSubscription::new(desired),
            );
        }
    }

    fn recompute_if_changed(
        &self,
        guard: &mut ManagerState,
        venue: &Venue,
    ) -> Option<Arc<BTreeSet<Symbol>>> {
        let mut next: BTreeSet<Symbol> = self.pinned.get(venue).cloned().unwrap_or_default();
        if let Some(venue_map) = guard.subscribers.get(venue) {
            for (sym, holders) in venue_map {
                if !holders.is_empty() {
                    next.insert(sym.clone());
                }
            }
        }
        let changed = match guard.published.get(venue) {
            Some(prev) => **prev != next,
            None => !next.is_empty(),
        };
        if changed {
            let arc = Arc::new(next);
            guard.published.insert(venue.clone(), arc.clone());
            Some(arc)
        } else {
            None
        }
    }
}

/// 发往 `ArbitrageEngine` 单策略事件循环的流增删动作。
pub enum EngineStreamAction {
    AddQuote(Topic, BoxTopicStream<Quote>),
    RemoveQuote(Topic),
    AddOrderBook(Topic, BoxTopicStream<OrderBookLevels>),
    RemoveOrderBook(Topic),
}

#[derive(Default)]
struct StrategyActiveTopics {
    quotes: HashSet<Topic>,
    order_books: HashSet<Topic>,
}

/// 绑定到单个策略（`strategy_id`）的全生命周期动态订阅句柄：
/// - 订阅时在当前调用线程立即同步执行 `bus.subscribe(...)` 建立 `Receiver`（保证紧随其后的发布零丢包），
///   随后通知 `ArbitrageEngine` 挂载到 `StreamMap`，并向 [`SubscriptionManager`] 记名登记；
/// - 退订时幂等移除本策略活跃集、通知 `ArbitrageEngine` 卸载流，并向 [`SubscriptionManager`] 记名注销。
#[derive(Clone)]
pub struct DynamicSubscriber {
    strategy_id: String,
    bus: Arc<TopicBus>,
    manager: Arc<SubscriptionManager>,
    action_tx: mpsc::UnboundedSender<EngineStreamAction>,
    active: Arc<Mutex<StrategyActiveTopics>>,
}

impl DynamicSubscriber {
    pub(crate) fn new(
        strategy_id: String,
        bus: Arc<TopicBus>,
        manager: Arc<SubscriptionManager>,
    ) -> (Self, mpsc::UnboundedReceiver<EngineStreamAction>) {
        let (action_tx, action_rx) = mpsc::unbounded_channel();
        (
            Self {
                strategy_id,
                bus,
                manager,
                action_tx,
                active: Arc::new(Mutex::new(StrategyActiveTopics::default())),
            },
            action_rx,
        )
    }

    pub fn subscribe_quote(&self, venue: Venue, symbol: Symbol) {
        self.subscribe_quotes(&venue, &[symbol]);
    }

    pub fn subscribe_quotes(&self, venue: &Venue, symbols: &[Symbol]) {
        let mut added = Vec::new();
        {
            let mut active = self.active.lock().unwrap();
            for sym in symbols {
                let topic = Topic::quote(venue.clone(), sym.clone());
                if active.quotes.insert(topic.clone()) {
                    let stream = self.bus.subscribe::<Quote>(topic.clone());
                    let _ = self.action_tx.send(EngineStreamAction::AddQuote(topic, stream));
                    added.push(sym.clone());
                }
            }
        }
        self.manager
            .subscribe(&self.strategy_id, venue, &added, MarketStreamKind::Quote);
    }

    pub fn unsubscribe_quote(&self, venue: &Venue, symbol: &Symbol) {
        self.unsubscribe_quotes(venue, std::slice::from_ref(symbol));
    }

    pub fn unsubscribe_quotes(&self, venue: &Venue, symbols: &[Symbol]) {
        let mut removed = Vec::new();
        {
            let mut active = self.active.lock().unwrap();
            for sym in symbols {
                let topic = Topic::quote(venue.clone(), sym.clone());
                if active.quotes.remove(&topic) {
                    let _ = self.action_tx.send(EngineStreamAction::RemoveQuote(topic));
                    removed.push(sym.clone());
                }
            }
        }
        self.manager
            .unsubscribe(&self.strategy_id, venue, &removed, MarketStreamKind::Quote);
    }

    pub fn subscribe_order_book(&self, venue: Venue, symbol: Symbol) {
        self.subscribe_order_books(&venue, &[symbol]);
    }

    pub fn subscribe_order_books(&self, venue: &Venue, symbols: &[Symbol]) {
        let mut added = Vec::new();
        {
            let mut active = self.active.lock().unwrap();
            for sym in symbols {
                let topic = Topic::order_book(venue.clone(), sym.clone());
                if active.order_books.insert(topic.clone()) {
                    let stream = self.bus.subscribe::<OrderBookLevels>(topic.clone());
                    let _ = self
                        .action_tx
                        .send(EngineStreamAction::AddOrderBook(topic, stream));
                    added.push(sym.clone());
                }
            }
        }
        self.manager
            .subscribe(&self.strategy_id, venue, &added, MarketStreamKind::OrderBook);
    }

    pub fn unsubscribe_order_book(&self, venue: &Venue, symbol: &Symbol) {
        self.unsubscribe_order_books(venue, std::slice::from_ref(symbol));
    }

    pub fn unsubscribe_order_books(&self, venue: &Venue, symbols: &[Symbol]) {
        let mut removed = Vec::new();
        {
            let mut active = self.active.lock().unwrap();
            for sym in symbols {
                let topic = Topic::order_book(venue.clone(), sym.clone());
                if active.order_books.remove(&topic) {
                    let _ = self
                        .action_tx
                        .send(EngineStreamAction::RemoveOrderBook(topic));
                    removed.push(sym.clone());
                }
            }
        }
        self.manager
            .unsubscribe(&self.strategy_id, venue, &removed, MarketStreamKind::OrderBook);
    }

    pub fn is_quote_active(&self, topic: &Topic) -> bool {
        self.active.lock().unwrap().quotes.contains(topic)
    }

    pub fn is_order_book_active(&self, topic: &Topic) -> bool {
        self.active.lock().unwrap().order_books.contains(topic)
    }

    /// 返回当前策略已订阅的 `(Venue, Symbol)` 订单簿列表（按交易所与交易对字典序稳定排序）。
    pub fn subscribed_order_books(&self, venue_filter: Option<&Venue>) -> Vec<(Venue, Symbol)> {
        let active = self.active.lock().unwrap();
        let mut list: Vec<(Venue, Symbol)> = active
            .order_books
            .iter()
            .filter_map(|topic| match topic {
                Topic::OrderBook { venue, symbol } => {
                    if venue_filter.is_none_or(|v| v == venue) {
                        Some((venue.clone(), symbol.clone()))
                    } else {
                        None
                    }
                }
                _ => None,
            })
            .collect();
        list.sort();
        list
    }
}

#[cfg(test)]
mod tests {
    use futures_util::StreamExt;

    use super::*;

    #[tokio::test]
    async fn multi_strategy_sharing_protects_active_strategy_and_keeps_pinned() {
        let bus = Arc::new(TopicBus::new());
        let venue = Venue::new("binance_futures");
        let btc = Symbol::new("BTC", "USDT");
        let pepe = Symbol::new("1000PEPE", "USDT");

        let mut updates = bus.subscribe::<VenueSubscription>(Topic::venue_subscription(venue.clone()));
        let manager = SubscriptionManager::with_pinned(
            bus.clone(),
            HashMap::from([(venue.clone(), vec![btc.clone()])]),
        );

        // 策略 A 与策略 B 同时订阅 PEPE OrderBook
        manager.subscribe("strat_a", &venue, &[pepe.clone()], MarketStreamKind::OrderBook);
        let (_, first) = updates.next().await.unwrap();
        assert_eq!(*first.symbols, BTreeSet::from([btc.clone(), pepe.clone()]));

        // 策略 B 再订同一合约：全局生效集合未变，不重复发总线消息
        manager.subscribe("strat_b", &venue, &[pepe.clone()], MarketStreamKind::OrderBook);

        // 策略 A 连续退订两次（含重复退订防误伤校验）：因策略 B 仍在使用，PEPE 必须保留且不发退订
        manager.unsubscribe("strat_a", &venue, &[pepe.clone()], MarketStreamKind::OrderBook);
        manager.unsubscribe("strat_a", &venue, &[pepe.clone()], MarketStreamKind::OrderBook);
        assert_eq!(
            *manager.desired_symbols(&venue),
            BTreeSet::from([btc.clone(), pepe.clone()])
        );

        // 策略 B 同策略加订 Quote 后只退 OrderBook：因 Quote 仍在，PEPE 仍保留
        manager.subscribe("strat_b", &venue, &[pepe.clone()], MarketStreamKind::Quote);
        manager.unsubscribe("strat_b", &venue, &[pepe.clone()], MarketStreamKind::OrderBook);
        assert_eq!(
            *manager.desired_symbols(&venue),
            BTreeSet::from([btc.clone(), pepe.clone()])
        );

        // 策略 B 最后退掉 Quote，且尝试退订静态保底的 BTC：PEPE 被移除，pinned 的 BTC 永久保留
        manager.unsubscribe(
            "strat_b",
            &venue,
            &[pepe.clone(), btc.clone()],
            MarketStreamKind::Quote,
        );
        let (_, second) = updates.next().await.unwrap();
        assert_eq!(*second.symbols, BTreeSet::from([btc]));
    }
}
