use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use dashmap::DashMap;
use futures_util::StreamExt;
use tokio::task::JoinHandle;
use tokio_stream::StreamMap;

use super::now_ms;
use crate::market_data::orderbook::OrderBookLevels;
use crate::topic::{BoxTopicStream, Topic, TopicBus};
use crate::types::{Quote, Symbol, Venue, VenueSubscription};

/// 独立于 `TopicBus` 维护的行情缓存：作为总线消费者订阅 `Quote`、`OrderBookLevels`
/// 及 `Topic::VenueSubscription { venue }`，按 `(venue, symbol)` 缓存最新快照并计算毫秒级鲜活度。
pub struct MarketDataCache {
    quotes: Arc<DashMap<(Venue, Symbol), Quote>>,
    order_books: DashMap<(Venue, Symbol), OrderBookLevels>,
}

impl MarketDataCache {
    pub fn new() -> Self {
        Self {
            quotes: Arc::new(DashMap::new()),
            order_books: DashMap::new(),
        }
    }

    /// 暴露内部存储，供需要 `Arc<DashMap<(Venue, Symbol), Quote>>` 的调用方
    /// 直接持有（如 `PortfolioManager::quote_cache`），共享同一份数据。
    pub fn snapshot(&self) -> Arc<DashMap<(Venue, Symbol), Quote>> {
        self.quotes.clone()
    }

    pub fn get(&self, venue: &Venue, symbol: &Symbol) -> Option<Quote> {
        self.quotes.get(&(venue.clone(), symbol.clone())).map(|entry| *entry.value())
    }

    /// 读取该 `(venue, symbol)` 的最新多档订单簿快照。
    pub fn get_order_book(&self, venue: &Venue, symbol: &Symbol) -> Option<OrderBookLevels> {
        self.order_books
            .get(&(venue.clone(), symbol.clone()))
            .map(|entry| entry.value().clone())
    }

    /// 查询最新一帧 BBO 行情距当前的毫秒延迟；未收到或已退订清理时返回 `None`。
    pub fn quote_age_ms(&self, venue: &Venue, symbol: &Symbol) -> Option<u64> {
        self.get(venue, symbol).map(|q| now_ms().saturating_sub(q.ts_ms))
    }

    /// 查询最新一帧多档订单簿距当前的毫秒延迟；未收到或已退订清理时返回 `None`。
    pub fn order_book_age_ms(&self, venue: &Venue, symbol: &Symbol) -> Option<u64> {
        self.get_order_book(venue, symbol)
            .map(|b| now_ms().saturating_sub(b.ts_ms))
    }

    /// 后台订阅静态 `topics`（应为 `Topic::Quote` 集合），持续把最新行情写入缓存，
    /// 直到 `bus` 上对应 channel 全部关闭。
    pub fn spawn(self: Arc<Self>, bus: Arc<TopicBus>, topics: Vec<Topic>) -> JoinHandle<()> {
        tokio::spawn(async move {
            let mut quotes = bus.subscribe_many::<Quote>(topics);
            while let Some((topic, quote)) = quotes.next().await {
                if let Topic::Quote { venue, symbol } = topic {
                    self.quotes.insert((venue, symbol), quote);
                }
            }
        })
    }

    /// 作为总线消费者监听各 `venue` 的 `Topic::VenueSubscription { venue }`，
    /// 自动跟进活跃合约的 `Quote` / `OrderBook` 缓存，并在合约移出目标集合时自动清理旧快照。
    /// 调用线程内同步建立初始 `Receiver`，保证紧随其后的 `Strategy::init` 广播零丢包。
    pub fn spawn_for_venues(
        self: Arc<Self>,
        bus: Arc<TopicBus>,
        initial_by_venue: HashMap<Venue, Vec<Symbol>>,
    ) -> JoinHandle<()> {
        let mut sub_streams: StreamMap<Venue, BoxTopicStream<VenueSubscription>> = StreamMap::new();
        let mut quote_streams: StreamMap<(Venue, Symbol), BoxTopicStream<Quote>> = StreamMap::new();
        let mut book_streams: StreamMap<(Venue, Symbol), BoxTopicStream<OrderBookLevels>> = StreamMap::new();
        let mut active_by_venue: HashMap<Venue, BTreeSet<Symbol>> = HashMap::new();

        for (venue, initial_syms) in initial_by_venue {
            sub_streams.insert(
                venue.clone(),
                bus.subscribe::<VenueSubscription>(Topic::venue_subscription(venue.clone())),
            );
            let set: BTreeSet<Symbol> = initial_syms.into_iter().collect();
            for sym in &set {
                let key = (venue.clone(), sym.clone());
                quote_streams.insert(key.clone(), bus.subscribe::<Quote>(Topic::quote(venue.clone(), sym.clone())));
                book_streams.insert(
                    key,
                    bus.subscribe::<OrderBookLevels>(Topic::order_book(venue.clone(), sym.clone())),
                );
            }
            active_by_venue.insert(venue, set);
        }

        tokio::spawn(async move {
            let mut subs_done = sub_streams.is_empty();
            while !subs_done || !quote_streams.is_empty() || !book_streams.is_empty() {
                tokio::select! {
                    biased;
                    sub = sub_streams.next(), if !subs_done => match sub {
                        Some((venue, (_, update))) => {
                            let current = active_by_venue.entry(venue.clone()).or_default();
                            let (to_add, to_remove) = update.diff(current);
                            for sym in to_add {
                                let key = (venue.clone(), sym.clone());
                                quote_streams.insert(
                                    key.clone(),
                                    bus.subscribe::<Quote>(Topic::quote(venue.clone(), sym.clone())),
                                );
                                book_streams.insert(
                                    key,
                                    bus.subscribe::<OrderBookLevels>(Topic::order_book(venue.clone(), sym.clone())),
                                );
                                current.insert(sym);
                            }
                            for sym in to_remove {
                                let key = (venue.clone(), sym.clone());
                                quote_streams.remove(&key);
                                book_streams.remove(&key);
                                self.quotes.remove(&key);
                                self.order_books.remove(&key);
                                current.remove(&sym);
                            }
                        }
                        None => subs_done = true,
                    },
                    item = quote_streams.next(), if !quote_streams.is_empty() => {
                        if let Some((key, (_, quote))) = item {
                            self.quotes.insert(key, quote);
                        }
                    }
                    item = book_streams.next(), if !book_streams.is_empty() => {
                        if let Some((key, (_, book))) = item {
                            self.order_books.insert(key, book);
                        }
                    }
                }
            }
        })
    }
}

impl Default for MarketDataCache {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn quote(bid: &str, ask: &str) -> Quote {
        Quote {
            bid: bid.parse().unwrap(),
            bid_size: rust_decimal::Decimal::ONE,
            ask: ask.parse().unwrap(),
            ask_size: rust_decimal::Decimal::ONE,
            ts_ms: 1,
        }
    }

    #[tokio::test]
    async fn caches_latest_quote_for_subscribed_topics() {
        let bus = Arc::new(TopicBus::new());
        let venue = Venue::new("binance_spot");
        let symbol = Symbol::new("BTC", "USDT");
        let topic = Topic::quote(venue.clone(), symbol.clone());

        let cache = Arc::new(MarketDataCache::new());
        let handle = cache.clone().spawn(bus.clone(), vec![topic.clone()]);

        assert!(cache.get(&venue, &symbol).is_none());

        let first = quote("100", "101");
        bus.publish(topic.clone(), first);
        let second = quote("102", "103");
        loop {
            bus.publish(topic.clone(), second);
            if cache.get(&venue, &symbol) == Some(second) {
                break;
            }
            tokio::task::yield_now().await;
        }

        handle.abort();
    }

    #[tokio::test]
    async fn ignores_quotes_for_topics_not_subscribed() {
        let bus = Arc::new(TopicBus::new());
        let watched_venue = Venue::new("binance_spot");
        let other_venue = Venue::new("kraken");
        let symbol = Symbol::new("BTC", "USDT");

        let cache = Arc::new(MarketDataCache::new());
        let handle =
            cache.clone().spawn(bus.clone(), vec![Topic::quote(watched_venue.clone(), symbol.clone())]);

        bus.publish(Topic::quote(other_venue.clone(), symbol.clone()), quote("1", "2"));
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;

        assert!(cache.get(&other_venue, &symbol).is_none());
        handle.abort();
    }

    #[tokio::test]
    async fn follows_venue_subscription_messages_and_clears_evicted_order_books() {
        use rust_decimal::Decimal;

        let bus = Arc::new(TopicBus::new());
        let venue = Venue::new("binance_futures");
        let pepe = Symbol::new("1000PEPE", "USDT");
        let btc = Symbol::new("BTC", "USDT");

        let cache = Arc::new(MarketDataCache::new());
        let handle = cache
            .clone()
            .spawn_for_venues(bus.clone(), HashMap::from([(venue.clone(), Vec::new())]));

        // 策略模块发布生效订阅集 {PEPE, BTC}
        bus.publish(
            Topic::venue_subscription(venue.clone()),
            VenueSubscription::from_symbols([pepe.clone(), btc.clone()]),
        );
        tokio::task::yield_now().await;

        let now = now_ms();
        let stale_book = OrderBookLevels {
            bids: Arc::new(vec![(Decimal::ONE, Decimal::TEN)]),
            asks: Arc::new(vec![(Decimal::TWO, Decimal::TEN)]),
            ts_ms: now.saturating_sub(6_000),
        };
        let fresh_book = OrderBookLevels {
            bids: Arc::new(vec![(Decimal::from(50_000), Decimal::ONE)]),
            asks: Arc::new(vec![(Decimal::from(50_001), Decimal::ONE)]),
            ts_ms: now,
        };

        for _ in 0..50 {
            bus.publish(Topic::order_book(venue.clone(), pepe.clone()), stale_book.clone());
            bus.publish(Topic::order_book(venue.clone(), btc.clone()), fresh_book.clone());
            if cache.get_order_book(&venue, &pepe).is_some() && cache.get_order_book(&venue, &btc).is_some() {
                break;
            }
            tokio::task::yield_now().await;
        }

        assert_eq!(cache.get_order_book(&venue, &pepe), Some(stale_book));
        assert!(cache.order_book_age_ms(&venue, &pepe).unwrap() >= 6_000);
        assert!(cache.order_book_age_ms(&venue, &btc).unwrap() < 1_000);

        // 策略模块广播退订 PEPE 后仅剩 {BTC}，缓存自动清理 PEPE 快照
        bus.publish(
            Topic::venue_subscription(venue.clone()),
            VenueSubscription::from_symbols([btc.clone()]),
        );
        for _ in 0..50 {
            if cache.get_order_book(&venue, &pepe).is_none() {
                break;
            }
            tokio::task::yield_now().await;
        }

        assert_eq!(cache.get_order_book(&venue, &pepe), None);
        assert_eq!(cache.order_book_age_ms(&venue, &pepe), None);
        assert_eq!(cache.get_order_book(&venue, &btc), Some(fresh_book));

        handle.abort();
    }
}
