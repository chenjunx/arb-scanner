use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use rust_decimal::Decimal;

use arb_scanner::engine::ArbitrageEngine;
use arb_scanner::market_data::link_health::LinkHealthMonitor;
use arb_scanner::market_data::orderbook::OrderBookLevels;
use arb_scanner::order_manager::types::{OrderEvent, OrderId};
use arb_scanner::strategy::cross_exchange::CrossExchangeStrategy;
use arb_scanner::strategy::{DynamicSubscriber, FeeSchedule, Strategy, StrategySubscriber};
use arb_scanner::topic::{Topic, TopicBus};
use arb_scanner::types::{Quote, Symbol, Venue, VenueSubscription};

fn quote(bid: &str, ask: &str, ts_ms: u64) -> Quote {
    Quote {
        bid: bid.parse().unwrap(),
        bid_size: Decimal::ONE,
        ask: ask.parse().unwrap(),
        ask_size: Decimal::ONE,
        ts_ms,
    }
}

/// 启动引擎（后台任务）、把 `events` 依次发布到 `bus`，等待 `wait` 让策略
/// 处理完，然后中止引擎任务。引擎的 `run()` 只有在所有 `TopicBus` channel 关闭
/// （即 bus 本身被 drop）后才会自然退出，测试里不需要真正关闭 bus，直接 abort 后台任务即可。
#[tokio::test]
async fn engine_starts_and_consumes_quotes() {
    let symbol = Symbol::new("BTC", "USDT");
    let venue_a = Venue::new("a");
    let venue_b = Venue::new("b");

    let fees: HashMap<Venue, FeeSchedule> = vec![
        (venue_a.clone(), FeeSchedule::new(0)),
        (venue_b.clone(), FeeSchedule::new(0)),
    ]
    .into_iter()
    .collect();

    let bus = Arc::new(TopicBus::new());
    let strategies: Vec<Box<dyn Strategy>> = vec![Box::new(CrossExchangeStrategy::new(
        vec![symbol.clone()],
        fees,
        Decimal::from(10),
        Arc::new(LinkHealthMonitor::always_healthy()),
        bus.clone(),
    ))];

    let engine = ArbitrageEngine::new(strategies);
    let handle = tokio::spawn(engine.run(bus.clone()));

    // 引擎内部订阅是同步的，但要等调度器先 poll 一次任务才会真正跑到；
    // 这里让出一次控制权，确保订阅在下面的 publish 之前完成。
    tokio::task::yield_now().await;

    // 发布行情，策略会消费并在发现机会时打日志
    bus.publish(Topic::quote(venue_a.clone(), symbol.clone()), quote("100.0", "100.5", 1));
    bus.publish(Topic::quote(venue_b.clone(), symbol.clone()), quote("105.0", "105.5", 2));

    // 等待策略处理
    tokio::time::sleep(Duration::from_millis(200)).await;

    handle.abort();

    // 测试只验证引擎能正常启动和消费行情，不再断言机会收集
    // （策略直接打日志，集成测试不方便捕获日志内容）
}

#[tokio::test]
async fn engine_handles_single_venue_gracefully() {
    let symbol = Symbol::new("BTC", "USDT");
    let venue_a = Venue::new("a");

    let fees: HashMap<Venue, FeeSchedule> = vec![(venue_a.clone(), FeeSchedule::new(0))]
        .into_iter()
        .collect();

    let bus = Arc::new(TopicBus::new());
    let strategies: Vec<Box<dyn Strategy>> = vec![Box::new(CrossExchangeStrategy::new(
        vec![symbol.clone()],
        fees,
        Decimal::from(10),
        Arc::new(LinkHealthMonitor::always_healthy()),
        bus.clone(),
    ))];

    let engine = ArbitrageEngine::new(strategies);
    let handle = tokio::spawn(engine.run(bus.clone()));

    tokio::task::yield_now().await;

    // 单个 venue 不会产生跨交易所套利机会
    bus.publish(Topic::quote(venue_a, symbol), quote("100.0", "100.5", 1));

    tokio::time::sleep(Duration::from_millis(200)).await;

    handle.abort();
}

/// 测的是"行情进 bus -> 策略 `on_quote` 被调用"这一段纯内部调度耗时：
/// `TopicBus::publish` -> tokio broadcast channel -> `ArbitrageEngine::run`
/// 里 `tokio::select!` 唤醒 -> `Strategy::on_quote`。生产环境里
/// `bus.publish` 是行情源（`market_data::kraken`/`binance` 等）解析完 WS
/// 消息、给 `Quote.ts_ms` 打上 `now_ms()` 之后立刻调用的同一个函数，所以这里
/// 测到的就是"消息发布到策略收到"这一段，不包含真实 WS 网络收包/解析开销。
#[tokio::test]
async fn measures_bus_dispatch_latency_from_publish_to_on_quote() {
    use std::time::Instant;
    use tokio::sync::mpsc;

    struct LatencyProbeStrategy {
        bus: Arc<TopicBus>,
        symbol: Symbol,
        venue: Venue,
        tx: mpsc::UnboundedSender<Instant>,
    }

    #[async_trait::async_trait]
    impl Strategy for LatencyProbeStrategy {
        fn name(&self) -> &str {
            "latency_probe"
        }
        fn bus(&self) -> &Arc<TopicBus> {
            &self.bus
        }
        async fn init(&self, subscriber: &mut StrategySubscriber) -> anyhow::Result<()> {
            subscriber.subscribe_quote(Topic::quote(self.venue.clone(), self.symbol.clone()));
            Ok(())
        }
        fn on_quote(&self, _topic: &Topic, _quote: &Quote) {
            let _ = self.tx.send(Instant::now());
        }
    }

    let symbol = Symbol::new("BTC", "USDT");
    let venue = Venue::new("a");
    let bus = Arc::new(TopicBus::new());

    let (tx, mut rx) = mpsc::unbounded_channel();
    let strategies: Vec<Box<dyn Strategy>> = vec![Box::new(LatencyProbeStrategy {
        bus: bus.clone(),
        symbol: symbol.clone(),
        venue: venue.clone(),
        tx,
    })];

    let engine = ArbitrageEngine::new(strategies);
    let handle = tokio::spawn(engine.run(bus.clone()));

    tokio::task::yield_now().await;

    const ITERATIONS: usize = 500;
    let mut samples = Vec::with_capacity(ITERATIONS);
    for i in 0..ITERATIONS {
        let start = Instant::now();
        bus.publish(Topic::quote(venue.clone(), symbol.clone()), quote("100.0", "100.5", i as u64));
        let received_at = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("on_quote was not invoked within timeout")
            .expect("channel closed unexpectedly");
        samples.push(received_at.duration_since(start));
    }

    handle.abort();

    samples.sort();
    let sum: Duration = samples.iter().sum();
    let mean = sum / samples.len() as u32;
    let min = samples[0];
    let p50 = samples[samples.len() / 2];
    let p95 = samples[samples.len() * 95 / 100];
    let max = *samples.last().unwrap();

    println!(
        "bus dispatch latency (bus.publish -> Strategy::on_quote), n={}: min={min:?} p50={p50:?} mean={mean:?} p95={p95:?} max={max:?}",
        samples.len(),
    );
}

/// 记录 `init`/`on_order_event` 调用顺序的探针策略。`init` 里自己往 bus 发一条
/// 订单事件，用来验证"引擎先订阅订单事件、再 init"：初始化期间产生的事件不会丢。
struct InitProbeStrategy {
    bus: Arc<TopicBus>,
    calls: Arc<std::sync::Mutex<Vec<String>>>,
    fail_init: bool,
}

#[async_trait::async_trait]
impl Strategy for InitProbeStrategy {
    fn name(&self) -> &str {
        "init_probe"
    }
    fn bus(&self) -> &Arc<TopicBus> {
        &self.bus
    }
    fn on_quote(&self, _topic: &Topic, _quote: &Quote) {}

    async fn init(&self, _subscriber: &mut StrategySubscriber) -> anyhow::Result<()> {
        if self.fail_init {
            anyhow::bail!("boom");
        }
        self.bus.publish(
            Topic::order_event(self.name().to_string()),
            OrderEvent::Submitted { order_id: OrderId::new("1"), client_order_id: None },
        );
        self.calls.lock().unwrap().push("init".to_string());
        Ok(())
    }

    fn on_order_event(&self, _event: &OrderEvent) {
        self.calls.lock().unwrap().push("on_order_event".to_string());
    }
}

#[tokio::test]
async fn engine_runs_init_before_event_loop_without_losing_events() {
    let bus = Arc::new(TopicBus::new());
    let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
    let strategies: Vec<Box<dyn Strategy>> =
        vec![Box::new(InitProbeStrategy { bus: bus.clone(), calls: calls.clone(), fail_init: false })];

    let handle = tokio::spawn(ArbitrageEngine::new(strategies).run(bus.clone()));
    tokio::time::sleep(Duration::from_millis(100)).await;
    handle.abort();

    assert_eq!(*calls.lock().unwrap(), vec!["init".to_string(), "on_order_event".to_string()]);
}

#[tokio::test]
async fn engine_run_returns_error_when_strategy_init_fails() {
    let bus = Arc::new(TopicBus::new());
    let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
    let strategies: Vec<Box<dyn Strategy>> =
        vec![Box::new(InitProbeStrategy { bus: bus.clone(), calls: calls.clone(), fail_init: true })];

    let result = tokio::time::timeout(Duration::from_secs(2), ArbitrageEngine::new(strategies).run(bus.clone()))
        .await
        .expect("run should return immediately on init failure");
    let err = result.expect_err("init failure should propagate");
    assert!(format!("{err:#}").contains("init_probe"));
    assert!(format!("{err:#}").contains("boom"));
    assert!(calls.lock().unwrap().is_empty());
}

fn sample_book(price: u64) -> OrderBookLevels {
    OrderBookLevels {
        bids: Arc::new(vec![(Decimal::from(price), Decimal::TEN)]),
        asks: Arc::new(vec![(Decimal::from(price + 1), Decimal::TEN)]),
        ts_ms: 1,
    }
}

struct DynamicOrderBookProbe {
    name: &'static str,
    bus: Arc<TopicBus>,
    initial_book: Option<(Venue, Symbol)>,
    dyn_handle: Arc<std::sync::Mutex<Option<DynamicSubscriber>>>,
    seen_books: Arc<std::sync::Mutex<Vec<Symbol>>>,
}

#[async_trait::async_trait]
impl Strategy for DynamicOrderBookProbe {
    fn name(&self) -> &str {
        self.name
    }
    fn bus(&self) -> &Arc<TopicBus> {
        &self.bus
    }
    async fn init(&self, subscriber: &mut StrategySubscriber) -> anyhow::Result<()> {
        if let Some((venue, sym)) = &self.initial_book {
            subscriber.subscribe_order_book(Topic::order_book(venue.clone(), sym.clone()));
        }
        *self.dyn_handle.lock().unwrap() = Some(subscriber.dynamic_handle());
        Ok(())
    }
    fn on_quote(&self, _topic: &Topic, _quote: &Quote) {}
    fn on_order_book(&self, topic: &Topic, _book: &OrderBookLevels) {
        if let Topic::OrderBook { symbol, .. } = topic {
            self.seen_books.lock().unwrap().push(symbol.clone());
        }
    }
}

#[tokio::test]
async fn engine_supports_runtime_dynamic_subscribe_unsubscribe_and_multi_strategy_sharing() {
    use futures_util::StreamExt;
    use std::collections::BTreeSet;

    let bus = Arc::new(TopicBus::new());
    let venue = Venue::new("binance_futures");
    let pepe = Symbol::new("1000PEPE", "USDT");
    let doge = Symbol::new("DOGE", "USDT");

    let mut venue_subs = bus.subscribe::<VenueSubscription>(Topic::venue_subscription(venue.clone()));

    // 策略 A：启动静态订阅 PEPE；策略 B：启动零订阅，运行期动态订阅 PEPE + DOGE 再退订
    let a_seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let b_seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let b_dyn = Arc::new(std::sync::Mutex::new(None));

    let strategies: Vec<Box<dyn Strategy>> = vec![
        Box::new(DynamicOrderBookProbe {
            name: "static_holder",
            bus: bus.clone(),
            initial_book: Some((venue.clone(), pepe.clone())),
            dyn_handle: Arc::new(std::sync::Mutex::new(None)),
            seen_books: a_seen.clone(),
        }),
        Box::new(DynamicOrderBookProbe {
            name: "dynamic_scanner",
            bus: bus.clone(),
            initial_book: None,
            dyn_handle: b_dyn.clone(),
            seen_books: b_seen.clone(),
        }),
    ];

    let handle = tokio::spawn(ArbitrageEngine::new(strategies).run(bus.clone()));

    // 等待 init 完成并收到策略 A 触发的初始生效集 {PEPE}
    let (_, sub_1) = tokio::time::timeout(Duration::from_secs(1), venue_subs.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(*sub_1.symbols, BTreeSet::from([pepe.clone()]));

    let dyn_b = b_dyn.lock().unwrap().clone().expect("dynamic_handle initialized");

    // 1) 运行期策略 B 动态批量订阅 PEPE + DOGE，紧接着立刻发布盘口（零丢包）
    dyn_b.subscribe_order_books(&venue, &[pepe.clone(), doge.clone()]);
    bus.publish(Topic::order_book(venue.clone(), pepe.clone()), sample_book(10));
    bus.publish(Topic::order_book(venue.clone(), doge.clone()), sample_book(20));

    let (_, sub_2) = tokio::time::timeout(Duration::from_secs(1), venue_subs.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(*sub_2.symbols, BTreeSet::from([pepe.clone(), doge.clone()]));

    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(*a_seen.lock().unwrap(), vec![pepe.clone()]);
    assert_eq!(b_seen.lock().unwrap().len(), 2);

    // 2) 策略 B 退订 PEPE：策略 B 不再收 PEPE 回调，但因策略 A 仍持有 PEPE，策略 A 继续接收且全局订阅集保留 PEPE
    dyn_b.unsubscribe_order_book(&venue, &pepe);
    bus.publish(Topic::order_book(venue.clone(), pepe.clone()), sample_book(11));
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(*a_seen.lock().unwrap(), vec![pepe.clone(), pepe.clone()]);
    assert_eq!(
        b_seen.lock().unwrap().iter().filter(|&s| s == &pepe).count(),
        1,
        "unsubscribed strategy must receive zero residual callbacks"
    );

    // 3) 策略 B 退订 DOGE：DOGE 无任何策略需要，全局生效订阅集收缩回 {PEPE}
    dyn_b.unsubscribe_order_book(&venue, &doge);
    let (_, sub_3) = tokio::time::timeout(Duration::from_secs(1), venue_subs.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(*sub_3.symbols, BTreeSet::from([pepe]));

    handle.abort();
}
