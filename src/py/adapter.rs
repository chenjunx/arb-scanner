//! `PyStrategyAdapter`（实现 [`Strategy`]）与暴露给 Python 回调的 [`StrategyContext`]。
//!
//! 单一可信来源原则（见 `CLAUDE.md`）：
//! - `name` 与 `bus` 只保存在 [`PyStrategyAdapter`] 一处；
//! - [`StrategyContext`] 只持有 `Arc<PyStrategyAdapter>`，所有下单/撤单/划转/报告快照方法
//!   一律直接调用 `Strategy` trait 的默认方法（`submit_order` / `submit_limit_ioc_order` /
//!   `submit_limit_order` / `cancel_order` / `submit_transfer` / `publish_report_snapshot`）。

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use log::error;
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use rust_decimal::Decimal;
use tokio::sync::OnceCell;

use crate::accounting::{FundingFeeProvider, PerpAccountProvider};
use crate::exchange_info::{ExchangeInfoProvider, FundingRateProvider, PerpMarketProvider, PrecisionCache};
use crate::market_data::MarketDataProvider;
use crate::market_data::cache::MarketDataCache;
use crate::market_data::link_health::LinkHealthMonitor;
use crate::market_data::orderbook::OrderBookLevels;
use crate::order::OrderProvider;
use crate::order::types::OrderAmount;
use crate::order_manager::OrderManager;
use crate::order_manager::types::{OrderEvent, OrderId};
use crate::position::PositionManager;
use crate::strategy::{DynamicSubscriber, Strategy, StrategySubscriber};
use crate::topic::{Topic, TopicBus};
use crate::types::{Quote, Symbol, Venue};

use super::types::{
    PyFundingIncome, PyFundingRate, PyKline, PyOrder, PyOrderBook, PyOrderEvent, PyPerpAccountBalance,
    PyPerpContractSpec, PyPerpMarketSnapshot, PyPerpPosition, PyPredictedFundingRate, PyQuote, PyTradingFee,
};
use super::{
    anyhow_to_pyerr, normalize_venue, parse_decimal_py, parse_kline_interval, parse_order_side, parse_precision_kind,
    parse_venue_symbol,
};

/// 单个 venue 挂载到 `StrategyContext` 的主动查询能力集合。
#[derive(Clone, Default)]
pub struct VenueServices {
    pub exchange_info: Option<Arc<dyn ExchangeInfoProvider>>,
    pub funding_rates: Option<Arc<dyn FundingRateProvider>>,
    pub perp_market: Option<Arc<dyn PerpMarketProvider>>,
    pub market_data: Option<Arc<dyn MarketDataProvider>>,
    pub orders: Option<Arc<dyn OrderProvider>>,
    pub perp_account: Option<Arc<dyn PerpAccountProvider>>,
    pub funding_fees: Option<Arc<dyn FundingFeeProvider>>,
    /// 按需懒加载一次的永续合约下单精度缓存（避免不需要精度的策略在启动时多发一轮请求）。
    precision_cache: Arc<OnceCell<Arc<PrecisionCache>>>,
}

impl VenueServices {
    pub fn new(
        exchange_info: Option<Arc<dyn ExchangeInfoProvider>>,
        funding_rates: Option<Arc<dyn FundingRateProvider>>,
        perp_market: Option<Arc<dyn PerpMarketProvider>>,
        market_data: Option<Arc<dyn MarketDataProvider>>,
        orders: Option<Arc<dyn OrderProvider>>,
    ) -> Self {
        Self {
            exchange_info,
            funding_rates,
            perp_market,
            market_data,
            orders,
            perp_account: None,
            funding_fees: None,
            precision_cache: Arc::new(OnceCell::new()),
        }
    }

    pub fn with_account_and_funding(
        mut self,
        perp_account: Option<Arc<dyn PerpAccountProvider>>,
        funding_fees: Option<Arc<dyn FundingFeeProvider>>,
    ) -> Self {
        self.perp_account = perp_account;
        self.funding_fees = funding_fees;
        self
    }

    pub fn with_preloaded_precision(self, cache: Arc<PrecisionCache>) -> Self {
        let _ = self.precision_cache.set(cache);
        self
    }

    pub async fn precision(&self, venue: &Venue) -> anyhow::Result<Arc<PrecisionCache>> {
        let info = self
            .exchange_info
            .clone()
            .ok_or_else(|| anyhow::anyhow!("no exchange_info provider configured for venue '{venue}'"))?;
        let cache = self
            .precision_cache
            .get_or_try_init(|| async move {
                let loaded = PrecisionCache::load_perpetual(info.as_ref()).await?;
                anyhow::Ok(Arc::new(loaded))
            })
            .await?;
        Ok(cache.clone())
    }
}

#[derive(Clone, Copy)]
pub(crate) struct StrategyCallbacks {
    pub has_init: bool,
    pub has_on_quote: bool,
    pub has_on_order_book: bool,
    pub has_on_order_event: bool,
    pub has_on_timer: bool,
    pub has_on_stop: bool,
}

pub(crate) fn format_py_err(py: Python<'_>, err: &PyErr) -> String {
    match err.traceback(py).and_then(|tb| tb.format().ok()) {
        Some(tb) => format!("{tb}{err}"),
        None => err.to_string(),
    }
}

/// 从 Python 策略对象上读取策略名称：支持字符串属性 `strategy.name`、无参方法 `strategy.name()`，
/// 都未定义时回退到类名 `strategy.__class__.__name__`。
pub(crate) fn extract_strategy_info(strategy: &Bound<'_, PyAny>) -> PyResult<(String, StrategyCallbacks)> {
    let name = match strategy.getattr("name") {
        Ok(attr) => {
            if attr.is_callable() {
                attr.call0()?.extract::<String>()?
            } else {
                attr.extract::<String>()?
            }
        }
        Err(_) => strategy.get_type().name()?.to_string(),
    };
    let name = name.trim().to_string();
    if name.is_empty() {
        return Err(PyValueError::new_err("strategy name must not be empty"));
    }

    let has_callable = |method: &str| strategy.getattr(method).map(|m| m.is_callable()).unwrap_or(false);
    let callbacks = StrategyCallbacks {
        has_init: has_callable("init"),
        has_on_quote: has_callable("on_quote"),
        has_on_order_book: has_callable("on_order_book"),
        has_on_order_event: has_callable("on_order_event"),
        has_on_timer: has_callable("on_timer"),
        has_on_stop: has_callable("on_stop"),
    };
    Ok((name, callbacks))
}

/// 独立于引擎事件循环的异步查询运行时：避免在引擎 worker 线程（如 `on_quote` / `on_order_event`）
/// 内 `spawn` 到自身 worker 的 LIFO 槽后立刻同步等待结果而造成死锁；`Drop` 使用
/// `shutdown_background()`，保证在任意异步上下文释放都不会触发 Tokio panic。
pub(crate) struct QueryRuntime {
    rt: Option<tokio::runtime::Runtime>,
}

impl QueryRuntime {
    pub fn new() -> anyhow::Result<Self> {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("arb-py-query")
            .enable_all()
            .build()?;
        Ok(Self { rt: Some(rt) })
    }

    pub fn handle(&self) -> &tokio::runtime::Handle {
        self.rt.as_ref().expect("QueryRuntime active").handle()
    }
}

impl Drop for QueryRuntime {
    fn drop(&mut self) {
        if let Some(rt) = self.rt.take() {
            rt.shutdown_background();
        }
    }
}

/// Rust [`Strategy`] 到 Python 策略对象的桥接器。
pub struct PyStrategyAdapter {
    name: String,
    bus: Arc<TopicBus>,
    py_strategy: Py<PyAny>,
    pub(crate) callbacks: StrategyCallbacks,
    pub(crate) query_rt: QueryRuntime,
    pub(crate) venues: HashMap<Venue, VenueServices>,
    pub(crate) market_data_cache: Arc<MarketDataCache>,
    pub(crate) pinned_symbols: HashSet<(Venue, Symbol)>,
    pub(crate) order_manager: Option<Arc<OrderManager>>,
    pub(crate) position_manager: Option<Arc<PositionManager>>,
    pub(crate) link_health: Option<Arc<LinkHealthMonitor>>,
    pub(crate) live: bool,
    pub(crate) allow_mock_publish: bool,
    pub(crate) stop_tx: tokio::sync::watch::Sender<bool>,
    init_done: AtomicBool,
    dynamic_sub: OnceLock<DynamicSubscriber>,
}

impl PyStrategyAdapter {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        name: String,
        bus: Arc<TopicBus>,
        py_strategy: Py<PyAny>,
        callbacks: StrategyCallbacks,
        query_rt: QueryRuntime,
        venues: HashMap<Venue, VenueServices>,
        market_data_cache: Arc<MarketDataCache>,
        pinned_symbols: HashSet<(Venue, Symbol)>,
        order_manager: Option<Arc<OrderManager>>,
        position_manager: Option<Arc<PositionManager>>,
        link_health: Option<Arc<LinkHealthMonitor>>,
        live: bool,
        allow_mock_publish: bool,
        stop_tx: tokio::sync::watch::Sender<bool>,
    ) -> Arc<Self> {
        Arc::new(Self {
            name,
            bus,
            py_strategy,
            callbacks,
            query_rt,
            venues,
            market_data_cache,
            pinned_symbols,
            order_manager,
            position_manager,
            link_health,
            live,
            allow_mock_publish,
            stop_tx,
            init_done: AtomicBool::new(false),
            dynamic_sub: OnceLock::new(),
        })
    }

    pub(crate) fn context(self: &Arc<Self>) -> StrategyContext {
        StrategyContext { adapter: self.clone() }
    }

    pub(crate) fn dynamic_subscriber(&self) -> PyResult<&DynamicSubscriber> {
        self.dynamic_sub.get().ok_or_else(|| {
            PyRuntimeError::new_err("DynamicSubscriber is not initialized yet")
        })
    }

    /// 判断某 `(venue, symbol)` 当前是否仍在订阅保留集中（启动静态 `pinned` 或策略活跃订阅）。
    pub(crate) fn is_symbol_retained(&self, venue: &Venue, symbol: &Symbol) -> bool {
        if self.pinned_symbols.contains(&(venue.clone(), symbol.clone())) {
            return true;
        }
        let Some(dyn_sub) = self.dynamic_sub.get() else {
            return false;
        };
        dyn_sub.is_order_book_active(&Topic::order_book(venue.clone(), symbol.clone()))
            || dyn_sub.is_quote_active(&Topic::quote(venue.clone(), symbol.clone()))
    }

    pub(crate) fn invoke_timer(self: &Arc<Self>, now_ms: u64) {
        if !self.callbacks.has_on_timer || !self.init_done.load(Ordering::Acquire) {
            return;
        }
        let ctx = self.context();
        Python::with_gil(|py| {
            if let Err(err) = self.py_strategy.bind(py).call_method1("on_timer", (ctx, now_ms)) {
                error!("python strategy '{}' on_timer error:\n{}", self.name, format_py_err(py, &err));
            }
        });
    }

    pub(crate) fn invoke_stop(self: &Arc<Self>) {
        if !self.callbacks.has_on_stop {
            return;
        }
        let ctx = self.context();
        Python::with_gil(|py| {
            if let Err(err) = self.py_strategy.bind(py).call_method1("on_stop", (ctx,)) {
                error!("python strategy '{}' on_stop error:\n{}", self.name, format_py_err(py, &err));
            }
        });
    }

    async fn invoke_init_with_ctx(self: &Arc<Self>, ctx: StrategyContext) -> anyhow::Result<()> {
        if self.callbacks.has_init {
            let adapter = self.clone();
            tokio::task::spawn_blocking(move || {
                Python::with_gil(|py| {
                    adapter
                        .py_strategy
                        .bind(py)
                        .call_method1("init", (ctx,))
                        .map(|_| ())
                        .map_err(|err| anyhow::anyhow!("python init failed:\n{}", format_py_err(py, &err)))
                })
            })
            .await
            .map_err(|e| anyhow::anyhow!("python init task panicked: {e}"))??;
        }
        self.init_done.store(true, Ordering::Release);
        Ok(())
    }

    fn dispatch_quote(&self, ctx: StrategyContext, topic: &Topic, quote: &Quote) {
        if !self.callbacks.has_on_quote {
            return;
        }
        let Topic::Quote { venue, symbol } = topic else { return };
        let venue_str = venue.to_string();
        let symbol_str = symbol.to_string();
        let py_quote = PyQuote::from(*quote);
        Python::with_gil(|py| {
            // `on_timer` 等其他持有 GIL 的线程可能在当前任务等待 GIL 期间执行了退订，
            // 拿到 GIL 后复核一次，确保 Python 侧 `unsubscribe_quote` 返回后零残留回调。
            if let Some(dyn_sub) = self.dynamic_sub.get()
                && !dyn_sub.is_quote_active(topic)
            {
                return;
            }
            if let Err(err) = self
                .py_strategy
                .bind(py)
                .call_method1("on_quote", (ctx, venue_str, symbol_str, py_quote))
            {
                error!("python strategy '{}' on_quote error:\n{}", self.name, format_py_err(py, &err));
            }
        });
    }

    fn dispatch_order_book(&self, ctx: StrategyContext, topic: &Topic, book: &OrderBookLevels) {
        if !self.callbacks.has_on_order_book {
            return;
        }
        let Topic::OrderBook { venue, symbol } = topic else { return };
        let venue_str = venue.to_string();
        let symbol_str = symbol.to_string();
        let py_book = PyOrderBook::from(book.clone());
        Python::with_gil(|py| {
            // 同上：拿到 GIL 后再次确认仍处于活跃订阅态，消除等待 GIL 窗口期的退订竞态。
            if let Some(dyn_sub) = self.dynamic_sub.get()
                && !dyn_sub.is_order_book_active(topic)
            {
                return;
            }
            if let Err(err) =
                self.py_strategy
                    .bind(py)
                    .call_method1("on_order_book", (ctx, venue_str, symbol_str, py_book))
            {
                error!("python strategy '{}' on_order_book error:\n{}", self.name, format_py_err(py, &err));
            }
        });
    }

    fn dispatch_order_event(&self, ctx: StrategyContext, event: &OrderEvent) {
        if !self.callbacks.has_on_order_event {
            return;
        }
        let py_event = PyOrderEvent::from(event.clone());
        Python::with_gil(|py| {
            if let Err(err) = self.py_strategy.bind(py).call_method1("on_order_event", (ctx, py_event)) {
                error!("python strategy '{}' on_order_event error:\n{}", self.name, format_py_err(py, &err));
            }
        });
    }
}

/// 让 `Arc<PyStrategyAdapter>` 直接作为 `Box<dyn Strategy>` 交给 `ArbitrageEngine`，
/// 同时允许 `StrategyContext` 共享同一个 `Arc<PyStrategyAdapter>` 实例并直接调用
/// `Strategy` trait 上的默认下单方法（不另存任何 `bus` / `strategy_name` 副本）。
#[async_trait]
impl Strategy for Arc<PyStrategyAdapter> {
    fn name(&self) -> &str {
        &self.name
    }

    fn bus(&self) -> &Arc<TopicBus> {
        &self.bus
    }

    async fn init(&self, subscriber: &mut StrategySubscriber) -> anyhow::Result<()> {
        let _ = self.dynamic_sub.set(subscriber.dynamic_handle());
        self.invoke_init_with_ctx(self.context()).await
    }

    fn on_quote(&self, topic: &Topic, quote: &Quote) {
        self.dispatch_quote(self.context(), topic, quote);
    }

    fn on_order_book(&self, topic: &Topic, book: &OrderBookLevels) {
        self.dispatch_order_book(self.context(), topic, book);
    }

    fn on_order_event(&self, event: &OrderEvent) {
        self.dispatch_order_event(self.context(), event);
    }
}

/// 传给 Python 策略每个生命周期回调的上下文句柄：封装行情订阅、主动查询与下单接口。
#[pyclass(name = "StrategyContext")]
#[derive(Clone)]
pub struct StrategyContext {
    pub(crate) adapter: Arc<PyStrategyAdapter>,
}

impl StrategyContext {
    fn resolve_target(&self, raw_venue: &str, raw_symbol: &str) -> PyResult<(Venue, Symbol)> {
        let venue = normalize_venue(raw_venue);
        let symbol = parse_venue_symbol(&venue, raw_symbol)?;
        Ok((venue, symbol))
    }

    fn resolve_targets(&self, raw_venue: &str, raw_symbols: &[String]) -> PyResult<(Venue, Vec<Symbol>)> {
        let venue = normalize_venue(raw_venue);
        self.venue_services(&venue)?;
        let mut symbols = Vec::with_capacity(raw_symbols.len());
        for raw in raw_symbols {
            symbols.push(parse_venue_symbol(&venue, raw)?);
        }
        Ok((venue, symbols))
    }

    fn venue_services(&self, venue: &Venue) -> PyResult<&VenueServices> {
        self.adapter.venues.get(venue).ok_or_else(|| {
            PyValueError::new_err(format!(
                "venue '{venue}' is not configured in Runner; configured venues: {:?}",
                self.adapter.venues.keys().map(ToString::to_string).collect::<Vec<_>>()
            ))
        })
    }

    /// 释放 Python GIL 后在 Tokio 运行时上执行异步查询，兼容工作线程与普通线程。
    fn run_async<T, F>(&self, py: Python<'_>, fut: F) -> PyResult<T>
    where
        T: Send + 'static,
        F: Future<Output = anyhow::Result<T>> + Send + 'static,
    {
        py.allow_threads(|| {
            let (tx, rx) = std::sync::mpsc::sync_channel(1);
            self.adapter.query_rt.handle().spawn(async move {
                let _ = tx.send(fut.await);
            });
            match rx.recv() {
                Ok(Ok(val)) => Ok(val),
                Ok(Err(err)) => Err(anyhow_to_pyerr(err)),
                Err(_) => Err(PyRuntimeError::new_err("async query cancelled because runtime shut down")),
            }
        })
    }
}

#[pymethods]
impl StrategyContext {
    /// 当前策略名（唯一可信的 `strategy_id`）。
    #[getter]
    fn strategy_name(&self) -> &str {
        self.adapter.name()
    }

    /// 当前是否为实盘（`True` 表示真实连接订单流水线与私有 WS，`False` 为模拟盘/观察模式）。
    #[getter]
    fn is_live(&self) -> bool {
        self.adapter.live
    }

    /// 当前 Unix 毫秒时间戳。
    fn now_ms(&self) -> u64 {
        crate::market_data::now_ms()
    }

    /// 主动请求引擎优雅退出事件循环（例如一次性建仓策略全部行已完成）。
    fn request_stop(&self) {
        self.adapter.stop_tx.send_replace(true);
    }

    // ==================== 1. 行情动态订阅/退订（全生命周期任意回调可用） ====================

    /// 订阅单个 `(venue, symbol)` 的 BBO 最优买卖一档行情（驱动 `on_quote`）。
    fn subscribe_quote(&self, venue: &str, symbol: &str) -> PyResult<()> {
        let (v, s) = self.resolve_target(venue, symbol)?;
        self.venue_services(&v)?;
        self.adapter.dynamic_subscriber()?.subscribe_quote(v, s);
        Ok(())
    }

    /// 批量订阅同一 `venue` 下多个 `symbols` 的 BBO 行情（单次合并通知上游 WS）。
    fn subscribe_quotes(&self, venue: &str, symbols: Vec<String>) -> PyResult<()> {
        let (v, parsed) = self.resolve_targets(venue, &symbols)?;
        self.adapter.dynamic_subscriber()?.subscribe_quotes(&v, &parsed);
        Ok(())
    }

    /// 退订单个 `(venue, symbol)` 的 BBO 行情。
    fn unsubscribe_quote(&self, venue: &str, symbol: &str) -> PyResult<()> {
        let (v, s) = self.resolve_target(venue, symbol)?;
        self.venue_services(&v)?;
        self.adapter.dynamic_subscriber()?.unsubscribe_quote(&v, &s);
        Ok(())
    }

    /// 批量退订同一 `venue` 下多个 `symbols` 的 BBO 行情。
    fn unsubscribe_quotes(&self, venue: &str, symbols: Vec<String>) -> PyResult<()> {
        let (v, parsed) = self.resolve_targets(venue, &symbols)?;
        self.adapter.dynamic_subscriber()?.unsubscribe_quotes(&v, &parsed);
        Ok(())
    }

    /// 订阅单个 `(venue, symbol)` 的多档订单簿快照（驱动 `on_order_book`）。
    fn subscribe_order_book(&self, venue: &str, symbol: &str) -> PyResult<()> {
        let (v, s) = self.resolve_target(venue, symbol)?;
        self.venue_services(&v)?;
        self.adapter.dynamic_subscriber()?.subscribe_order_book(v, s);
        Ok(())
    }

    /// 批量订阅同一 `venue` 下多个 `symbols` 的多档订单簿（单次合并通知上游 WS）。
    fn subscribe_order_books(&self, venue: &str, symbols: Vec<String>) -> PyResult<()> {
        let (v, parsed) = self.resolve_targets(venue, &symbols)?;
        self.adapter
            .dynamic_subscriber()?
            .subscribe_order_books(&v, &parsed);
        Ok(())
    }

    /// 退订单个 `(venue, symbol)` 的多档订单簿。
    fn unsubscribe_order_book(&self, venue: &str, symbol: &str) -> PyResult<()> {
        let (v, s) = self.resolve_target(venue, symbol)?;
        self.venue_services(&v)?;
        self.adapter.dynamic_subscriber()?.unsubscribe_order_book(&v, &s);
        Ok(())
    }

    /// 批量退订同一 `venue` 下多个 `symbols` 的多档订单簿。
    fn unsubscribe_order_books(&self, venue: &str, symbols: Vec<String>) -> PyResult<()> {
        let (v, parsed) = self.resolve_targets(venue, &symbols)?;
        self.adapter
            .dynamic_subscriber()?
            .unsubscribe_order_books(&v, &parsed);
        Ok(())
    }

    /// 查询当前策略已订阅的多档订单簿 `(venue, symbol)` 列表（按字典序稳定排列）。
    #[pyo3(signature = (venue = None))]
    fn subscribed_order_books(&self, venue: Option<&str>) -> PyResult<Vec<(String, String)>> {
        let filter_venue = match venue {
            Some(raw) => {
                let v = normalize_venue(raw);
                self.venue_services(&v)?;
                Some(v)
            }
            None => None,
        };
        let list = self
            .adapter
            .dynamic_subscriber()?
            .subscribed_order_books(filter_venue.as_ref());
        Ok(list
            .into_iter()
            .map(|(v, s)| (v.to_string(), s.to_string()))
            .collect())
    }

    // ==================== 2. 下单/撤单/报告（严格走 Strategy trait 方法） ====================

    /// 生成唯一的 `client_order_id`（格式：`<strategy_name>-<ts_ms>-<rand>`）。
    fn generate_client_order_id(&self) -> String {
        self.adapter.generate_client_order_id()
    }

    /// 提交市价单到风控层（`Strategy::submit_order`）。
    /// `base_qty`（按合约 base 单位数量）与 `quote_amount`（按计价币金额，仅部分现货支持）二选一。
    /// 返回本次订单使用的 `client_order_id`。
    #[pyo3(signature = (venue, symbol, side, *, base_qty = None, quote_amount = None, reduce_only = false, client_order_id = None, group_id = None, metadata = None))]
    #[allow(clippy::too_many_arguments)]
    fn submit_market_order(
        &self,
        venue: &str,
        symbol: &str,
        side: &str,
        base_qty: Option<&Bound<'_, PyAny>>,
        quote_amount: Option<&Bound<'_, PyAny>>,
        reduce_only: bool,
        client_order_id: Option<String>,
        group_id: Option<String>,
        metadata: Option<String>,
    ) -> PyResult<String> {
        let (v, s) = self.resolve_target(venue, symbol)?;
        let order_side = parse_order_side(side)?;
        let amount = match (base_qty, quote_amount) {
            (Some(qty), None) => OrderAmount::Base(parse_decimal_py(qty, "base_qty")?),
            (None, Some(quote)) => OrderAmount::Quote(parse_decimal_py(quote, "quote_amount")?),
            _ => {
                return Err(PyValueError::new_err(
                    "exactly one of base_qty or quote_amount must be provided",
                ));
            }
        };
        let cid = client_order_id.unwrap_or_else(|| self.adapter.generate_client_order_id());
        self.adapter
            .submit_order(v, s, order_side, amount, reduce_only, Some(cid.clone()), group_id, metadata);
        Ok(cid)
    }

    /// 提交限价 IOC 单到风控层（`Strategy::submit_limit_ioc_order`），返回 `client_order_id`。
    #[pyo3(signature = (venue, symbol, side, base_qty, price, *, reduce_only = false, client_order_id = None, group_id = None, metadata = None))]
    #[allow(clippy::too_many_arguments)]
    fn submit_limit_ioc_order(
        &self,
        venue: &str,
        symbol: &str,
        side: &str,
        base_qty: &Bound<'_, PyAny>,
        price: &Bound<'_, PyAny>,
        reduce_only: bool,
        client_order_id: Option<String>,
        group_id: Option<String>,
        metadata: Option<String>,
    ) -> PyResult<String> {
        let (v, s) = self.resolve_target(venue, symbol)?;
        let order_side = parse_order_side(side)?;
        let qty = parse_decimal_py(base_qty, "base_qty")?;
        let px = parse_decimal_py(price, "price")?;
        let cid = client_order_id.unwrap_or_else(|| self.adapter.generate_client_order_id());
        self.adapter
            .submit_limit_ioc_order(v, s, order_side, qty, px, reduce_only, Some(cid.clone()), group_id, metadata);
        Ok(cid)
    }

    /// 提交 GTC 限价单到风控层（`Strategy::submit_limit_order`），返回 `client_order_id`。
    #[pyo3(signature = (venue, symbol, side, base_qty, price, *, post_only = false, reduce_only = false, client_order_id = None, group_id = None, metadata = None))]
    #[allow(clippy::too_many_arguments)]
    fn submit_limit_order(
        &self,
        venue: &str,
        symbol: &str,
        side: &str,
        base_qty: &Bound<'_, PyAny>,
        price: &Bound<'_, PyAny>,
        post_only: bool,
        reduce_only: bool,
        client_order_id: Option<String>,
        group_id: Option<String>,
        metadata: Option<String>,
    ) -> PyResult<String> {
        let (v, s) = self.resolve_target(venue, symbol)?;
        let order_side = parse_order_side(side)?;
        let qty = parse_decimal_py(base_qty, "base_qty")?;
        let px = parse_decimal_py(price, "price")?;
        let cid = client_order_id.unwrap_or_else(|| self.adapter.generate_client_order_id());
        self.adapter.submit_limit_order(
            v,
            s,
            order_side,
            qty,
            px,
            post_only,
            reduce_only,
            Some(cid.clone()),
            group_id,
            metadata,
        );
        Ok(cid)
    }

    /// 撤销已挂出的订单（`Strategy::cancel_order`）。
    #[pyo3(signature = (venue, client_order_id, *, group_id = None, metadata = None))]
    fn cancel_order(
        &self,
        venue: &str,
        client_order_id: String,
        group_id: Option<String>,
        metadata: Option<String>,
    ) {
        let v = normalize_venue(venue);
        self.adapter.cancel_order(v, client_order_id, group_id, metadata);
    }

    /// 提交跨所提币划转单（`Strategy::submit_transfer`），返回 `client_order_id`。
    #[pyo3(signature = (from_venue, to_venue, symbol, amount, *, network = None, dry_run = false, client_order_id = None, group_id = None, metadata = None))]
    #[allow(clippy::too_many_arguments)]
    fn submit_transfer(
        &self,
        from_venue: &str,
        to_venue: &str,
        symbol: &str,
        amount: &Bound<'_, PyAny>,
        network: Option<String>,
        dry_run: bool,
        client_order_id: Option<String>,
        group_id: Option<String>,
        metadata: Option<String>,
    ) -> PyResult<String> {
        let from_v = normalize_venue(from_venue);
        let to_v = normalize_venue(to_venue);
        let sym = parse_venue_symbol(&from_v, symbol)?;
        let amt = parse_decimal_py(amount, "amount")?;
        let cid = client_order_id.unwrap_or_else(|| self.adapter.generate_client_order_id());
        self.adapter.submit_transfer(
            from_v,
            to_v,
            sym,
            amt,
            network,
            dry_run,
            Some(cid.clone()),
            group_id,
            metadata,
        );
        Ok(cid)
    }

    /// 发布本策略最新文本状态快照到报告总线（`Strategy::publish_report_snapshot`）。
    fn publish_report_snapshot(&self, body: String) {
        self.adapter.publish_report_snapshot(body);
    }

    /// 发布即时通知到报告总线（`Strategy::publish_report_notification`），由 Rust `ReportTracker`
    /// 立即异步分发给 `LogChannel` / `TelegramChannel` 等已注册渠道。
    fn publish_notification(&self, title: String, body: String) {
        self.adapter.publish_report_notification(title, body);
    }

    // ==================== 3. 本地总线缓存 / 权威订单 / 本地仓位查询 ====================

    /// 读取 `MarketDataCache` 上该 `(venue, symbol)` 的最新一帧 BBO 行情快照；未订阅或已退订时返回 `None`。
    fn latest_quote(&self, venue: &str, symbol: &str) -> PyResult<Option<PyQuote>> {
        let (v, s) = self.resolve_target(venue, symbol)?;
        if !self.adapter.is_symbol_retained(&v, &s) {
            return Ok(None);
        }
        Ok(self
            .adapter
            .market_data_cache
            .get(&v, &s)
            .or_else(|| self.adapter.bus().latest_quote(&Topic::quote(v, s)))
            .map(PyQuote::from))
    }

    /// 读取 `MarketDataCache` 上该 `(venue, symbol)` 的最新多档订单簿快照；未订阅或已退订时返回 `None`。
    fn latest_order_book(&self, venue: &str, symbol: &str) -> PyResult<Option<PyOrderBook>> {
        let (v, s) = self.resolve_target(venue, symbol)?;
        if !self.adapter.is_symbol_retained(&v, &s) {
            return Ok(None);
        }
        Ok(self
            .adapter
            .market_data_cache
            .get_order_book(&v, &s)
            .map(PyOrderBook::from))
    }

    /// 查询该 `(venue, symbol)` 最新一帧多档订单簿距当前的毫秒延迟；从未收到或已退订时返回 `None`。
    fn order_book_age_ms(&self, venue: &str, symbol: &str) -> PyResult<Option<u64>> {
        let (v, s) = self.resolve_target(venue, symbol)?;
        if !self.adapter.is_symbol_retained(&v, &s) {
            return Ok(None);
        }
        Ok(self.adapter.market_data_cache.order_book_age_ms(&v, &s))
    }

    /// 查询该 `(venue, symbol)` 最新一帧 BBO 行情距当前的毫秒延迟；从未收到或已退订时返回 `None`。
    fn quote_age_ms(&self, venue: &str, symbol: &str) -> PyResult<Option<u64>> {
        let (v, s) = self.resolve_target(venue, symbol)?;
        if !self.adapter.is_symbol_retained(&v, &s) {
            return Ok(None);
        }
        Ok(self.adapter.market_data_cache.quote_age_ms(&v, &s))
    }

    /// 查询链路健康状态（未启用健康探针时恒为 `True`）。
    fn is_venue_healthy(&self, venue: &str) -> bool {
        let v = normalize_venue(venue);
        self.adapter
            .link_health
            .as_ref()
            .map(|h| h.is_healthy(&v))
            .unwrap_or(true)
    }

    /// 按内部 `order_id` 查询 `OrderManager` 中的权威订单状态（模拟盘未启用订单流水线时返回 `None`）。
    fn get_order(&self, order_id: &str) -> Option<PyOrder> {
        self.adapter
            .order_manager
            .as_ref()
            .and_then(|om| om.get_order(&OrderId::new(order_id)))
            .map(PyOrder::from)
    }

    /// 按 `client_order_id` 反查 `OrderManager` 中的权威订单状态。
    fn find_order_by_client_id(&self, client_order_id: &str) -> Option<PyOrder> {
        self.adapter
            .order_manager
            .as_ref()
            .and_then(|om| om.find_by_client_order_id(client_order_id))
            .map(PyOrder::from)
    }

    /// 主动按 `client_order_id` 向交易所发起一次 REST `query_order` 查单回补并推进 `OrderManager` 权威状态。
    /// 模拟盘未启用订单流水线（`live=False`）或未找到对应订单时返回 `None`。
    fn reconcile_order(&self, py: Python<'_>, client_order_id: &str) -> PyResult<Option<PyOrder>> {
        let Some(om) = self.adapter.order_manager.clone() else {
            return Ok(None);
        };
        let cid = client_order_id.to_string();
        let updated = self.run_async(py, async move { om.reconcile_by_client_id(&cid).await })?;
        Ok(updated.map(PyOrder::from))
    }

    /// 列出 `OrderManager` 中的历史/在途订单；`strategy_only=True` 时只返回当前策略名下的订单。
    #[pyo3(signature = (strategy_only = true))]
    fn all_orders(&self, strategy_only: bool) -> Vec<PyOrder> {
        let Some(om) = &self.adapter.order_manager else {
            return Vec::new();
        };
        let my_name = self.adapter.name();
        om.all_orders()
            .into_iter()
            .filter(|o| !strategy_only || o.request.strategy_id() == my_name)
            .map(PyOrder::from)
            .collect()
    }

    /// 读取本地 `PositionManager` 账本里的可用持仓数量（十进制字符串）；未启用订单流水线时返回 `None`。
    fn local_position(&self, venue: &str, symbol: &str) -> PyResult<Option<String>> {
        let (v, s) = self.resolve_target(venue, symbol)?;
        Ok(self
            .adapter
            .position_manager
            .as_ref()
            .map(|pm| pm.available_position(&v, &s).normalize().to_string()))
    }

    // ==================== 4. 交易所精度 / 合约规格 / K 线 / 资金费率 / 真实持仓查询 ====================

    /// 查询最小下单量（合约 base 单位，十进制字符串）。`kind` 取 `"market"` 或 `"limit"`。
    #[pyo3(signature = (venue, symbol, kind = "market"))]
    fn min_qty(&self, py: Python<'_>, venue: &str, symbol: &str, kind: &str) -> PyResult<String> {
        let (v, s) = self.resolve_target(venue, symbol)?;
        let pk = parse_precision_kind(kind)?;
        let services = self.venue_services(&v)?.clone();
        let val = self.run_async(py, async move {
            let cache = services.precision(&v).await?;
            cache.min_qty(&s, pk)
        })?;
        Ok(val.normalize().to_string())
    }

    /// 查询下单步进（合约 base 单位，十进制字符串）。
    #[pyo3(signature = (venue, symbol, kind = "market"))]
    fn qty_step(&self, py: Python<'_>, venue: &str, symbol: &str, kind: &str) -> PyResult<String> {
        let (v, s) = self.resolve_target(venue, symbol)?;
        let pk = parse_precision_kind(kind)?;
        let services = self.venue_services(&v)?.clone();
        let val = self.run_async(py, async move {
            let cache = services.precision(&v).await?;
            cache.qty_step(&s, pk)
        })?;
        Ok(val.normalize().to_string())
    }

    /// 按交易所步进向下取整下单量并校验不低于 `min_qty`，返回精确十进制字符串。
    #[pyo3(signature = (venue, symbol, qty, kind = "market"))]
    fn round_qty(
        &self,
        py: Python<'_>,
        venue: &str,
        symbol: &str,
        qty: &Bound<'_, PyAny>,
        kind: &str,
    ) -> PyResult<String> {
        let (v, s) = self.resolve_target(venue, symbol)?;
        let pk = parse_precision_kind(kind)?;
        let raw_qty = parse_decimal_py(qty, "qty")?;
        let services = self.venue_services(&v)?.clone();
        let val = self.run_async(py, async move {
            let cache = services.precision(&v).await?;
            cache.round_qty(&s, pk, raw_qty)
        })?;
        Ok(val.normalize().to_string())
    }

    /// 按交易所 `price_tick` 向下取整限价单价格，返回精确十进制字符串。
    fn round_price(&self, py: Python<'_>, venue: &str, symbol: &str, price: &Bound<'_, PyAny>) -> PyResult<String> {
        let (v, s) = self.resolve_target(venue, symbol)?;
        let raw_price = parse_decimal_py(price, "price")?;
        let services = self.venue_services(&v)?.clone();
        let val = self.run_async(py, async move {
            let cache = services.precision(&v).await?;
            cache.round_price(&s, raw_price)
        })?;
        Ok(val.normalize().to_string())
    }

    /// 查询 USDT 本位永续合约的计价/下单单位规格（`price_unit` / `qty_unit`）。
    fn perp_contract_spec(&self, py: Python<'_>, venue: &str, symbol: &str) -> PyResult<PyPerpContractSpec> {
        let (v, s) = self.resolve_target(venue, symbol)?;
        let info = self
            .venue_services(&v)?
            .exchange_info
            .clone()
            .ok_or_else(|| PyRuntimeError::new_err(format!("no exchange_info configured for '{v}'")))?;
        let spec = self.run_async(py, async move { info.perpetual_contract_spec(&s).await })?;
        Ok(PyPerpContractSpec::from(spec))
    }

    /// 查询账户在该永续合约下的实际 maker/taker 手续费率（需要配置该所 API Key）。
    fn perpetual_trading_fee(&self, py: Python<'_>, venue: &str, symbol: &str) -> PyResult<PyTradingFee> {
        let (v, s) = self.resolve_target(venue, symbol)?;
        let info = self
            .venue_services(&v)?
            .exchange_info
            .clone()
            .ok_or_else(|| PyRuntimeError::new_err(format!("no exchange_info configured for '{v}'")))?;
        let fee = self.run_async(py, async move { info.perpetual_trading_fee(&s).await })?;
        Ok(PyTradingFee::from(fee))
    }

    /// 列出该交易所全部当前可交易的 USDT 本位永续合约（返回 `"BASE/QUOTE"` 列表）。
    fn usdt_perpetual_symbols(&self, py: Python<'_>, venue: &str) -> PyResult<Vec<String>> {
        let v = normalize_venue(venue);
        let info = self
            .venue_services(&v)?
            .exchange_info
            .clone()
            .ok_or_else(|| PyRuntimeError::new_err(format!("no exchange_info configured for '{v}'")))?;
        let syms = self.run_async(py, async move { info.usdt_perpetual_symbols().await })?;
        Ok(syms.into_iter().map(|s| s.to_string()).collect())
    }

    /// 拉取最近 `limit` 根已收盘 K 线（`interval` 支持 `"5m"` 或 `"1h"`）。
    #[pyo3(signature = (venue, symbol, interval = "1h", limit = 100))]
    fn klines(&self, py: Python<'_>, venue: &str, symbol: &str, interval: &str, limit: usize) -> PyResult<Vec<PyKline>> {
        let (v, s) = self.resolve_target(venue, symbol)?;
        let iv = parse_kline_interval(interval)?;
        let client = self
            .venue_services(&v)?
            .market_data
            .clone()
            .ok_or_else(|| PyRuntimeError::new_err(format!("no market data provider configured for '{v}'")))?;
        let bars = self.run_async(py, async move { client.klines(&s, iv, limit).await })?;
        Ok(bars.into_iter().map(PyKline::from).collect())
    }

    /// 拉取开盘时间落在 `[start_ms, end_ms]` 内的全部已收盘 K 线（自动翻页去重）。
    fn klines_range(
        &self,
        py: Python<'_>,
        venue: &str,
        symbol: &str,
        interval: &str,
        start_ms: u64,
        end_ms: u64,
    ) -> PyResult<Vec<PyKline>> {
        let (v, s) = self.resolve_target(venue, symbol)?;
        let iv = parse_kline_interval(interval)?;
        let client = self
            .venue_services(&v)?
            .market_data
            .clone()
            .ok_or_else(|| PyRuntimeError::new_err(format!("no market data provider configured for '{v}'")))?;
        let bars = self.run_async(py, async move { client.klines_range(&s, iv, start_ms, end_ms).await })?;
        Ok(bars.into_iter().map(PyKline::from).collect())
    }

    /// 查询最近 24 小时 USDT 成交额（返回十进制字符串）。
    fn quote_volume_24h(&self, py: Python<'_>, venue: &str, symbol: &str) -> PyResult<String> {
        let (v, s) = self.resolve_target(venue, symbol)?;
        let client = self
            .venue_services(&v)?
            .market_data
            .clone()
            .ok_or_else(|| PyRuntimeError::new_err(format!("no market data provider configured for '{v}'")))?;
        let vol = self.run_async(py, async move { client.quote_volume_24h(&s).await })?;
        Ok(vol.normalize().to_string())
    }

    /// 查询交易所后台该永续合约当前的真实净持仓（单向持仓模式，合约 base 单位，多头为正、空头为负）。
    /// 需要环境变量中已配置该交易所的 API Key。
    fn perp_position(&self, py: Python<'_>, venue: &str, symbol: &str) -> PyResult<String> {
        let (v, s) = self.resolve_target(venue, symbol)?;
        let orders = self.venue_services(&v)?.orders.clone().ok_or_else(|| {
            PyRuntimeError::new_err(format!(
                "no authenticated OrderProvider available for '{v}' (check exchange API key environment variables)"
            ))
        })?;
        let pos = self.run_async(py, async move { orders.perp_position(&s).await })?;
        Ok(pos.normalize().to_string())
    }

    /// 一次性查询该交易所全部 USDT 永续合约的下一期预测资金费率及结算周期。
    fn predicted_funding_rates(&self, py: Python<'_>, venue: &str) -> PyResult<Vec<PyPredictedFundingRate>> {
        let v = normalize_venue(venue);
        let provider = self
            .venue_services(&v)?
            .funding_rates
            .clone()
            .ok_or_else(|| PyRuntimeError::new_err(format!("no funding rate provider configured for '{v}'")))?;
        let rates = self.run_async(py, async move { provider.predicted_funding_rates().await })?;
        Ok(rates.into_iter().map(PyPredictedFundingRate::from).collect())
    }

    /// 查询该永续合约最近 `limit` 次已结算资金费率。
    #[pyo3(signature = (venue, symbol, limit = 20))]
    fn recent_funding_rates(
        &self,
        py: Python<'_>,
        venue: &str,
        symbol: &str,
        limit: usize,
    ) -> PyResult<Vec<PyFundingRate>> {
        let (v, s) = self.resolve_target(venue, symbol)?;
        let provider = self
            .venue_services(&v)?
            .funding_rates
            .clone()
            .ok_or_else(|| PyRuntimeError::new_err(format!("no funding rate provider configured for '{v}'")))?;
        let rates = self.run_async(py, async move { provider.recent_funding_rates(&s, limit).await })?;
        Ok(rates.into_iter().map(PyFundingRate::from).collect())
    }

    /// 查询 `[start_ms, end_ms]` 区间内的历史结算资金费率（自动翻页）。
    #[pyo3(signature = (venue, symbol, start_ms, end_ms = None))]
    fn funding_rate_history(
        &self,
        py: Python<'_>,
        venue: &str,
        symbol: &str,
        start_ms: u64,
        end_ms: Option<u64>,
    ) -> PyResult<Vec<PyFundingRate>> {
        let (v, s) = self.resolve_target(venue, symbol)?;
        let provider = self
            .venue_services(&v)?
            .funding_rates
            .clone()
            .ok_or_else(|| PyRuntimeError::new_err(format!("no funding rate provider configured for '{v}'")))?;
        let rates = self.run_async(py, async move { provider.funding_rate_history(&s, start_ms, end_ms).await })?;
        Ok(rates.into_iter().map(PyFundingRate::from).collect())
    }

    /// 一次性查询该交易所全部 USDT 永续合约的公开市场快照（标记价、指数价、24h 成交额、精度、面值与费率）。
    fn perpetual_market_snapshots(&self, py: Python<'_>, venue: &str) -> PyResult<Vec<PyPerpMarketSnapshot>> {
        let v = normalize_venue(venue);
        let provider = self
            .venue_services(&v)?
            .perp_market
            .clone()
            .ok_or_else(|| PyRuntimeError::new_err(format!("no perp market provider configured for '{v}'")))?;
        let snaps = self.run_async(py, async move { provider.perpetual_market_snapshots().await })?;
        Ok(snaps.into_iter().map(PyPerpMarketSnapshot::from).collect())
    }

    /// 按需拉取单个永续合约的 REST 多档订单簿快照（默认 Top 20 档）。
    #[pyo3(signature = (venue, symbol, limit = 20))]
    fn fetch_order_book(&self, py: Python<'_>, venue: &str, symbol: &str, limit: usize) -> PyResult<PyOrderBook> {
        let (v, s) = self.resolve_target(venue, symbol)?;
        let provider = self
            .venue_services(&v)?
            .market_data
            .clone()
            .ok_or_else(|| PyRuntimeError::new_err(format!("no market data provider configured for '{v}'")))?;
        let book = self.run_async(py, async move { provider.fetch_order_book(&s, limit).await })?;
        Ok(PyOrderBook::from(book))
    }

    // ==================== 4.5 永续合约账户余额、逐仓保证金与真实资金费账单 ====================

    /// 查询该永续合约交易所的 USDT 账户余额与总净值快照（需配置对应交易所 API Key）。
    fn perp_account_balance(&self, py: Python<'_>, venue: &str) -> PyResult<PyPerpAccountBalance> {
        let v = normalize_venue(venue);
        let acct = self.venue_services(&v)?.perp_account.clone().ok_or_else(|| {
            PyRuntimeError::new_err(format!(
                "no authenticated PerpAccountProvider available for '{v}' (check exchange API key environment variables)"
            ))
        })?;
        let bal = self.run_async(py, async move { acct.perp_account_balance().await })?;
        Ok(PyPerpAccountBalance::from(bal))
    }

    /// 批量查询该永续合约交易所当前全部非零活跃持仓及逐仓保证金/强平风险详情。
    fn perp_positions(&self, py: Python<'_>, venue: &str) -> PyResult<Vec<PyPerpPosition>> {
        let v = normalize_venue(venue);
        let acct = self.venue_services(&v)?.perp_account.clone().ok_or_else(|| {
            PyRuntimeError::new_err(format!(
                "no authenticated PerpAccountProvider available for '{v}' (check exchange API key environment variables)"
            ))
        })?;
        let list = self.run_async(py, async move { acct.perp_positions().await })?;
        Ok(list.into_iter().map(PyPerpPosition::from).collect())
    }

    /// 只读核验该永续合约交易所账户是否处于单向持仓模式且未开启违规联合保证金（不合规则抛 `RuntimeError`）。
    fn verify_one_way_mode(&self, py: Python<'_>, venue: &str) -> PyResult<()> {
        let v = normalize_venue(venue);
        let acct = self.venue_services(&v)?.perp_account.clone().ok_or_else(|| {
            PyRuntimeError::new_err(format!(
                "no authenticated PerpAccountProvider available for '{v}' (check exchange API key environment variables)"
            ))
        })?;
        self.run_async(py, async move { acct.verify_one_way_mode().await })
    }

    /// 开仓前准备单个合约：切换为逐仓模式（`Isolated`）并设定表观杠杆倍数（默认 `2x`）。
    /// 安全锁：在 `EngineRunner(live=False)` 模拟盘模式下拒绝向真实交易所发起写操作。
    #[pyo3(signature = (venue, symbol, leverage = 2))]
    fn prepare_isolated_symbol(&self, py: Python<'_>, venue: &str, symbol: &str, leverage: u32) -> PyResult<()> {
        if !self.adapter.live {
            return Err(PyRuntimeError::new_err(
                "prepare_isolated_symbol is disabled when EngineRunner(live=False)",
            ));
        }
        let (v, s) = self.resolve_target(venue, symbol)?;
        let acct = self.venue_services(&v)?.perp_account.clone().ok_or_else(|| {
            PyRuntimeError::new_err(format!(
                "no authenticated PerpAccountProvider available for '{v}' (check exchange API key environment variables)"
            ))
        })?;
        self.run_async(py, async move { acct.prepare_isolated_symbol(&s, leverage).await })
    }

    /// 调节活跃逐仓仓位的保证金（USDT）：正数追加保证金，负数减少保证金。
    /// 安全锁：在 `EngineRunner(live=False)` 模拟盘模式下拒绝向真实交易所发起写操作。
    fn adjust_isolated_margin(
        &self,
        py: Python<'_>,
        venue: &str,
        symbol: &str,
        amount_usdt: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        if !self.adapter.live {
            return Err(PyRuntimeError::new_err(
                "adjust_isolated_margin is disabled when EngineRunner(live=False)",
            ));
        }
        let (v, s) = self.resolve_target(venue, symbol)?;
        let amt = parse_decimal_py(amount_usdt, "amount_usdt")?;
        let acct = self.venue_services(&v)?.perp_account.clone().ok_or_else(|| {
            PyRuntimeError::new_err(format!(
                "no authenticated PerpAccountProvider available for '{v}' (check exchange API key environment variables)"
            ))
        })?;
        self.run_async(py, async move { acct.adjust_isolated_margin(&s, amt).await })
    }

    /// 拉取交易所签名账单中该合约自 `start_ms`（含）起的真实已结算资金费流水（按 `tran_id` 升序）。
    #[pyo3(signature = (venue, symbol, start_ms = None))]
    fn funding_income(
        &self,
        py: Python<'_>,
        venue: &str,
        symbol: &str,
        start_ms: Option<u64>,
    ) -> PyResult<Vec<PyFundingIncome>> {
        let (v, s) = self.resolve_target(venue, symbol)?;
        let provider = self.venue_services(&v)?.funding_fees.clone().ok_or_else(|| {
            PyRuntimeError::new_err(format!(
                "no authenticated FundingFeeProvider available for '{v}' (check exchange API key environment variables)"
            ))
        })?;
        let records = self.run_async(py, async move { provider.funding_income(&s, start_ms).await })?;
        Ok(records.into_iter().map(PyFundingIncome::from).collect())
    }

    // ==================== 5. 本地离线测试注入（仅 MockRunner 开启） ====================

    /// 仅在 `MockRunner` 中可用：向 `TopicBus` 注入一帧测试 BBO 行情。
    #[pyo3(signature = (venue, symbol, bid, ask, *, bid_size = None, ask_size = None, ts_ms = None))]
    #[allow(clippy::too_many_arguments)]
    fn publish_mock_quote(
        &self,
        py: Python<'_>,
        venue: &str,
        symbol: &str,
        bid: &Bound<'_, PyAny>,
        ask: &Bound<'_, PyAny>,
        bid_size: Option<&Bound<'_, PyAny>>,
        ask_size: Option<&Bound<'_, PyAny>>,
        ts_ms: Option<u64>,
    ) -> PyResult<()> {
        if !self.adapter.allow_mock_publish {
            return Err(PyRuntimeError::new_err("publish_mock_quote is only allowed in MockRunner"));
        }
        let (v, s) = self.resolve_target(venue, symbol)?;
        let bid_dec = parse_decimal_py(bid, "bid")?;
        let ask_dec = parse_decimal_py(ask, "ask")?;
        let bid_sz = match bid_size {
            Some(x) => parse_decimal_py(x, "bid_size")?,
            None => Decimal::ONE,
        };
        let ask_sz = match ask_size {
            Some(x) => parse_decimal_py(x, "ask_size")?,
            None => Decimal::ONE,
        };
        let quote = Quote {
            bid: bid_dec,
            bid_size: bid_sz,
            ask: ask_dec,
            ask_size: ask_sz,
            ts_ms: ts_ms.unwrap_or_else(crate::market_data::now_ms),
        };
        // 若刚在同一回调内调用了 subscribe_*，短暂释放 GIL 让后台 MarketDataCache 先接好该合约的流再发布。
        py.allow_threads(|| std::thread::sleep(Duration::from_millis(2)));
        self.adapter.bus().publish(Topic::quote(v, s), quote);
        py.allow_threads(|| std::thread::sleep(Duration::from_millis(2)));
        Ok(())
    }

    /// 仅在 `MockRunner` 中可用：向 `TopicBus` 注入一帧多档测试订单簿。
    /// `bids` / `asks` 为 `list[tuple[Decimal|str|int, Decimal|str|int]]`。
    #[pyo3(signature = (venue, symbol, bids, asks, *, ts_ms = None))]
    fn publish_mock_order_book(
        &self,
        py: Python<'_>,
        venue: &str,
        symbol: &str,
        bids: Vec<(Bound<'_, PyAny>, Bound<'_, PyAny>)>,
        asks: Vec<(Bound<'_, PyAny>, Bound<'_, PyAny>)>,
        ts_ms: Option<u64>,
    ) -> PyResult<()> {
        if !self.adapter.allow_mock_publish {
            return Err(PyRuntimeError::new_err("publish_mock_order_book is only allowed in MockRunner"));
        }
        let (v, s) = self.resolve_target(venue, symbol)?;
        let parse_side = |levels: Vec<(Bound<'_, PyAny>, Bound<'_, PyAny>)>, label: &str| -> PyResult<Vec<(Decimal, Decimal)>> {
            levels
                .into_iter()
                .map(|(p, q)| Ok((parse_decimal_py(&p, label)?, parse_decimal_py(&q, label)?)))
                .collect()
        };
        let book = OrderBookLevels {
            bids: Arc::new(parse_side(bids, "bids")?),
            asks: Arc::new(parse_side(asks, "asks")?),
            ts_ms: ts_ms.unwrap_or_else(crate::market_data::now_ms),
        };
        py.allow_threads(|| std::thread::sleep(Duration::from_millis(2)));
        self.adapter.bus().publish(Topic::order_book(v, s), book);
        py.allow_threads(|| std::thread::sleep(Duration::from_millis(2)));
        Ok(())
    }
}
