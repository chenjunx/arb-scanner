//! Python 策略运行器：
//! - [`EngineRunner`]：生产/模拟盘运行器，装配四家 USDT 永续合约交易所
//!   （`binance_futures` / `gate_futures` / `okx_futures` / `bitget_futures`）的
//!   公共 WS 行情、K 线、合约精度、资金费率，以及 `--live` 下的私有订单流、
//!   `RiskService`、`ExecutionService`、`OrderManager`、Redis 仓位与资金费记账。
//! - [`MockRunner`]：纯内存确定性沙箱，完整串联 `TopicBus -> RiskService ->
//!   ExecutionService -> OrderStreamSource -> OrderManager -> PositionManager`，
//!   供离线自动化测试与本地策略快速联调使用，无需联网或启动 Redis。

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Context;
use async_trait::async_trait;
use futures_util::{FutureExt, StreamExt};
use log::info;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use rust_decimal::Decimal;
use rust_decimal::prelude::{FromPrimitive, Signed};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;

use crate::accounting::{
    FundingFeeProvider, FundingIncomeRecord, PerpAccountBalance, PerpAccountProvider, PerpPositionDetail,
};
use crate::cli::wiring::{self, ManualLeg};
use crate::engine::ArbitrageEngine;
use crate::exchange_info::binance::BinanceExchangeInfoProvider;
use crate::exchange_info::bitget::BitgetExchangeInfoProvider;
use crate::exchange_info::gate::GateExchangeInfoProvider;
use crate::exchange_info::okx::OkxExchangeInfoProvider;
use crate::exchange_info::types::{
    FundingRateRecord, MarketPrecision, PerpContractSpec, PerpMarketSnapshot, PredictedFundingRate, QtyPrecision,
    TradingFee,
};
use crate::exchange_info::{ExchangeInfoProvider, FundingRateProvider, PerpMarketProvider, PrecisionCache};
use crate::market_data::binance_futures::{BinanceFuturesMarketClient, BinanceFuturesSource};
use crate::market_data::bitget_futures::{BitgetFuturesMarketClient, BitgetFuturesSource};
use crate::market_data::cache::MarketDataCache;
use crate::market_data::gate_futures::{GateFuturesMarketClient, GateFuturesSource};
use crate::market_data::okx_futures::{OkxFuturesMarketClient, OkxFuturesSource};
use crate::market_data::orderbook::OrderBookLevels;
use crate::market_data::{Kline, KlineInterval, MarketDataProvider, MarketDataSource, now_ms};
use crate::net;
use crate::order::OrderProvider;
use crate::order::binance_futures::{BinanceFuturesOrderProvider, BinanceFuturesUserDataStream};
use crate::order::bitget_futures::{BitgetFuturesOrderProvider, BitgetFuturesPrivateOrderStream};
use crate::order::contract_size::ContractSizeCache;
use crate::order::gate_futures::{GateFuturesOrderProvider, GateFuturesPrivateOrderStream};
use crate::order::okx_futures::{OkxFuturesOrderProvider, OkxFuturesPrivateOrderStream};
use crate::order::types::{
    LimitIocOrderRequest, LimitOrderRequest, MarginMode, MarketOrderRequest, OrderAmount, OrderResult, OrderSide,
    OrderStatus,
};
use crate::order_manager::id_allocator::InMemoryOrderIdAllocator;
use crate::order_manager::risk_service::RiskLimits;
use crate::order_manager::stream::{ExchangeOrderUpdate, OrderStreamSource, StreamHandle};
use crate::order_manager::{ExchangeAdapter, ExecutionService, InMemoryOrderStore, OrderManager, RiskService};
use crate::position::{InMemoryPositionStore, PositionManager};
use crate::pricing::FeeUsdtConverter;
use crate::strategy::Strategy;
use crate::strategy::cross_funding::PerpExchange;
use crate::topic::{Topic, TopicBus};
use crate::types::{Quote, Symbol, Venue, VenueSubscription};

use super::adapter::{PyStrategyAdapter, QueryRuntime, VenueServices, extract_strategy_info};
use super::{
    anyhow_to_pyerr, ensure_runtime_init, normalize_venue, parse_decimal_py, parse_margin_mode, parse_perp_exchange,
    parse_venue_symbol,
};

fn build_tokio_runtime() -> anyhow::Result<tokio::runtime::Runtime> {
    let workers = std::thread::available_parallelism()
        .map(|n| n.get().max(4))
        .unwrap_or(4);
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .enable_all()
        .build()
        .context("failed to build tokio multi-thread runtime")
}

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut sigterm) => {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => info!("received Ctrl+C, shutting down engine..."),
                    _ = sigterm.recv() => info!("received SIGTERM, shutting down engine..."),
                }
            }
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
                info!("received Ctrl+C, shutting down engine...");
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
        info!("received Ctrl+C, shutting down engine...");
    }
}

fn order_account_and_funding<P>(
    provider: P,
) -> (
    Arc<dyn OrderProvider>,
    Arc<dyn PerpAccountProvider>,
    Arc<dyn FundingFeeProvider>,
)
where
    P: OrderProvider + PerpAccountProvider + FundingFeeProvider + 'static,
{
    let arc = Arc::new(provider);
    (arc.clone(), arc.clone(), arc)
}

fn info_providers<P>(
    provider: P,
) -> (
    Arc<dyn ExchangeInfoProvider>,
    Arc<dyn FundingRateProvider>,
    Arc<dyn PerpMarketProvider>,
)
where
    P: ExchangeInfoProvider + FundingRateProvider + PerpMarketProvider + 'static,
{
    let arc = Arc::new(provider);
    (arc.clone(), arc.clone(), arc)
}

/// 单个永续合约交易所的接入与风控配置。
#[pyclass(name = "VenueConfig")]
#[derive(Clone, Debug)]
pub struct VenueConfig {
    pub(crate) exchange: PerpExchange,
    pub(crate) venue: Venue,
    pub(crate) symbols: Vec<Symbol>,
    pub(crate) margin_mode: MarginMode,
    pub(crate) testnet: bool,
    pub(crate) limits: RiskLimits,
}

#[pymethods]
impl VenueConfig {
    #[new]
    #[pyo3(signature = (venue, symbols = Vec::new(), *, margin_mode = "cross", testnet = false, max_order_amount = None, max_position = None, max_orders_per_window = None))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        venue: &str,
        symbols: Vec<String>,
        margin_mode: &str,
        testnet: bool,
        max_order_amount: Option<&Bound<'_, PyAny>>,
        max_position: Option<&Bound<'_, PyAny>>,
        max_orders_per_window: Option<u32>,
    ) -> PyResult<Self> {
        let (exchange, norm_venue) = parse_perp_exchange(venue)?;
        let mode = parse_margin_mode(margin_mode)?;

        let mut dedup: BTreeSet<(String, String)> = BTreeSet::new();
        let mut parsed_symbols = Vec::new();
        for raw in symbols {
            let sym = parse_venue_symbol(&norm_venue, &raw)?;
            if dedup.insert((sym.base.to_string(), sym.quote.to_string())) {
                parsed_symbols.push(sym);
            }
        }

        let limits = RiskLimits {
            max_order_amount: match max_order_amount {
                Some(v) => parse_decimal_py(v, "max_order_amount")?,
                None => Decimal::MAX,
            },
            max_position: match max_position {
                Some(v) => parse_decimal_py(v, "max_position")?,
                None => Decimal::MAX,
            },
            max_orders_per_window: max_orders_per_window.unwrap_or(u32::MAX),
        };

        Ok(Self {
            exchange,
            venue: norm_venue,
            symbols: parsed_symbols,
            margin_mode: mode,
            testnet,
            limits,
        })
    }

    #[getter]
    fn venue(&self) -> String {
        self.venue.to_string()
    }

    #[getter]
    fn symbols(&self) -> Vec<String> {
        self.symbols.iter().map(ToString::to_string).collect()
    }

    fn __repr__(&self) -> String {
        format!(
            "VenueConfig(venue='{}', symbols={:?}, testnet={})",
            self.venue,
            self.symbols(),
            self.testnet
        )
    }
}

/// 永续合约生产/模拟盘引擎运行器。
#[pyclass(name = "EngineRunner")]
pub struct EngineRunner {
    venues: Vec<VenueConfig>,
    live: bool,
    redis_url: Option<String>,
    proxy: Option<String>,
    report_interval_secs: u64,
    funding_interval_secs: u64,
    funding_initial_lookback_hours: u64,
    timer_interval_ms: Option<u64>,
    enable_notifications: bool,
}

#[pymethods]
impl EngineRunner {
    #[new]
    #[pyo3(signature = (venues, *, live = false, redis_url = None, proxy = None, report_interval_secs = 300, funding_interval_secs = 1800, funding_initial_lookback_hours = 168, timer_interval_ms = Some(1000), enable_notifications = true))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        venues: Vec<VenueConfig>,
        live: bool,
        redis_url: Option<String>,
        proxy: Option<String>,
        report_interval_secs: u64,
        funding_interval_secs: u64,
        funding_initial_lookback_hours: u64,
        timer_interval_ms: Option<u64>,
        enable_notifications: bool,
    ) -> PyResult<Self> {
        if venues.is_empty() {
            return Err(PyValueError::new_err("venues must contain at least one VenueConfig"));
        }
        let mut seen = HashSet::new();
        for cfg in &venues {
            if !seen.insert(cfg.venue.clone()) {
                return Err(PyValueError::new_err(format!(
                    "duplicate VenueConfig for venue '{}'",
                    cfg.venue
                )));
            }
        }
        Ok(Self {
            venues,
            live,
            redis_url,
            proxy,
            report_interval_secs,
            funding_interval_secs,
            funding_initial_lookback_hours,
            timer_interval_ms: timer_interval_ms.filter(|&ms| ms > 0),
            enable_notifications,
        })
    }

    /// 阻塞运行给定的 Python 策略实例，支持 `Ctrl+C` / `SIGTERM` 或策略内 `ctx.request_stop()` 优雅退出。
    fn run(&self, py: Python<'_>, strategy: Bound<'_, PyAny>) -> PyResult<()> {
        ensure_runtime_init();
        let (strategy_name, callbacks) = extract_strategy_info(&strategy)?;
        let py_strategy = strategy.unbind();

        let venues = self.venues.clone();
        let live = self.live;
        let redis_url = self.redis_url.clone().unwrap_or_else(wiring::redis_url);
        let proxy = self.proxy.clone().or_else(net::proxy_from_env);
        let report_interval_secs = self.report_interval_secs;
        let funding_interval_secs = self.funding_interval_secs;
        let funding_initial_lookback_hours = self.funding_initial_lookback_hours;
        let timer_interval_ms = self.timer_interval_ms;
        let enable_notifications = self.enable_notifications;

        py.allow_threads(|| {
            let rt = build_tokio_runtime()?;
            let query_rt = QueryRuntime::new()?;

            let res = rt.block_on(async move {
                let bus = Arc::new(TopicBus::new());
                let mut venue_services_map = HashMap::new();
                let mut legs = Vec::new();
                let mut funding_providers: HashMap<Venue, Arc<dyn FundingFeeProvider>> = HashMap::new();
                let mut sources: Vec<Box<dyn MarketDataSource>> = Vec::new();
                let mut all_symbols_set: BTreeSet<(String, String)> = BTreeSet::new();
                let mut initial_by_venue: HashMap<Venue, Vec<Symbol>> = HashMap::new();
                let mut pinned_set: HashSet<(Venue, Symbol)> = HashSet::new();

                for cfg in &venues {
                    initial_by_venue.insert(cfg.venue.clone(), cfg.symbols.clone());
                    for s in &cfg.symbols {
                        all_symbols_set.insert((s.base.to_string(), s.quote.to_string()));
                        pinned_set.insert((cfg.venue.clone(), s.clone()));
                    }
                    let venue = cfg.venue.clone();

                    match cfg.exchange {
                        PerpExchange::Binance => {
                            let (exchange_info, funding_rates, perp_market) = if live {
                                info_providers(BinanceExchangeInfoProvider::from_env(
                                    venue.clone(),
                                    cfg.testnet,
                                    proxy.as_deref(),
                                )?)
                            } else {
                                match BinanceExchangeInfoProvider::from_env(
                                    venue.clone(),
                                    cfg.testnet,
                                    proxy.as_deref(),
                                ) {
                                    Ok(p) => info_providers(p),
                                    Err(_) => info_providers(BinanceExchangeInfoProvider::new_public(
                                        venue.clone(),
                                        cfg.testnet,
                                        proxy.as_deref(),
                                    )?),
                                }
                            };
                            let market_data: Arc<dyn MarketDataProvider> = Arc::new(BinanceFuturesMarketClient::new(
                                venue.clone(),
                                cfg.testnet,
                                proxy.as_deref(),
                            )?);

                            let (orders, perp_account, funding_fees) = if live {
                                let (orders, perp_account, funding) = order_account_and_funding(
                                    BinanceFuturesOrderProvider::from_env(
                                        venue.clone(),
                                        cfg.testnet,
                                        proxy.as_deref(),
                                    )?,
                                );
                                let stream: Box<dyn OrderStreamSource> = Box::new(
                                    BinanceFuturesUserDataStream::from_env(
                                        venue.clone(),
                                        cfg.testnet,
                                        proxy.as_deref(),
                                        cfg.symbols.clone(),
                                    )
                                    .context("failed to build binance_futures user data stream")?,
                                );
                                legs.push(ManualLeg {
                                    venue: venue.clone(),
                                    provider: orders.clone(),
                                    stream,
                                    limits: cfg.limits.clone(),
                                });
                                funding_providers.insert(venue.clone(), funding.clone());
                                (Some(orders), Some(perp_account), Some(funding))
                            } else {
                                match BinanceFuturesOrderProvider::from_env(
                                    venue.clone(),
                                    cfg.testnet,
                                    proxy.as_deref(),
                                ) {
                                    Ok(p) => {
                                        let (o, a, f) = order_account_and_funding(p);
                                        (Some(o), Some(a), Some(f))
                                    }
                                    Err(_) => (None, None, None),
                                }
                            };

                            // 始终挂载 WS 行情源：初始 symbols 为空时静默挂起零建连，运行期收到动态订阅立即唤醒建连。
                            sources.push(Box::new(BinanceFuturesSource::new(
                                venue.clone(),
                                cfg.symbols.clone(),
                                cfg.testnet,
                                proxy.clone(),
                            )));

                            venue_services_map.insert(
                                venue,
                                VenueServices::new(
                                    Some(exchange_info),
                                    Some(funding_rates),
                                    Some(perp_market),
                                    Some(market_data),
                                    orders,
                                )
                                .with_account_and_funding(perp_account, funding_fees),
                            );
                        }
                        PerpExchange::Gate => {
                            let (exchange_info, funding_rates, perp_market) = if live {
                                info_providers(GateExchangeInfoProvider::from_env(
                                    venue.clone(),
                                    proxy.as_deref(),
                                )?)
                            } else {
                                match GateExchangeInfoProvider::from_env(venue.clone(), proxy.as_deref()) {
                                    Ok(p) => info_providers(p),
                                    Err(_) => info_providers(GateExchangeInfoProvider::new_public(
                                        venue.clone(),
                                        proxy.as_deref(),
                                    )?),
                                }
                            };
                            let contract_sizes = Arc::new(ContractSizeCache::new(exchange_info.clone()));
                            let market_data: Arc<dyn MarketDataProvider> =
                                Arc::new(GateFuturesMarketClient::new(venue.clone(), proxy.as_deref())?);

                            let (orders, perp_account, funding_fees) = if live {
                                let (orders, perp_account, funding) = order_account_and_funding(
                                    GateFuturesOrderProvider::from_env(
                                        venue.clone(),
                                        contract_sizes.clone(),
                                        proxy.as_deref(),
                                    )?,
                                );
                                let stream: Box<dyn OrderStreamSource> = Box::new(
                                    GateFuturesPrivateOrderStream::from_env(
                                        venue.clone(),
                                        contract_sizes,
                                        proxy.as_deref(),
                                    )
                                    .context("failed to build gate_futures private order stream")?,
                                );
                                legs.push(ManualLeg {
                                    venue: venue.clone(),
                                    provider: orders.clone(),
                                    stream,
                                    limits: cfg.limits.clone(),
                                });
                                funding_providers.insert(venue.clone(), funding.clone());
                                (Some(orders), Some(perp_account), Some(funding))
                            } else {
                                match GateFuturesOrderProvider::from_env(venue.clone(), contract_sizes, proxy.as_deref())
                                {
                                    Ok(p) => {
                                        let (o, a, f) = order_account_and_funding(p);
                                        (Some(o), Some(a), Some(f))
                                    }
                                    Err(_) => (None, None, None),
                                }
                            };

                            sources.push(Box::new(GateFuturesSource::new(
                                venue.clone(),
                                cfg.symbols.clone(),
                                proxy.clone(),
                            )?));

                            venue_services_map.insert(
                                venue,
                                VenueServices::new(
                                    Some(exchange_info),
                                    Some(funding_rates),
                                    Some(perp_market),
                                    Some(market_data),
                                    orders,
                                )
                                .with_account_and_funding(perp_account, funding_fees),
                            );
                        }
                        PerpExchange::Okx => {
                            let (exchange_info, funding_rates, perp_market) =
                                info_providers(OkxExchangeInfoProvider::new(venue.clone(), proxy.as_deref())?);
                            let contract_sizes = Arc::new(ContractSizeCache::new(exchange_info.clone()));
                            let market_data: Arc<dyn MarketDataProvider> =
                                Arc::new(OkxFuturesMarketClient::new(venue.clone(), proxy.as_deref())?);

                            let (orders, perp_account, funding_fees) = if live {
                                let (orders, perp_account, funding) = order_account_and_funding(
                                    OkxFuturesOrderProvider::from_env(
                                        venue.clone(),
                                        cfg.margin_mode,
                                        contract_sizes.clone(),
                                        proxy.as_deref(),
                                    )?,
                                );
                                let stream: Box<dyn OrderStreamSource> = Box::new(
                                    OkxFuturesPrivateOrderStream::from_env(
                                        venue.clone(),
                                        contract_sizes,
                                        proxy.as_deref(),
                                    )
                                    .context("failed to build okx_futures private order stream")?,
                                );
                                legs.push(ManualLeg {
                                    venue: venue.clone(),
                                    provider: orders.clone(),
                                    stream,
                                    limits: cfg.limits.clone(),
                                });
                                funding_providers.insert(venue.clone(), funding.clone());
                                (Some(orders), Some(perp_account), Some(funding))
                            } else {
                                match OkxFuturesOrderProvider::from_env(
                                    venue.clone(),
                                    cfg.margin_mode,
                                    contract_sizes,
                                    proxy.as_deref(),
                                ) {
                                    Ok(p) => {
                                        let (o, a, f) = order_account_and_funding(p);
                                        (Some(o), Some(a), Some(f))
                                    }
                                    Err(_) => (None, None, None),
                                }
                            };

                            sources.push(Box::new(OkxFuturesSource::new(
                                venue.clone(),
                                cfg.symbols.clone(),
                                proxy.clone(),
                            )));

                            venue_services_map.insert(
                                venue,
                                VenueServices::new(
                                    Some(exchange_info),
                                    Some(funding_rates),
                                    Some(perp_market),
                                    Some(market_data),
                                    orders,
                                )
                                .with_account_and_funding(perp_account, funding_fees),
                            );
                        }
                        PerpExchange::Bitget => {
                            let (exchange_info, funding_rates, perp_market) = info_providers(
                                BitgetExchangeInfoProvider::new(venue.clone(), proxy.as_deref())?,
                            );
                            let market_data: Arc<dyn MarketDataProvider> =
                                Arc::new(BitgetFuturesMarketClient::new(venue.clone(), proxy.as_deref())?);

                            let (orders, perp_account, funding_fees) = if live {
                                let (orders, perp_account, funding) = order_account_and_funding(
                                    BitgetFuturesOrderProvider::from_env(
                                        venue.clone(),
                                        cfg.margin_mode,
                                        proxy.as_deref(),
                                    )?,
                                );
                                let stream: Box<dyn OrderStreamSource> = Box::new(
                                    BitgetFuturesPrivateOrderStream::from_env(venue.clone(), proxy.as_deref())
                                        .context("failed to build bitget_futures private order stream")?,
                                );
                                legs.push(ManualLeg {
                                    venue: venue.clone(),
                                    provider: orders.clone(),
                                    stream,
                                    limits: cfg.limits.clone(),
                                });
                                funding_providers.insert(venue.clone(), funding.clone());
                                (Some(orders), Some(perp_account), Some(funding))
                            } else {
                                match BitgetFuturesOrderProvider::from_env(
                                    venue.clone(),
                                    cfg.margin_mode,
                                    proxy.as_deref(),
                                ) {
                                    Ok(p) => {
                                        let (o, a, f) = order_account_and_funding(p);
                                        (Some(o), Some(a), Some(f))
                                    }
                                    Err(_) => (None, None, None),
                                }
                            };

                            sources.push(Box::new(BitgetFuturesSource::new(
                                venue.clone(),
                                cfg.symbols.clone(),
                                proxy.clone(),
                            )));

                            venue_services_map.insert(
                                venue,
                                VenueServices::new(
                                    Some(exchange_info),
                                    Some(funding_rates),
                                    Some(perp_market),
                                    Some(market_data),
                                    orders,
                                )
                                .with_account_and_funding(perp_account, funding_fees),
                            );
                        }
                    }
                }

                let all_symbols: Vec<Symbol> = all_symbols_set
                    .into_iter()
                    .map(|(b, q)| Symbol::new(b, q))
                    .collect();

                let (order_manager, stream_handles) = if live {
                    let services = wiring::PipelineServices {
                        report_interval: (report_interval_secs > 0)
                            .then(|| Duration::from_secs(report_interval_secs)),
                        funding: (funding_interval_secs > 0).then(|| wiring::FundingSettings {
                            providers: funding_providers,
                            poll_interval: Duration::from_secs(funding_interval_secs),
                            initial_lookback: Duration::from_secs(funding_initial_lookback_hours * 3600),
                        }),
                    };
                    let pipeline = wiring::build_manual_pipeline(
                        &redis_url,
                        bus.clone(),
                        &all_symbols,
                        legs,
                        HashMap::new(),
                        services,
                    )
                    .await?;
                    (Some(pipeline.order_manager), pipeline.stream_handles)
                } else {
                    info!("EngineRunner({strategy_name}): paper mode (live=False), order execution disabled");
                    (None, Vec::new())
                };

                // 统一挂载 Rust `ReportTracker` 监听 `Topic::report()`，并在退出 `invoke_stop` 后优雅排空：
                // 注意：若 `live && report_interval_secs > 0`，`build_manual_pipeline` 内部已挂载过带持仓板块的
                // `ReportTracker`，此处不重复挂载以免双倍推送。
                let (report_stop_tx, report_stop_rx) = watch::channel(false);
                let report_handle = if live && report_interval_secs > 0 {
                    None
                } else {
                    let channels = wiring::build_report_channels(proxy.as_deref(), enable_notifications);
                    let tracker = if report_interval_secs > 0 {
                        crate::report::ReportTracker::new(
                            Vec::new(),
                            channels,
                            Duration::from_secs(report_interval_secs),
                        )
                    } else {
                        crate::report::ReportTracker::instant_only(channels)
                    };
                    Some(tracker.with_bus(&bus).spawn_with_shutdown(report_stop_rx))
                };

                let position_manager = order_manager.as_ref().map(|om| om.position_manager().clone());
                let (stop_tx, mut stop_rx) = watch::channel(false);

                let market_data_cache = Arc::new(MarketDataCache::new());
                let cache_handle = market_data_cache
                    .clone()
                    .spawn_for_venues(bus.clone(), initial_by_venue.clone());

                let adapter = PyStrategyAdapter::new(
                    strategy_name,
                    bus.clone(),
                    py_strategy,
                    callbacks,
                    query_rt,
                    venue_services_map,
                    market_data_cache,
                    pinned_set,
                    order_manager,
                    position_manager,
                    None,
                    live,
                    false,
                    stop_tx,
                );

                let source_handles: Vec<JoinHandle<()>> =
                    sources.into_iter().map(|s| s.spawn(bus.clone())).collect();

                let timer_handle = match timer_interval_ms {
                    Some(ms) if callbacks.has_on_timer => {
                        let timer_adapter = adapter.clone();
                        Some(tokio::spawn(async move {
                            let mut interval = tokio::time::interval(Duration::from_millis(ms));
                            // 跳过立即触发的第 0 拍，让 init 先完成。
                            interval.tick().await;
                            loop {
                                interval.tick().await;
                                timer_adapter.invoke_timer(now_ms());
                            }
                        }))
                    }
                    _ => None,
                };

                let strategies: Vec<Box<dyn Strategy>> = vec![Box::new(adapter.clone())];
                let engine_fut = ArbitrageEngine::new(strategies)
                    .with_pinned_symbols(initial_by_venue)
                    .run(bus);

                let run_result: anyhow::Result<()> = tokio::select! {
                    res = engine_fut => res,
                    _ = wait_for_shutdown_signal() => Ok(()),
                    _ = async {
                        while !*stop_rx.borrow_and_update() {
                            if stop_rx.changed().await.is_err() {
                                std::future::pending::<()>().await;
                            }
                        }
                    } => {
                        info!("strategy called request_stop(), shutting down engine...");
                        Ok(())
                    }
                };

                if let Some(h) = timer_handle {
                    h.abort();
                }
                adapter.invoke_stop();
                let _ = report_stop_tx.send(true);
                if let Some(rh) = report_handle {
                    let _ = tokio::time::timeout(Duration::from_secs(5), rh).await;
                }
                cache_handle.abort();
                for handle in stream_handles.into_iter().chain(source_handles) {
                    handle.abort();
                }

                run_result
            });
            rt.shutdown_timeout(Duration::from_secs(1));
            res
        })
        .map_err(anyhow_to_pyerr)
    }
}

// ============================================================================
// MockRunner：离线确定性沙箱（完整走真实 RiskService -> ExecutionService -> OrderManager）
// ============================================================================

/// 离线沙箱里单个模拟 venue 的配置。
#[pyclass(name = "MockVenueConfig")]
#[derive(Clone, Debug)]
pub struct MockVenueConfig {
    pub(crate) venue: Venue,
    pub(crate) symbols: Vec<Symbol>,
    pub(crate) initial_mid: Decimal,
    pub(crate) spread: f64,
    pub(crate) volatility: f64,
    pub(crate) tick_interval_ms: Option<u64>,
    pub(crate) limits: RiskLimits,
    pub(crate) price_unit: Decimal,
    pub(crate) qty_unit: Decimal,
    pub(crate) qty_step: Decimal,
    pub(crate) min_qty: Decimal,
    pub(crate) price_tick: Decimal,
    pub(crate) custom_snapshots: Vec<PerpMarketSnapshot>,
    pub(crate) predicted_rates: Vec<PredictedFundingRate>,
    pub(crate) recent_rates: HashMap<Symbol, Vec<FundingRateRecord>>,
    pub(crate) custom_books: HashMap<Symbol, OrderBookLevels>,
    pub(crate) drop_ws_updates: bool,
    pub(crate) account_balance: PerpAccountBalance,
    pub(crate) one_way_mode: bool,
    pub(crate) funding_incomes: HashMap<Symbol, Vec<FundingIncomeRecord>>,
}

#[pymethods]
impl MockVenueConfig {
    #[new]
    #[pyo3(signature = (venue, symbols = Vec::new(), *, initial_mid = None, spread = 0.0004, volatility = 0.0008, tick_interval_ms = Some(25), max_order_amount = None, max_position = None, max_orders_per_window = None, price_unit = None, qty_unit = None, qty_step = None, min_qty = None, price_tick = None))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        venue: &str,
        symbols: Vec<String>,
        initial_mid: Option<&Bound<'_, PyAny>>,
        spread: f64,
        volatility: f64,
        tick_interval_ms: Option<u64>,
        max_order_amount: Option<&Bound<'_, PyAny>>,
        max_position: Option<&Bound<'_, PyAny>>,
        max_orders_per_window: Option<u32>,
        price_unit: Option<&Bound<'_, PyAny>>,
        qty_unit: Option<&Bound<'_, PyAny>>,
        qty_step: Option<&Bound<'_, PyAny>>,
        min_qty: Option<&Bound<'_, PyAny>>,
        price_tick: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Self> {
        let norm_venue = normalize_venue(venue);
        let mut parsed_symbols = Vec::new();
        for raw in symbols {
            parsed_symbols.push(parse_venue_symbol(&norm_venue, &raw)?);
        }
        let limits = RiskLimits {
            max_order_amount: match max_order_amount {
                Some(v) => parse_decimal_py(v, "max_order_amount")?,
                None => Decimal::MAX,
            },
            max_position: match max_position {
                Some(v) => parse_decimal_py(v, "max_position")?,
                None => Decimal::MAX,
            },
            max_orders_per_window: max_orders_per_window.unwrap_or(u32::MAX),
        };
        Ok(Self {
            venue: norm_venue,
            symbols: parsed_symbols,
            initial_mid: match initial_mid {
                Some(v) => parse_decimal_py(v, "initial_mid")?,
                None => Decimal::from(50_000),
            },
            spread,
            volatility,
            tick_interval_ms: tick_interval_ms.filter(|&ms| ms > 0),
            limits,
            price_unit: match price_unit {
                Some(v) => parse_decimal_py(v, "price_unit")?,
                None => Decimal::ONE,
            },
            qty_unit: match qty_unit {
                Some(v) => parse_decimal_py(v, "qty_unit")?,
                None => Decimal::ONE,
            },
            qty_step: match qty_step {
                Some(v) => parse_decimal_py(v, "qty_step")?,
                None => Decimal::new(1, 3),
            },
            min_qty: match min_qty {
                Some(v) => parse_decimal_py(v, "min_qty")?,
                None => Decimal::new(1, 3),
            },
            price_tick: match price_tick {
                Some(v) => parse_decimal_py(v, "price_tick")?,
                None => Decimal::new(1, 2),
            },
            custom_snapshots: Vec::new(),
            predicted_rates: Vec::new(),
            recent_rates: HashMap::new(),
            custom_books: HashMap::new(),
            drop_ws_updates: false,
            account_balance: PerpAccountBalance {
                wallet_balance_usdt: Decimal::from(10_000),
                unrealized_pnl_usdt: Decimal::ZERO,
                total_equity_usdt: Decimal::from(10_000),
                available_usdt: Decimal::from(10_000),
            },
            one_way_mode: true,
            funding_incomes: HashMap::new(),
        })
    }

    /// 控制离线沙箱是否模拟“交易所私有 WS 成交通知丢包”（默认 `False`）。
    /// 设为 `True` 时下单仍在模拟撮合层执行并写入 REST `query_order` 表，但不推送 WS 更新，
    /// 专用于测试策略层 `ctx.reconcile_order(client_order_id)` 主动 REST 查单回补。
    fn set_drop_ws_updates(&mut self, drop: bool) {
        self.drop_ws_updates = drop;
    }

    /// 向离线沙箱注入该永续合约交易所的初始 USDT 账户资金快照。
    #[pyo3(signature = (wallet_balance_usdt, *, available_usdt = None, unrealized_pnl_usdt = None))]
    fn set_account_balance(
        &mut self,
        wallet_balance_usdt: &Bound<'_, PyAny>,
        available_usdt: Option<&Bound<'_, PyAny>>,
        unrealized_pnl_usdt: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<()> {
        let wallet = parse_decimal_py(wallet_balance_usdt, "wallet_balance_usdt")?;
        let upnl = match unrealized_pnl_usdt {
            Some(v) => parse_decimal_py(v, "unrealized_pnl_usdt")?,
            None => Decimal::ZERO,
        };
        let avail = match available_usdt {
            Some(v) => parse_decimal_py(v, "available_usdt")?,
            None => (wallet + upnl).max(Decimal::ZERO),
        };
        self.account_balance = PerpAccountBalance {
            wallet_balance_usdt: wallet,
            unrealized_pnl_usdt: upnl,
            total_equity_usdt: wallet + upnl,
            available_usdt: avail,
        };
        Ok(())
    }

    /// 控制离线沙箱是否处于合规单向持仓模式（默认 `True`；设为 `False` 时 `verify_one_way_mode` 报错）。
    fn set_one_way_mode(&mut self, one_way: bool) {
        self.one_way_mode = one_way;
    }

    /// 向离线沙箱注入某个合约的真实资金费账单流水 `[(income_usdt, time_ms, tran_id), ...]`。
    fn set_funding_income(&mut self, symbol: &str, records: Vec<(Bound<'_, PyAny>, u64, i64)>) -> PyResult<()> {
        let sym = parse_venue_symbol(&self.venue, symbol)?;
        let mut parsed = Vec::with_capacity(records.len());
        for (inc_obj, ts, tid) in records {
            parsed.push(FundingIncomeRecord {
                symbol: sym.clone(),
                income: parse_decimal_py(&inc_obj, "income")?,
                time_ms: ts,
                tran_id: tid,
            });
        }
        parsed.sort_by_key(|r| r.tran_id);
        self.funding_incomes.insert(sym, parsed);
        Ok(())
    }

    /// 向离线沙箱注入一个模拟永续合约快照（同时自动注册进该 venue 的交易对与精度缓存）。
    #[pyo3(signature = (symbol, *, mark_price, index_price, quote_volume_24h = None, is_trading = true, min_notional_usdt = None, price_unit = None, qty_unit = None, qty_step = None, min_qty = None, price_tick = None, maker_bps = None, taker_bps = None))]
    #[allow(clippy::too_many_arguments)]
    fn add_snapshot(
        &mut self,
        symbol: &str,
        mark_price: &Bound<'_, PyAny>,
        index_price: &Bound<'_, PyAny>,
        quote_volume_24h: Option<&Bound<'_, PyAny>>,
        is_trading: bool,
        min_notional_usdt: Option<&Bound<'_, PyAny>>,
        price_unit: Option<&Bound<'_, PyAny>>,
        qty_unit: Option<&Bound<'_, PyAny>>,
        qty_step: Option<&Bound<'_, PyAny>>,
        min_qty: Option<&Bound<'_, PyAny>>,
        price_tick: Option<&Bound<'_, PyAny>>,
        maker_bps: Option<&Bound<'_, PyAny>>,
        taker_bps: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<()> {
        let sym = parse_venue_symbol(&self.venue, symbol)?;
        if !self.symbols.contains(&sym) {
            self.symbols.push(sym.clone());
        }
        let mark = parse_decimal_py(mark_price, "mark_price")?;
        let idx = parse_decimal_py(index_price, "index_price")?;
        let qvol = match quote_volume_24h {
            Some(v) => parse_decimal_py(v, "quote_volume_24h")?,
            None => Decimal::from(5_000_000),
        };
        let min_notional = match min_notional_usdt {
            Some(v) => parse_decimal_py(v, "min_notional_usdt")?,
            None => Decimal::from(5),
        };
        let pu = match price_unit {
            Some(v) => parse_decimal_py(v, "price_unit")?,
            None => self.price_unit,
        };
        let qu = match qty_unit {
            Some(v) => parse_decimal_py(v, "qty_unit")?,
            None => self.qty_unit,
        };
        let step = match qty_step {
            Some(v) => parse_decimal_py(v, "qty_step")?,
            None => self.qty_step,
        };
        let mq = match min_qty {
            Some(v) => parse_decimal_py(v, "min_qty")?,
            None => self.min_qty,
        };
        let tick = match price_tick {
            Some(v) => parse_decimal_py(v, "price_tick")?,
            None => self.price_tick,
        };
        let mbps = match maker_bps {
            Some(v) => parse_decimal_py(v, "maker_bps")?,
            None => Decimal::TWO,
        };
        let tbps = match taker_bps {
            Some(v) => parse_decimal_py(v, "taker_bps")?,
            None => Decimal::from(5),
        };
        let qp = QtyPrecision { qty_step: step, min_qty: mq };
        let precision = MarketPrecision {
            symbol: sym.clone(),
            market: qp,
            limit: qp,
            price_tick: tick,
        };
        self.custom_snapshots.retain(|s| s.symbol != sym);
        self.custom_snapshots.push(PerpMarketSnapshot {
            symbol: sym,
            mark_price: mark,
            index_price: idx,
            quote_volume_24h: qvol,
            is_trading,
            min_notional_usdt: min_notional,
            precision,
            spec: PerpContractSpec { price_unit: pu, qty_unit: qu },
            fee: TradingFee { maker_bps: mbps, taker_bps: tbps },
        });
        Ok(())
    }

    /// 向离线沙箱注入某个合约的下一期预测资金费率及结算周期。
    #[pyo3(signature = (symbol, rate, next_funding_time_ms, funding_interval_hours = 8))]
    fn set_predicted_funding(
        &mut self,
        symbol: &str,
        rate: &Bound<'_, PyAny>,
        next_funding_time_ms: u64,
        funding_interval_hours: u32,
    ) -> PyResult<()> {
        let sym = parse_venue_symbol(&self.venue, symbol)?;
        let r = parse_decimal_py(rate, "rate")?;
        self.predicted_rates.retain(|p| p.symbol != sym);
        self.predicted_rates.push(PredictedFundingRate {
            symbol: sym,
            rate: r,
            next_funding_time_ms,
            funding_interval_hours,
        });
        Ok(())
    }

    /// 向离线沙箱注入某个合约的历史已结算资金费率列表 `[(rate, funding_time_ms), ...]`。
    fn set_recent_funding(
        &mut self,
        symbol: &str,
        records: Vec<(Bound<'_, PyAny>, u64)>,
    ) -> PyResult<()> {
        let sym = parse_venue_symbol(&self.venue, symbol)?;
        let mut parsed = Vec::with_capacity(records.len());
        for (rate_obj, ts) in records {
            parsed.push(FundingRateRecord {
                symbol: sym.clone(),
                rate: parse_decimal_py(&rate_obj, "rate")?,
                funding_time_ms: ts,
            });
        }
        parsed.sort_by_key(|r| r.funding_time_ms);
        self.recent_rates.insert(sym, parsed);
        Ok(())
    }

    /// 向离线沙箱注入某个合约的 REST 多档订单簿快照。
    #[pyo3(signature = (symbol, bids, asks, *, ts_ms = None))]
    fn set_order_book(
        &mut self,
        symbol: &str,
        bids: Vec<(Bound<'_, PyAny>, Bound<'_, PyAny>)>,
        asks: Vec<(Bound<'_, PyAny>, Bound<'_, PyAny>)>,
        ts_ms: Option<u64>,
    ) -> PyResult<()> {
        let sym = parse_venue_symbol(&self.venue, symbol)?;
        let parse_side = |levels: Vec<(Bound<'_, PyAny>, Bound<'_, PyAny>)>, label: &str| -> PyResult<Vec<(Decimal, Decimal)>> {
            levels
                .into_iter()
                .map(|(p, q)| Ok((parse_decimal_py(&p, label)?, parse_decimal_py(&q, label)?)))
                .collect()
        };
        let mut b = parse_side(bids, "bids")?;
        b.sort_by(|x, y| y.0.cmp(&x.0));
        let mut a = parse_side(asks, "asks")?;
        a.sort_by(|x, y| x.0.cmp(&y.0));
        self.custom_books.insert(
            sym,
            OrderBookLevels {
                bids: Arc::new(b),
                asks: Arc::new(a),
                ts_ms: ts_ms.unwrap_or_else(now_ms),
            },
        );
        Ok(())
    }
}

struct MockExchangeInfo {
    venue: Venue,
    symbols: Vec<Symbol>,
    default_spec: PerpContractSpec,
    precisions: Vec<MarketPrecision>,
    snapshots: Vec<PerpMarketSnapshot>,
    predicted_rates: Vec<PredictedFundingRate>,
    recent_rates: HashMap<Symbol, Vec<FundingRateRecord>>,
}

#[async_trait]
impl ExchangeInfoProvider for MockExchangeInfo {
    fn venue(&self) -> Venue {
        self.venue.clone()
    }

    async fn spot_trading_fee(&self, _symbol: &Symbol) -> anyhow::Result<TradingFee> {
        Ok(TradingFee { maker_bps: Decimal::TWO, taker_bps: Decimal::from(5) })
    }

    async fn perpetual_trading_fee(&self, symbol: &Symbol) -> anyhow::Result<TradingFee> {
        if let Some(s) = self.snapshots.iter().find(|s| &s.symbol == symbol) {
            return Ok(s.fee);
        }
        Ok(TradingFee { maker_bps: Decimal::TWO, taker_bps: Decimal::from(5) })
    }

    async fn usdt_spot_symbols(&self) -> anyhow::Result<Vec<Symbol>> {
        Ok(self.symbols.clone())
    }

    async fn usdt_perpetual_symbols(&self) -> anyhow::Result<Vec<Symbol>> {
        Ok(self.symbols.clone())
    }

    async fn spot_market_precisions(&self) -> anyhow::Result<Vec<MarketPrecision>> {
        Ok(self.precisions.clone())
    }

    async fn perpetual_market_precisions(&self) -> anyhow::Result<Vec<MarketPrecision>> {
        Ok(self.precisions.clone())
    }

    async fn perpetual_contract_spec(&self, symbol: &Symbol) -> anyhow::Result<PerpContractSpec> {
        if let Some(s) = self.snapshots.iter().find(|s| &s.symbol == symbol) {
            return Ok(s.spec);
        }
        Ok(self.default_spec)
    }
}

#[async_trait]
impl FundingRateProvider for MockExchangeInfo {
    fn venue(&self) -> Venue {
        self.venue.clone()
    }

    async fn funding_rate_history(
        &self,
        symbol: &Symbol,
        start_time_ms: u64,
        end_time_ms: Option<u64>,
    ) -> anyhow::Result<Vec<FundingRateRecord>> {
        let list = self.recent_rates.get(symbol).cloned().unwrap_or_default();
        Ok(list
            .into_iter()
            .filter(|r| r.funding_time_ms >= start_time_ms && end_time_ms.is_none_or(|e| r.funding_time_ms <= e))
            .collect())
    }

    async fn recent_funding_rates(&self, symbol: &Symbol, limit: usize) -> anyhow::Result<Vec<FundingRateRecord>> {
        let mut list = self.recent_rates.get(symbol).cloned().unwrap_or_default();
        if list.len() > limit {
            list = list.split_off(list.len() - limit);
        }
        Ok(list)
    }

    async fn predicted_funding_rates(&self) -> anyhow::Result<Vec<PredictedFundingRate>> {
        Ok(self.predicted_rates.clone())
    }
}

#[async_trait]
impl PerpMarketProvider for MockExchangeInfo {
    fn venue(&self) -> Venue {
        self.venue.clone()
    }

    async fn perpetual_market_snapshots(&self) -> anyhow::Result<Vec<PerpMarketSnapshot>> {
        Ok(self.snapshots.clone())
    }
}

struct MockMarketClient {
    venue: Venue,
    base_price: Decimal,
    marks_by_symbol: HashMap<Symbol, Decimal>,
    books: HashMap<Symbol, OrderBookLevels>,
}

#[async_trait]
impl MarketDataProvider for MockMarketClient {
    fn venue(&self) -> Venue {
        self.venue.clone()
    }

    async fn klines(&self, _symbol: &Symbol, interval: KlineInterval, limit: usize) -> anyhow::Result<Vec<Kline>> {
        let step = interval.millis();
        let end = (now_ms() / step).saturating_sub(1) * step;
        let start = end.saturating_sub((limit.saturating_sub(1) as u64) * step);
        self.klines_range(_symbol, interval, start, end).await
    }

    async fn klines_range(
        &self,
        _symbol: &Symbol,
        interval: KlineInterval,
        start_ms: u64,
        end_ms: u64,
    ) -> anyhow::Result<Vec<Kline>> {
        let step = interval.millis();
        let first = start_ms.div_ceil(step) * step;
        let mut out = Vec::new();
        let mut t = first;
        while t <= end_ms {
            out.push(Kline {
                open_time_ms: t,
                close: self.base_price,
                volume: Decimal::from(100),
            });
            t += step;
        }
        Ok(out)
    }

    async fn quote_volume_24h(&self, _symbol: &Symbol) -> anyhow::Result<Decimal> {
        Ok(Decimal::from(10_000_000))
    }

    async fn fetch_order_book(&self, symbol: &Symbol, limit: usize) -> anyhow::Result<OrderBookLevels> {
        if let Some(book) = self.books.get(symbol) {
            let mut b = (*book.bids).clone();
            b.truncate(limit);
            let mut a = (*book.asks).clone();
            a.truncate(limit);
            return Ok(OrderBookLevels {
                bids: Arc::new(b),
                asks: Arc::new(a),
                ts_ms: book.ts_ms,
            });
        }
        let mid = self.marks_by_symbol.get(symbol).copied().unwrap_or(self.base_price);
        let step = (mid * Decimal::new(2, 4)).max(Decimal::new(1, 8));
        let mut bids = Vec::new();
        let mut asks = Vec::new();
        for i in 0..limit.min(20) {
            let offset = step * Decimal::from((i + 1) as u64);
            bids.push(((mid - offset).max(step), Decimal::from(1000)));
            asks.push((mid + offset, Decimal::from(1000)));
        }
        Ok(OrderBookLevels {
            bids: Arc::new(bids),
            asks: Arc::new(asks),
            ts_ms: now_ms(),
        })
    }
}

struct RestingMockOrder {
    client_order_id: Option<String>,
    symbol: Symbol,
}

struct MockAccountState {
    balance: PerpAccountBalance,
    one_way_mode: bool,
    symbol_modes: HashMap<Symbol, (MarginMode, u32)>,
    isolated_margins: HashMap<Symbol, Decimal>,
    exchange_positions: HashMap<Symbol, (Decimal, Decimal)>,
}

struct MockOrderProvider {
    venue: Venue,
    bus: Arc<TopicBus>,
    fallback_mid: Decimal,
    marks_by_symbol: HashMap<Symbol, Decimal>,
    fees_by_symbol: HashMap<Symbol, TradingFee>,
    default_fee: TradingFee,
    funding_incomes: HashMap<Symbol, Vec<FundingIncomeRecord>>,
    drop_ws_updates: bool,
    position_manager: Arc<PositionManager>,
    update_tx: mpsc::UnboundedSender<ExchangeOrderUpdate>,
    seq: std::sync::atomic::AtomicU64,
    resting: Mutex<HashMap<String, RestingMockOrder>>,
    exchange_orders: Mutex<HashMap<String, OrderResult>>,
    account_state: Mutex<MockAccountState>,
}

impl MockOrderProvider {
    fn next_exchange_id(&self) -> String {
        let id = self.seq.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
        format!("MOCK-{}-{id:06}", self.venue)
    }

    fn ref_price(&self, symbol: &Symbol, side: OrderSide) -> Decimal {
        match self.bus.latest_quote(&Topic::quote(self.venue.clone(), symbol.clone())) {
            Some(q) => match side {
                OrderSide::Buy => q.ask,
                OrderSide::Sell => q.bid,
            },
            None => self.marks_by_symbol.get(symbol).copied().unwrap_or(self.fallback_mid),
        }
    }

    fn mark_price(&self, symbol: &Symbol) -> Decimal {
        match self.bus.latest_quote(&Topic::quote(self.venue.clone(), symbol.clone())) {
            Some(q) => (q.bid + q.ask) / Decimal::TWO,
            None => self.marks_by_symbol.get(symbol).copied().unwrap_or(self.fallback_mid),
        }
    }

    fn apply_fill_to_account(&self, symbol: &Symbol, side: OrderSide, filled_qty: Decimal, price: Decimal, fee: Option<Decimal>) {
        if filled_qty <= Decimal::ZERO || price <= Decimal::ZERO {
            return;
        }
        let mut state = self.account_state.lock().unwrap();
        let (mode, leverage) = state
            .symbol_modes
            .get(symbol)
            .copied()
            .unwrap_or((MarginMode::Cross, 1));
        let (old_qty, old_entry) = state
            .exchange_positions
            .get(symbol)
            .copied()
            .unwrap_or((Decimal::ZERO, Decimal::ZERO));
        let signed_delta = match side {
            OrderSide::Buy => filled_qty,
            OrderSide::Sell => -filled_qty,
        };
        let new_qty = old_qty + signed_delta;

        if !old_qty.is_zero() && old_qty.signum() != signed_delta.signum() {
            let closed_qty = signed_delta.abs().min(old_qty.abs());
            let realized = closed_qty * (price - old_entry) * old_qty.signum();
            state.balance.wallet_balance_usdt += realized;
            state.balance.available_usdt += realized;

            if mode == MarginMode::Isolated {
                if new_qty.is_zero() || old_qty.signum() != new_qty.signum() {
                    let released = state.isolated_margins.remove(symbol).unwrap_or(Decimal::ZERO);
                    state.balance.available_usdt += released;
                } else {
                    let cur_m = state.isolated_margins.get(symbol).copied().unwrap_or(Decimal::ZERO);
                    let release = (cur_m * closed_qty / old_qty.abs()).round_dp(8);
                    if let Some(m) = state.isolated_margins.get_mut(symbol) {
                        *m = (*m - release).max(Decimal::ZERO);
                    }
                    state.balance.available_usdt += release;
                }
            }
        }

        let added_qty = if old_qty.is_zero() || old_qty.signum() == signed_delta.signum() {
            filled_qty
        } else {
            (signed_delta.abs() - old_qty.abs()).max(Decimal::ZERO)
        };
        if added_qty > Decimal::ZERO && mode == MarginMode::Isolated {
            let init_margin = (added_qty * price / Decimal::from(leverage.max(1))).round_dp(8);
            *state.isolated_margins.entry(symbol.clone()).or_insert(Decimal::ZERO) += init_margin;
            state.balance.available_usdt -= init_margin;
        }

        if let Some(f) = fee {
            state.balance.wallet_balance_usdt -= f;
            state.balance.available_usdt -= f;
        }

        if new_qty.is_zero() {
            state.exchange_positions.remove(symbol);
        } else if old_qty.is_zero() || old_qty.signum() != new_qty.signum() {
            state.exchange_positions.insert(symbol.clone(), (new_qty, price));
        } else if new_qty.abs() > old_qty.abs() {
            let avg = (old_entry * old_qty.abs() + price * filled_qty) / new_qty.abs();
            state.exchange_positions.insert(symbol.clone(), (new_qty, avg));
        } else {
            state.exchange_positions.insert(symbol.clone(), (new_qty, old_entry));
        }
        state.balance.total_equity_usdt = state.balance.wallet_balance_usdt + state.balance.unrealized_pnl_usdt;
    }

    fn compute_fee(&self, symbol: &Symbol, filled_qty: Decimal, price: Decimal, is_maker: bool) -> (Option<Decimal>, Option<String>) {
        if filled_qty <= Decimal::ZERO || price <= Decimal::ZERO {
            return (None, None);
        }
        let schedule = self.fees_by_symbol.get(symbol).copied().unwrap_or(self.default_fee);
        let bps = if is_maker { schedule.maker_bps } else { schedule.taker_bps };
        let fee = (filled_qty * price * bps / Decimal::from(10_000)).round_dp(8);
        (Some(fee), Some("USDT".to_string()))
    }

    /// 模拟真实交易所单向持仓（One-Way Mode）下的 `reduce_only` 严格校验：
    /// 买入只减仓必须当前持有空头且数量不超过空头绝对值；卖出只减仓必须当前持有多头且数量不超过多头持仓。
    fn validate_reduce_only(&self, symbol: &Symbol, side: OrderSide, qty: Decimal) -> anyhow::Result<()> {
        let pos = self.position_manager.available_position(&self.venue, symbol);
        match side {
            OrderSide::Buy => {
                if pos >= Decimal::ZERO {
                    anyhow::bail!(
                        "mock exchange reduce_only buy rejected on {}/{symbol}: current position is {pos} (no short position to reduce)",
                        self.venue
                    );
                }
                if qty > pos.abs() {
                    anyhow::bail!(
                        "mock exchange reduce_only buy rejected on {}/{symbol}: qty {qty} exceeds short position {}",
                        self.venue,
                        pos.abs()
                    );
                }
            }
            OrderSide::Sell => {
                if pos <= Decimal::ZERO {
                    anyhow::bail!(
                        "mock exchange reduce_only sell rejected on {}/{symbol}: current position is {pos} (no long position to reduce)",
                        self.venue
                    );
                }
                if qty > pos {
                    anyhow::bail!(
                        "mock exchange reduce_only sell rejected on {}/{symbol}: qty {qty} exceeds long position {pos}",
                        self.venue
                    );
                }
            }
        }
        Ok(())
    }

    fn record_and_maybe_push(
        &self,
        symbol: &Symbol,
        client_order_id: Option<String>,
        exchange_order_id: &str,
        status: OrderStatus,
        filled_qty: Decimal,
        avg_price: Option<Decimal>,
        fee: Option<Decimal>,
        fee_asset: Option<String>,
    ) {
        self.exchange_orders.lock().unwrap().insert(
            exchange_order_id.to_string(),
            OrderResult {
                order_id: exchange_order_id.to_string(),
                status,
                filled_qty,
                avg_price,
                fee,
                fee_asset: fee_asset.clone(),
            },
        );
        if !self.drop_ws_updates {
            let _ = self.update_tx.send(ExchangeOrderUpdate {
                venue: self.venue.clone(),
                symbol: Some(symbol.clone()),
                client_order_id,
                exchange_order_id: Some(exchange_order_id.to_string()),
                status,
                filled_qty,
                avg_price,
                fee,
                fee_asset,
                ts_ms: now_ms(),
            });
        }
    }
}

#[async_trait]
impl OrderProvider for MockOrderProvider {
    fn venue(&self) -> Venue {
        self.venue.clone()
    }

    async fn place_market_order_raw(&self, req: &MarketOrderRequest) -> anyhow::Result<OrderResult> {
        let px = self.ref_price(&req.symbol, req.side);
        let filled_qty = match req.amount {
            OrderAmount::Base(qty) => qty,
            OrderAmount::Quote(q) => (q / px).round_dp(6),
        };
        if req.reduce_only {
            self.validate_reduce_only(&req.symbol, req.side, filled_qty)?;
        }
        let exchange_order_id = self.next_exchange_id();
        let (fee, fee_asset) = self.compute_fee(&req.symbol, filled_qty, px, false);
        self.apply_fill_to_account(&req.symbol, req.side, filled_qty, px, fee);
        self.record_and_maybe_push(
            &req.symbol,
            req.client_order_id.clone(),
            &exchange_order_id,
            OrderStatus::Filled,
            filled_qty,
            Some(px),
            fee,
            fee_asset,
        );
        Ok(OrderResult {
            order_id: exchange_order_id,
            status: OrderStatus::New,
            filled_qty: Decimal::ZERO,
            avg_price: None,
            fee: None,
            fee_asset: None,
        })
    }

    async fn place_limit_ioc_order_raw(&self, req: &LimitIocOrderRequest) -> anyhow::Result<OrderResult> {
        if req.reduce_only {
            self.validate_reduce_only(&req.symbol, req.side, req.quantity)?;
        }
        let exchange_order_id = self.next_exchange_id();
        let mkt = self.ref_price(&req.symbol, req.side);
        let marketable = match req.side {
            OrderSide::Buy => req.price >= mkt,
            OrderSide::Sell => req.price <= mkt,
        };
        let (status, filled_qty, avg_price, fee, fee_asset) = if marketable {
            let (f, fa) = self.compute_fee(&req.symbol, req.quantity, mkt, false);
            self.apply_fill_to_account(&req.symbol, req.side, req.quantity, mkt, f);
            (OrderStatus::Filled, req.quantity, Some(mkt), f, fa)
        } else {
            (OrderStatus::Expired, Decimal::ZERO, None, None, None)
        };
        self.record_and_maybe_push(
            &req.symbol,
            req.client_order_id.clone(),
            &exchange_order_id,
            status,
            filled_qty,
            avg_price,
            fee,
            fee_asset,
        );
        Ok(OrderResult {
            order_id: exchange_order_id,
            status: OrderStatus::New,
            filled_qty: Decimal::ZERO,
            avg_price: None,
            fee: None,
            fee_asset: None,
        })
    }

    async fn place_limit_order_raw(&self, req: &LimitOrderRequest) -> anyhow::Result<OrderResult> {
        if req.reduce_only {
            self.validate_reduce_only(&req.symbol, req.side, req.quantity)?;
        }
        let exchange_order_id = self.next_exchange_id();
        let mkt = self.ref_price(&req.symbol, req.side);
        let marketable = match req.side {
            OrderSide::Buy => req.price >= mkt,
            OrderSide::Sell => req.price <= mkt,
        };
        if marketable && req.post_only {
            self.record_and_maybe_push(
                &req.symbol,
                req.client_order_id.clone(),
                &exchange_order_id,
                OrderStatus::Expired,
                Decimal::ZERO,
                None,
                None,
                None,
            );
        } else if marketable {
            let (fee, fee_asset) = self.compute_fee(&req.symbol, req.quantity, req.price, false);
            self.apply_fill_to_account(&req.symbol, req.side, req.quantity, req.price, fee);
            self.record_and_maybe_push(
                &req.symbol,
                req.client_order_id.clone(),
                &exchange_order_id,
                OrderStatus::Filled,
                req.quantity,
                Some(req.price),
                fee,
                fee_asset,
            );
        } else {
            self.exchange_orders.lock().unwrap().insert(
                exchange_order_id.clone(),
                OrderResult {
                    order_id: exchange_order_id.clone(),
                    status: OrderStatus::New,
                    filled_qty: Decimal::ZERO,
                    avg_price: None,
                    fee: None,
                    fee_asset: None,
                },
            );
            self.resting.lock().unwrap().insert(
                exchange_order_id.clone(),
                RestingMockOrder {
                    client_order_id: req.client_order_id.clone(),
                    symbol: req.symbol.clone(),
                },
            );
        }
        Ok(OrderResult {
            order_id: exchange_order_id,
            status: OrderStatus::New,
            filled_qty: Decimal::ZERO,
            avg_price: None,
            fee: None,
            fee_asset: None,
        })
    }

    async fn cancel_order(&self, _symbol: &Symbol, exchange_order_id: &str) -> anyhow::Result<()> {
        if let Some(resting) = self.resting.lock().unwrap().remove(exchange_order_id) {
            self.record_and_maybe_push(
                &resting.symbol,
                resting.client_order_id,
                exchange_order_id,
                OrderStatus::Expired,
                Decimal::ZERO,
                None,
                None,
                None,
            );
        }
        Ok(())
    }

    async fn query_order(&self, _symbol: &Symbol, exchange_order_id: &str) -> anyhow::Result<OrderResult> {
        self.exchange_orders
            .lock()
            .unwrap()
            .get(exchange_order_id)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("mock exchange order {exchange_order_id} not found"))
    }

    async fn perp_position(&self, symbol: &Symbol) -> anyhow::Result<Decimal> {
        Ok(self.position_manager.available_position(&self.venue, symbol))
    }
}

#[async_trait]
impl PerpAccountProvider for MockOrderProvider {
    fn venue(&self) -> Venue {
        self.venue.clone()
    }

    async fn perp_account_balance(&self) -> anyhow::Result<PerpAccountBalance> {
        let state = self.account_state.lock().unwrap();
        let upnl = if state.exchange_positions.is_empty() {
            state.balance.unrealized_pnl_usdt
        } else {
            state
                .exchange_positions
                .iter()
                .map(|(sym, &(qty, entry))| (self.mark_price(sym) - entry) * qty)
                .sum()
        };
        Ok(PerpAccountBalance {
            wallet_balance_usdt: state.balance.wallet_balance_usdt,
            unrealized_pnl_usdt: upnl,
            total_equity_usdt: state.balance.wallet_balance_usdt + upnl,
            available_usdt: state.balance.available_usdt,
        })
    }

    async fn perp_positions(&self) -> anyhow::Result<Vec<PerpPositionDetail>> {
        let state = self.account_state.lock().unwrap();
        let mmr = Decimal::new(5, 3); // 0.5% 模拟维持保证金率
        let mut out = Vec::new();
        for (symbol, &(net_qty, entry_price)) in &state.exchange_positions {
            if net_qty.is_zero() {
                continue;
            }
            let mark_price = self.mark_price(symbol);
            let unrealized_pnl_usdt = (mark_price - entry_price) * net_qty;
            let (margin_mode, lev_u32) = state
                .symbol_modes
                .get(symbol)
                .copied()
                .unwrap_or((MarginMode::Cross, 1));
            let notional = net_qty.abs() * mark_price;
            let maint_margin = notional * mmr;

            let (isolated_margin_usdt, liquidation_price, margin_ratio) = match margin_mode {
                MarginMode::Isolated => {
                    let iso_m = state.isolated_margins.get(symbol).copied().unwrap_or(Decimal::ZERO);
                    let margin_balance = iso_m + unrealized_pnl_usdt;
                    let ratio = if margin_balance <= Decimal::ZERO {
                        Some(Decimal::ONE)
                    } else {
                        Some((maint_margin / margin_balance).round_dp(6))
                    };
                    let liq = if net_qty > Decimal::ZERO {
                        entry_price - (iso_m - maint_margin) / net_qty
                    } else {
                        entry_price + (iso_m - maint_margin) / net_qty.abs()
                    };
                    let liq_opt = (liq > Decimal::ZERO).then(|| liq.round_dp(6));
                    (Some(iso_m), liq_opt, ratio)
                }
                MarginMode::Cross => {
                    let equity = state.balance.wallet_balance_usdt + unrealized_pnl_usdt;
                    let ratio = if equity <= Decimal::ZERO {
                        Some(Decimal::ONE)
                    } else {
                        Some((maint_margin / equity).round_dp(6))
                    };
                    (None, None, ratio)
                }
            };

            out.push(PerpPositionDetail {
                symbol: symbol.clone(),
                net_qty,
                entry_price,
                mark_price,
                unrealized_pnl_usdt,
                margin_mode,
                leverage: Some(Decimal::from(lev_u32)),
                isolated_margin_usdt,
                liquidation_price,
                margin_ratio,
            });
        }
        out.sort_by(|a, b| a.symbol.to_string().cmp(&b.symbol.to_string()));
        Ok(out)
    }

    async fn verify_one_way_mode(&self) -> anyhow::Result<()> {
        let state = self.account_state.lock().unwrap();
        if !state.one_way_mode {
            anyhow::bail!(
                "{} mock account is in hedge/dual-side mode (expected one-way mode)",
                self.venue
            );
        }
        Ok(())
    }

    async fn prepare_isolated_symbol(&self, symbol: &Symbol, leverage: u32) -> anyhow::Result<()> {
        if leverage == 0 {
            anyhow::bail!("leverage must be >= 1");
        }
        let mut state = self.account_state.lock().unwrap();
        let has_open_pos = state
            .exchange_positions
            .get(symbol)
            .is_some_and(|(qty, _)| !qty.is_zero());
        let cur_mode = state
            .symbol_modes
            .get(symbol)
            .map(|(m, _)| *m)
            .unwrap_or(MarginMode::Cross);
        if has_open_pos && cur_mode == MarginMode::Cross {
            anyhow::bail!(
                "cannot switch {}/{symbol} from cross to isolated while holding an open position",
                self.venue
            );
        }
        state.symbol_modes.insert(symbol.clone(), (MarginMode::Isolated, leverage));
        Ok(())
    }

    async fn adjust_isolated_margin(&self, symbol: &Symbol, amount_usdt: Decimal) -> anyhow::Result<()> {
        if amount_usdt.is_zero() {
            return Ok(());
        }
        let mut state = self.account_state.lock().unwrap();
        let (mode, _) = state
            .symbol_modes
            .get(symbol)
            .copied()
            .unwrap_or((MarginMode::Cross, 1));
        if mode != MarginMode::Isolated {
            anyhow::bail!("{}/{symbol} is not in isolated margin mode", self.venue);
        }
        if !state
            .exchange_positions
            .get(symbol)
            .is_some_and(|(qty, _)| !qty.is_zero())
        {
            anyhow::bail!("no active isolated position on {}/{symbol}", self.venue);
        }
        if amount_usdt > Decimal::ZERO {
            if state.balance.available_usdt < amount_usdt {
                anyhow::bail!(
                    "insufficient available_usdt on {}: have {}, need {}",
                    self.venue,
                    state.balance.available_usdt,
                    amount_usdt
                );
            }
            *state.isolated_margins.entry(symbol.clone()).or_insert(Decimal::ZERO) += amount_usdt;
            state.balance.available_usdt -= amount_usdt;
        } else {
            let reduce = amount_usdt.abs();
            let cur = state.isolated_margins.get(symbol).copied().unwrap_or(Decimal::ZERO);
            if reduce >= cur {
                anyhow::bail!(
                    "cannot reduce isolated margin by {} on {}/{symbol} (current isolated margin is {})",
                    reduce,
                    self.venue,
                    cur
                );
            }
            if let Some(m) = state.isolated_margins.get_mut(symbol) {
                *m -= reduce;
            }
            state.balance.available_usdt += reduce;
        }
        Ok(())
    }
}

#[async_trait]
impl FundingFeeProvider for MockOrderProvider {
    fn venue(&self) -> Venue {
        self.venue.clone()
    }

    async fn funding_income(
        &self,
        symbol: &Symbol,
        start_time_ms: Option<u64>,
    ) -> anyhow::Result<Vec<FundingIncomeRecord>> {
        let list = self.funding_incomes.get(symbol).cloned().unwrap_or_default();
        Ok(list
            .into_iter()
            .filter(|r| start_time_ms.is_none_or(|s| r.time_ms >= s))
            .collect())
    }
}

struct MockOrderStream {
    venue: Venue,
    rx: mpsc::UnboundedReceiver<ExchangeOrderUpdate>,
}

impl OrderStreamSource for MockOrderStream {
    fn venue(&self) -> Venue {
        self.venue.clone()
    }

    fn spawn(mut self: Box<Self>, order_manager: Arc<OrderManager>) -> StreamHandle {
        let (ready_tx, ready_rx) = oneshot::channel();
        let _ = ready_tx.send(());
        let join = tokio::spawn(async move {
            while let Some(update) = self.rx.recv().await {
                // 多线程 Tokio runtime 下 yield_now 只让出当前 worker，不足以保证另一线程上的
                // ExecutionService 先完成 exchange_order_id 回写与 Accepted 事件发布；
                // 延迟 5ms 模拟真实交易所“REST 受理返回 -> 私有 WS 成交通知”的因果顺序。
                tokio::time::sleep(Duration::from_millis(5)).await;
                order_manager.handle_exchange_update(update).await;
            }
        });
        StreamHandle { join, ready: ready_rx }
    }
}

fn spawn_mock_market_feed(
    cfg: MockVenueConfig,
    marks_by_symbol: HashMap<Symbol, Decimal>,
    bus: Arc<TopicBus>,
    interval_ms: u64,
) -> JoinHandle<()> {
    let mut sub_updates =
        bus.subscribe::<VenueSubscription>(Topic::venue_subscription(cfg.venue.clone()));
    let mut active_symbols: BTreeSet<Symbol> = cfg.symbols.iter().cloned().collect();

    tokio::spawn(async move {
        let mut mids: HashMap<Symbol, Decimal> = active_symbols
            .iter()
            .map(|s| {
                let init_mid = marks_by_symbol.get(s).copied().unwrap_or(cfg.initial_mid);
                (s.clone(), init_mid)
            })
            .collect();
        let mut interval = tokio::time::interval(Duration::from_millis(interval_ms));

        loop {
            tokio::select! {
                update = sub_updates.next() => {
                    match update {
                        Some((_, mut latest)) => {
                            while let Some(Some((_, newer))) = sub_updates.next().now_or_never() {
                                latest = newer;
                            }
                            active_symbols = (*latest.symbols).clone();
                            mids.retain(|sym, _| active_symbols.contains(sym));
                            for sym in &active_symbols {
                                mids.entry(sym.clone()).or_insert_with(|| {
                                    marks_by_symbol.get(sym).copied().unwrap_or(cfg.initial_mid)
                                });
                            }
                        }
                        None => return,
                    }
                }
                _ = interval.tick() => {
                    if active_symbols.is_empty() {
                        continue;
                    }
                    let ts_ms = now_ms();
                    for symbol in &active_symbols {
                        let mid = mids
                            .entry(symbol.clone())
                            .or_insert_with(|| marks_by_symbol.get(symbol).copied().unwrap_or(cfg.initial_mid));
                        let drift: f64 = if cfg.volatility > 0.0 {
                            use rand::Rng;
                            rand::thread_rng().gen_range(-cfg.volatility..=cfg.volatility)
                        } else {
                            0.0
                        };
                        let drift_factor = Decimal::from_f64(1.0 + drift).unwrap_or(Decimal::ONE);
                        *mid = (*mid * drift_factor).max(cfg.price_tick);
                        let half_spread = Decimal::from_f64(cfg.spread / 2.0).unwrap_or_default();
                        let spread_amt = *mid * half_spread;
                        let bid = (*mid - spread_amt).round_dp(6);
                        let ask = (*mid + spread_amt).round_dp(6);

                        let quote = Quote {
                            bid,
                            bid_size: Decimal::from(10),
                            ask,
                            ask_size: Decimal::from(10),
                            ts_ms,
                        };
                        let book = OrderBookLevels {
                            bids: Arc::new(vec![
                                (bid, Decimal::from(10)),
                                ((bid - cfg.price_tick).max(cfg.price_tick), Decimal::from(25)),
                                ((bid - cfg.price_tick * Decimal::TWO).max(cfg.price_tick), Decimal::from(50)),
                            ]),
                            asks: Arc::new(vec![
                                (ask, Decimal::from(10)),
                                (ask + cfg.price_tick, Decimal::from(25)),
                                (ask + cfg.price_tick * Decimal::TWO, Decimal::from(50)),
                            ]),
                            ts_ms,
                        };
                        bus.publish(Topic::quote(cfg.venue.clone(), symbol.clone()), quote);
                        bus.publish(Topic::order_book(cfg.venue.clone(), symbol.clone()), book);
                    }
                }
            }
        }
    })
}

struct MockCaptureReportChannel {
    notifications: Arc<Mutex<Vec<(String, String)>>>,
}

#[async_trait]
impl crate::report::ReportChannel for MockCaptureReportChannel {
    async fn send(&self, _report: &crate::report::Report) -> anyhow::Result<()> {
        Ok(())
    }

    async fn send_notification(
        &self,
        _source_id: &str,
        _at_ms: u64,
        section: &crate::report::ReportSectionOutput,
    ) -> anyhow::Result<()> {
        self.notifications
            .lock()
            .unwrap()
            .push((section.title.clone(), section.body.clone()));
        Ok(())
    }
}

/// 纯内存离线沙箱运行器（无需联网、无需 API Key、无需 Redis）。
#[pyclass(name = "MockRunner")]
pub struct MockRunner {
    venues: Vec<MockVenueConfig>,
    timer_interval_ms: Option<u64>,
    max_runtime_ms: Option<u64>,
    notifications: Arc<Mutex<Vec<(String, String)>>>,
}

#[pymethods]
impl MockRunner {
    #[new]
    #[pyo3(signature = (venues, *, timer_interval_ms = Some(50), max_runtime_ms = Some(5000)))]
    fn new(
        venues: Vec<MockVenueConfig>,
        timer_interval_ms: Option<u64>,
        max_runtime_ms: Option<u64>,
    ) -> PyResult<Self> {
        if venues.is_empty() {
            return Err(PyValueError::new_err("venues must contain at least one MockVenueConfig"));
        }
        Ok(Self {
            venues,
            timer_interval_ms: timer_interval_ms.filter(|&ms| ms > 0),
            max_runtime_ms: max_runtime_ms.filter(|&ms| ms > 0),
            notifications: Arc::new(Mutex::new(Vec::new())),
        })
    }

    /// 返回最近一次 `run(strategy)` 期间经由 Rust `Topic::report()` -> `ReportTracker` -> `ReportChannel`
    /// 投递的全部即时通知列表 `[(title, body), ...]`（含 `on_stop` 排空通知）。
    fn published_notifications(&self) -> Vec<(String, String)> {
        self.notifications.lock().unwrap().clone()
    }

    fn run(&self, py: Python<'_>, strategy: Bound<'_, PyAny>) -> PyResult<()> {
        ensure_runtime_init();
        self.notifications.lock().unwrap().clear();
        let captured_notifications = self.notifications.clone();
        let (strategy_name, callbacks) = extract_strategy_info(&strategy)?;
        let py_strategy = strategy.unbind();
        let venues = self.venues.clone();
        let timer_interval_ms = self.timer_interval_ms;
        let max_runtime_ms = self.max_runtime_ms;

        py.allow_threads(|| {
            let rt = build_tokio_runtime()?;
            let query_rt = QueryRuntime::new()?;

            let res = rt.block_on(async move {
                let bus = Arc::new(TopicBus::new());
                let order_store = Arc::new(InMemoryOrderStore::new());
                let position_manager = Arc::new(PositionManager::new(Arc::new(InMemoryPositionStore::new())));

                let mut risk_limits = HashMap::new();
                let mut adapters = HashMap::new();
                let mut order_providers: HashMap<Venue, Arc<dyn OrderProvider>> = HashMap::new();
                let mut venue_services_map = HashMap::new();
                let mut stream_sources: Vec<Box<dyn OrderStreamSource>> = Vec::new();
                let mut feed_configs = Vec::new();
                let mut initial_by_venue: HashMap<Venue, Vec<Symbol>> = HashMap::new();
                let mut pinned_set: HashSet<(Venue, Symbol)> = HashSet::new();

                for cfg in &venues {
                    initial_by_venue.insert(cfg.venue.clone(), cfg.symbols.clone());
                    for sym in &cfg.symbols {
                        risk_limits.insert((cfg.venue.clone(), sym.clone()), cfg.limits.clone());
                        pinned_set.insert((cfg.venue.clone(), sym.clone()));
                    }
                    for snap in &cfg.custom_snapshots {
                        risk_limits
                            .entry((cfg.venue.clone(), snap.symbol.clone()))
                            .or_insert_with(|| cfg.limits.clone());
                    }
                    let qty_prec = QtyPrecision { qty_step: cfg.qty_step, min_qty: cfg.min_qty };
                    let default_spec = PerpContractSpec {
                        price_unit: cfg.price_unit,
                        qty_unit: cfg.qty_unit,
                    };
                    let mut precisions_by_sym: HashMap<Symbol, MarketPrecision> = cfg
                        .symbols
                        .iter()
                        .map(|s| {
                            (
                                s.clone(),
                                MarketPrecision {
                                    symbol: s.clone(),
                                    market: qty_prec,
                                    limit: qty_prec,
                                    price_tick: cfg.price_tick,
                                },
                            )
                        })
                        .collect();
                    for snap in &cfg.custom_snapshots {
                        precisions_by_sym.insert(snap.symbol.clone(), snap.precision.clone());
                    }
                    let precisions: Vec<MarketPrecision> = precisions_by_sym.values().cloned().collect();
                    let snapshots = if cfg.custom_snapshots.is_empty() {
                        cfg.symbols
                            .iter()
                            .filter_map(|s| {
                                let p = precisions_by_sym.get(s)?.clone();
                                Some(PerpMarketSnapshot {
                                    symbol: s.clone(),
                                    mark_price: cfg.initial_mid,
                                    index_price: cfg.initial_mid,
                                    quote_volume_24h: Decimal::from(10_000_000),
                                    is_trading: true,
                                    min_notional_usdt: Decimal::from(5),
                                    precision: p,
                                    spec: default_spec,
                                    fee: TradingFee {
                                        maker_bps: Decimal::TWO,
                                        taker_bps: Decimal::from(5),
                                    },
                                })
                            })
                            .collect()
                    } else {
                        cfg.custom_snapshots.clone()
                    };
                    let fees_by_symbol: HashMap<Symbol, TradingFee> = snapshots
                        .iter()
                        .map(|s| (s.symbol.clone(), s.fee))
                        .collect();
                    let marks_by_symbol: HashMap<Symbol, Decimal> = snapshots
                        .iter()
                        .map(|s| (s.symbol.clone(), s.mark_price))
                        .collect();
                    let cache = Arc::new(PrecisionCache::from_precisions(precisions.clone()));
                    let (info, funding_rates, perp_market) = info_providers(MockExchangeInfo {
                        venue: cfg.venue.clone(),
                        symbols: cfg.symbols.clone(),
                        default_spec,
                        precisions,
                        snapshots,
                        predicted_rates: cfg.predicted_rates.clone(),
                        recent_rates: cfg.recent_rates.clone(),
                    });
                    let market_data: Arc<dyn MarketDataProvider> = Arc::new(MockMarketClient {
                        venue: cfg.venue.clone(),
                        base_price: cfg.initial_mid,
                        marks_by_symbol: marks_by_symbol.clone(),
                        books: cfg.custom_books.clone(),
                    });

                    let (tx, rx) = mpsc::unbounded_channel();
                    let mock_provider = Arc::new(MockOrderProvider {
                        venue: cfg.venue.clone(),
                        bus: bus.clone(),
                        fallback_mid: cfg.initial_mid,
                        marks_by_symbol: marks_by_symbol.clone(),
                        fees_by_symbol,
                        default_fee: TradingFee {
                            maker_bps: Decimal::TWO,
                            taker_bps: Decimal::from(5),
                        },
                        funding_incomes: cfg.funding_incomes.clone(),
                        drop_ws_updates: cfg.drop_ws_updates,
                        position_manager: position_manager.clone(),
                        update_tx: tx,
                        seq: std::sync::atomic::AtomicU64::new(0),
                        resting: Mutex::new(HashMap::new()),
                        exchange_orders: Mutex::new(HashMap::new()),
                        account_state: Mutex::new(MockAccountState {
                            balance: cfg.account_balance.clone(),
                            one_way_mode: cfg.one_way_mode,
                            symbol_modes: HashMap::new(),
                            isolated_margins: HashMap::new(),
                            exchange_positions: HashMap::new(),
                        }),
                    });
                    let orders: Arc<dyn OrderProvider> = mock_provider.clone();
                    let perp_account: Arc<dyn PerpAccountProvider> = mock_provider.clone();
                    let funding_fees: Arc<dyn FundingFeeProvider> = mock_provider;
                    order_providers.insert(cfg.venue.clone(), orders.clone());
                    adapters.insert(
                        cfg.venue.clone(),
                        Arc::new(ExchangeAdapter::new(cfg.venue.clone(), orders.clone())),
                    );
                    stream_sources.push(Box::new(MockOrderStream { venue: cfg.venue.clone(), rx }));

                    venue_services_map.insert(
                        cfg.venue.clone(),
                        VenueServices::new(
                            Some(info),
                            Some(funding_rates),
                            Some(perp_market),
                            Some(market_data),
                            Some(orders),
                        )
                        .with_account_and_funding(Some(perp_account), Some(funding_fees))
                        .with_preloaded_precision(cache),
                    );
                    if let Some(ms) = cfg.tick_interval_ms {
                        feed_configs.push((cfg.clone(), marks_by_symbol, ms));
                    }
                }

                let risk_service = Arc::new(RiskService::new(
                    bus.clone(),
                    Arc::new(InMemoryOrderIdAllocator::new()),
                    order_store.clone(),
                    risk_limits,
                    position_manager.clone(),
                ));
                let fee_converter = Some(Arc::new(FeeUsdtConverter::new(order_providers.clone())));
                let execution_service = Arc::new(ExecutionService::new(bus.clone(), adapters, order_store.clone()));
                let order_manager = Arc::new(
                    OrderManager::new(
                        bus.clone(),
                        position_manager.clone(),
                        order_store,
                        fee_converter,
                    )
                    .with_order_providers(order_providers),
                );

                let risk_handle = risk_service.start();
                let exec_handle = execution_service.clone().start();
                let cancel_handle = execution_service.start_cancel_listener();

                let mut bg_handles = vec![risk_handle, exec_handle, cancel_handle];
                for stream in stream_sources {
                    let handle = stream.spawn(order_manager.clone());
                    let _ = handle.ready.await;
                    bg_handles.push(handle.join);
                }

                let market_data_cache = Arc::new(MarketDataCache::new());
                bg_handles.push(
                    market_data_cache
                        .clone()
                        .spawn_for_venues(bus.clone(), initial_by_venue.clone()),
                );

                let (report_stop_tx, report_stop_rx) = watch::channel(false);
                let mock_channels: Vec<Arc<dyn crate::report::ReportChannel>> = vec![
                    Arc::new(crate::report::channels::LogChannel),
                    Arc::new(MockCaptureReportChannel {
                        notifications: captured_notifications,
                    }),
                ];
                let report_handle = crate::report::ReportTracker::instant_only(mock_channels)
                    .with_bus(&bus)
                    .spawn_with_shutdown(report_stop_rx);

                let (stop_tx, mut stop_rx) = watch::channel(false);
                let adapter = PyStrategyAdapter::new(
                    strategy_name,
                    bus.clone(),
                    py_strategy,
                    callbacks,
                    query_rt,
                    venue_services_map,
                    market_data_cache,
                    pinned_set,
                    Some(order_manager),
                    Some(position_manager),
                    None,
                    true,
                    true,
                    stop_tx,
                );

                for (cfg, marks_by_symbol, ms) in feed_configs {
                    bg_handles.push(spawn_mock_market_feed(cfg, marks_by_symbol, bus.clone(), ms));
                }

                if let Some(ms) = timer_interval_ms
                    && callbacks.has_on_timer
                {
                    let timer_adapter = adapter.clone();
                    bg_handles.push(tokio::spawn(async move {
                        let mut interval = tokio::time::interval(Duration::from_millis(ms));
                        interval.tick().await;
                        loop {
                            interval.tick().await;
                            timer_adapter.invoke_timer(now_ms());
                        }
                    }));
                }

                let strategies: Vec<Box<dyn Strategy>> = vec![Box::new(adapter.clone())];
                let engine_fut = ArbitrageEngine::new(strategies)
                    .with_pinned_symbols(initial_by_venue)
                    .run(bus);

                let timeout_fut = async {
                    match max_runtime_ms {
                        Some(ms) => tokio::time::sleep(Duration::from_millis(ms)).await,
                        None => std::future::pending::<()>().await,
                    }
                };

                let run_result: anyhow::Result<()> = tokio::select! {
                    res = engine_fut => res,
                    _ = wait_for_shutdown_signal() => Ok(()),
                    _ = timeout_fut => Ok(()),
                    _ = async {
                        while !*stop_rx.borrow_and_update() {
                            if stop_rx.changed().await.is_err() {
                                std::future::pending::<()>().await;
                            }
                        }
                    } => Ok(()),
                };

                adapter.invoke_stop();
                let _ = report_stop_tx.send(true);
                let _ = report_handle.await;
                for h in bg_handles {
                    h.abort();
                }

                run_result
            });
            rt.shutdown_timeout(Duration::from_secs(1));
            res
        })
        .map_err(anyhow_to_pyerr)
    }
}
