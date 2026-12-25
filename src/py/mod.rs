//! Python 策略绑定层（`PyO3 + maturin`）：把 Rust 行情、风控、下单、私有 WS 订单流、
//! 仓位与资金费记账底座暴露成 `arb_scanner` Python 扩展模块。
//!
//! 架构约束：
//! - 所有策略下单动作全部通过 [`PyStrategyAdapter`]（实现 [`crate::strategy::Strategy`]）
//!   调用 `Strategy` trait 的默认方法发往 [`crate::topic::TopicBus`]，不绕过 trait 手搓
//!   `OrderRequest`，严格遵守 `CLAUDE.md` 规范。
//! - 高频行情与多档订单簿使用 `#[pyclass(frozen)]` 零拷贝包装（内部直接持有
//!   `Arc<Vec<(Decimal, Decimal)>>`），避免每帧回调时深拷贝生成 Python 列表。

pub mod adapter;
pub mod redis_store;
pub mod runner;
pub mod types;

use std::str::FromStr;
use std::sync::Once;

use pyo3::exceptions::{PyRuntimeError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyFloat, PyInt, PyString};
use rust_decimal::Decimal;

use crate::cli::args::parse_symbol;
use crate::cli::wiring;
use crate::market_data::KlineInterval;
use crate::order::types::{MarginMode, OrderSide};
use crate::exchange_info::types::PrecisionKind;
use crate::strategy::cross_funding::PerpExchange;
use crate::strategy::kstar_store::KStarStore;
use crate::types::{Symbol, Venue};

use self::adapter::StrategyContext;
use self::redis_store::PyStrategyRedisStore;
use self::runner::{EngineRunner, MockRunner, MockVenueConfig, VenueConfig};
use self::types::{
    PyFundingIncome, PyFundingRate, PyKline, PyOrder, PyOrderBook, PyOrderEvent, PyPerpAccountBalance,
    PyPerpContractSpec, PyPerpMarketSnapshot, PyPerpPosition, PyPredictedFundingRate, PyQuote, PyTradingFee,
};

static INIT_ONCE: Once = Once::new();

/// 幂等初始化日志与 rustls ring provider，供 Python 入口替代 `main.rs` 使用。
pub fn ensure_runtime_init() {
    INIT_ONCE.call_once(|| {
        crate::logging::init_logging();
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

/// 将 Python 传入的数量/价格精确解析为 [`Decimal`]。
/// 只接受 `decimal.Decimal`、`str` 或 `int`，拒绝 `float`/`bool` 以防二进制浮点精度毛刺。
pub(crate) fn parse_decimal_py(obj: &Bound<'_, PyAny>, field: &str) -> PyResult<Decimal> {
    if obj.is_instance_of::<PyBool>() || obj.is_instance_of::<PyFloat>() {
        return Err(PyTypeError::new_err(format!(
            "{field} must be decimal.Decimal, str, or int (float is rejected to avoid precision loss)"
        )));
    }
    if let Ok(s) = obj.downcast::<PyString>() {
        let raw = s.to_str()?;
        return Decimal::from_str(raw.trim())
            .map_err(|e| PyValueError::new_err(format!("invalid decimal for {field} ('{raw}'): {e}")));
    }
    if obj.is_instance_of::<PyInt>() {
        let raw = obj.str()?;
        let text = raw.to_str()?;
        return Decimal::from_str(text)
            .map_err(|e| PyValueError::new_err(format!("invalid integer decimal for {field} ('{text}'): {e}")));
    }
    let type_name = obj.get_type().qualname().map(|q| q.to_string()).unwrap_or_default();
    if type_name == "Decimal" || type_name.ends_with(".Decimal") {
        let raw = obj.str()?;
        let text = raw.to_str()?;
        return Decimal::from_str(text)
            .map_err(|e| PyValueError::new_err(format!("invalid Decimal for {field} ('{text}'): {e}")));
    }
    Err(PyTypeError::new_err(format!(
        "{field} expected decimal.Decimal, str, or int, got {type_name}"
    )))
}

/// 解析支持的永续合约交易所名：既接受标准内部 venue 名（`binance_futures` / `gate_futures` /
/// `okx_futures` / `bitget_futures`），也兼容简写与配置别名（`binance` / `binanceusdm` /
/// `gate` / `gateio` / `okx` / `bitget`）。
pub(crate) fn parse_perp_exchange(raw: &str) -> PyResult<(PerpExchange, Venue)> {
    let trimmed = raw.trim().to_ascii_lowercase();
    let stripped = trimmed.strip_suffix("_futures").unwrap_or(&trimmed);
    let short = match stripped {
        "binanceusdm" => "binance",
        "gateio" => "gate",
        other => other,
    };
    let exchange = PerpExchange::parse(short).map_err(|e| PyValueError::new_err(e.to_string()))?;
    Ok((exchange, exchange.venue()))
}

/// 规范化任意 venue 字符串：已知永续简写统一映射到 `*_futures`，其余（如 `mock_a`）保持原样。
pub(crate) fn normalize_venue(raw: &str) -> Venue {
    if let Ok((_, venue)) = parse_perp_exchange(raw) {
        venue
    } else {
        Venue::new(raw.trim())
    }
}

/// 解析交易对：优先按 `BASE/QUOTE`（如 `1000PEPE/USDT`）解析；若不含 `/` 且对应已知永续交易所，
/// 则按该交易所原生合约名（如 `1000PEPEUSDT`、`PEPE_USDT`、`PEPE-USDT-SWAP`）还原。
pub(crate) fn parse_venue_symbol(venue: &Venue, raw_symbol: &str) -> PyResult<Symbol> {
    let trimmed = raw_symbol.trim();
    if trimmed.contains('/') {
        return parse_symbol(trimmed).map_err(PyValueError::new_err);
    }
    if let Ok((exchange, _)) = parse_perp_exchange(venue.as_str()) {
        return exchange
            .parse_symbol(trimmed)
            .map_err(|e| PyValueError::new_err(e.to_string()));
    }
    Err(PyValueError::new_err(format!(
        "symbol '{trimmed}' must be in 'BASE/QUOTE' format (e.g. 'BTC/USDT')"
    )))
}

pub(crate) fn parse_order_side(raw: &str) -> PyResult<OrderSide> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "buy" | "long" => Ok(OrderSide::Buy),
        "sell" | "short" => Ok(OrderSide::Sell),
        other => Err(PyValueError::new_err(format!(
            "invalid order side '{other}', expected 'buy' or 'sell'"
        ))),
    }
}

pub(crate) fn parse_margin_mode(raw: &str) -> PyResult<MarginMode> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "cross" => Ok(MarginMode::Cross),
        "isolated" => Ok(MarginMode::Isolated),
        other => Err(PyValueError::new_err(format!(
            "invalid margin_mode '{other}', expected 'cross' or 'isolated'"
        ))),
    }
}

pub(crate) fn parse_precision_kind(raw: &str) -> PyResult<PrecisionKind> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "market" => Ok(PrecisionKind::Market),
        "limit" => Ok(PrecisionKind::Limit),
        other => Err(PyValueError::new_err(format!(
            "invalid precision kind '{other}', expected 'market' or 'limit'"
        ))),
    }
}

pub(crate) fn parse_kline_interval(raw: &str) -> PyResult<KlineInterval> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "5m" | "m5" => Ok(KlineInterval::M5),
        "1h" | "h1" => Ok(KlineInterval::H1),
        other => Err(PyValueError::new_err(format!(
            "invalid kline interval '{other}', expected '5m' or '1h'"
        ))),
    }
}

pub(crate) fn anyhow_to_pyerr(err: anyhow::Error) -> PyErr {
    PyRuntimeError::new_err(format!("{err:#}"))
}

/// 当前 Unix 毫秒时间戳。
#[pyfunction]
fn now_ms() -> u64 {
    crate::market_data::now_ms()
}

/// 把永续交易所名字规范化为内部标准 venue 名（如 `"binance"` -> `"binance_futures"`）。
#[pyfunction]
fn normalize_perp_venue(venue: &str) -> PyResult<String> {
    let (_, v) = parse_perp_exchange(venue)?;
    Ok(v.to_string())
}

/// 把交易所原生永续合约名（如 `("okx", "PEPE-USDT-SWAP")`）或标准名转换为内部 `"BASE/QUOTE"` 字符串。
#[pyfunction]
fn parse_perp_symbol(venue: &str, symbol: &str) -> PyResult<String> {
    let (_, v) = parse_perp_exchange(venue)?;
    let sym = parse_venue_symbol(&v, symbol)?;
    Ok(sym.to_string())
}

/// 从 Redis 读取指定配对（如 `"binance:BTCUSDT|okx:BTC-USDT-SWAP"`）当前生效的 `KStarTable` JSON 字符串；
/// 若尚未配置生效版本则返回 `None`。
#[pyfunction]
#[pyo3(signature = (pair, redis_url = None))]
fn kstar_active_json(pair: &str, redis_url: Option<&str>) -> PyResult<Option<String>> {
    let url = redis_url.map(str::to_string).unwrap_or_else(wiring::redis_url);
    let store = KStarStore::new(&url).map_err(anyhow_to_pyerr)?;
    let table = store.active(pair).map_err(anyhow_to_pyerr)?;
    table
        .map(|t| serde_json::to_string(&t).map_err(|e| PyRuntimeError::new_err(e.to_string())))
        .transpose()
}

/// 查询当前环境变量下 Rust `TelegramChannel` 是否已就绪；若已配置凭证则返回脱敏会话目标（如 `"chat=-10***321"`），未配置则返回 `None`。
#[pyfunction]
#[pyo3(signature = (proxy = None))]
fn telegram_channel_status(proxy: Option<&str>) -> PyResult<Option<String>> {
    let ch = crate::report::channels::TelegramChannel::from_env(proxy).map_err(anyhow_to_pyerr)?;
    Ok(ch.map(|tg| tg.masked_target()))
}

/// 直接调用 Rust `TelegramChannel` 同步发送一条文本通知（供 `--test-notify` CLI 一键连通性自检使用），返回脱敏会话目标。
#[pyfunction]
#[pyo3(signature = (text, proxy = None))]
fn send_telegram_notification(
    py: Python<'_>,
    text: String,
    proxy: Option<String>,
) -> PyResult<String> {
    let tg = crate::report::channels::TelegramChannel::from_env(proxy.as_deref())
        .map_err(anyhow_to_pyerr)?
        .ok_or_else(|| {
            PyRuntimeError::new_err(
                "TELEGRAM_BOT_TOKEN or TELEGRAM_CHAT_ID is not configured in environment",
            )
        })?;
    let target = tg.masked_target();
    py.allow_threads(|| {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| PyRuntimeError::new_err(format!("failed to build tokio runtime: {e}")))?;
        rt.block_on(tg.send_text(&text)).map_err(anyhow_to_pyerr)
    })?;
    Ok(target)
}

#[pymodule]
fn arb_scanner(m: &Bound<'_, PyModule>) -> PyResult<()> {
    ensure_runtime_init();

    m.add_function(wrap_pyfunction!(now_ms, m)?)?;
    m.add_function(wrap_pyfunction!(normalize_perp_venue, m)?)?;
    m.add_function(wrap_pyfunction!(parse_perp_symbol, m)?)?;
    m.add_function(wrap_pyfunction!(kstar_active_json, m)?)?;
    m.add_function(wrap_pyfunction!(telegram_channel_status, m)?)?;
    m.add_function(wrap_pyfunction!(send_telegram_notification, m)?)?;

    m.add_class::<PyQuote>()?;
    m.add_class::<PyOrderBook>()?;
    m.add_class::<PyOrderEvent>()?;
    m.add_class::<PyOrder>()?;
    m.add_class::<PyPerpContractSpec>()?;
    m.add_class::<PyPerpMarketSnapshot>()?;
    m.add_class::<PyKline>()?;
    m.add_class::<PyTradingFee>()?;
    m.add_class::<PyFundingRate>()?;
    m.add_class::<PyPredictedFundingRate>()?;
    m.add_class::<PyPerpAccountBalance>()?;
    m.add_class::<PyPerpPosition>()?;
    m.add_class::<PyFundingIncome>()?;

    m.add_class::<StrategyContext>()?;
    m.add_class::<VenueConfig>()?;
    m.add_class::<EngineRunner>()?;
    m.add_class::<MockVenueConfig>()?;
    m.add_class::<MockRunner>()?;
    m.add_class::<PyStrategyRedisStore>()?;

    Ok(())
}
