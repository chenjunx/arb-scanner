//! 暴露给 Python 策略层的只读数据类型封装（`#[pyclass(frozen)]`）。
//!
//! 兼顾性能与精确度：
//! - 信号计算常用字段提供直接转好的 `f64` 属性（如 `quote.bid`、`book.best_bid`、`book.vwap_buy(...)`）；
//! - 精确十进制提供 `*_str` 字符串属性（Python 侧按需 `Decimal(quote.bid_str)`），避免每帧无条件构造 Python `Decimal` 对象；
//! - `PyOrderBook` 直接持有 Rust 层的 `OrderBookLevels`（内部是 `Arc<Vec<(Decimal, Decimal)>>`），不在每帧推送时拷贝整本盘口。

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;

use crate::accounting::{FundingIncomeRecord, PerpAccountBalance, PerpPositionDetail};
use crate::exchange_info::types::{
    FundingRateRecord, PerpContractSpec, PerpMarketSnapshot, PredictedFundingRate, TradingFee,
};
use crate::market_data::Kline;
use crate::market_data::orderbook::{OrderBookLevels, describe_order_book};
use crate::order::types::{MarginMode, OrderSide, OrderStatus};
use crate::order_manager::types::{Order, OrderEvent};
use crate::types::Quote;

use super::parse_decimal_py;

pub(crate) fn dec_to_f64(d: Decimal) -> f64 {
    d.to_f64().unwrap_or_else(|| d.to_string().parse().unwrap_or(f64::NAN))
}

/// 最优买卖一档快照（BBO）。
#[pyclass(name = "PyQuote", frozen)]
#[derive(Clone)]
pub struct PyQuote {
    pub(crate) inner: Quote,
}

impl From<Quote> for PyQuote {
    fn from(inner: Quote) -> Self {
        Self { inner }
    }
}

#[pymethods]
impl PyQuote {
    #[getter]
    fn bid(&self) -> f64 {
        dec_to_f64(self.inner.bid)
    }

    #[getter]
    fn bid_size(&self) -> f64 {
        dec_to_f64(self.inner.bid_size)
    }

    #[getter]
    fn ask(&self) -> f64 {
        dec_to_f64(self.inner.ask)
    }

    #[getter]
    fn ask_size(&self) -> f64 {
        dec_to_f64(self.inner.ask_size)
    }

    #[getter]
    fn mid(&self) -> f64 {
        dec_to_f64((self.inner.bid + self.inner.ask) / Decimal::TWO)
    }

    #[getter]
    fn ts_ms(&self) -> u64 {
        self.inner.ts_ms
    }

    #[getter]
    fn bid_str(&self) -> String {
        self.inner.bid.normalize().to_string()
    }

    #[getter]
    fn bid_size_str(&self) -> String {
        self.inner.bid_size.normalize().to_string()
    }

    #[getter]
    fn ask_str(&self) -> String {
        self.inner.ask.normalize().to_string()
    }

    #[getter]
    fn ask_size_str(&self) -> String {
        self.inner.ask_size.normalize().to_string()
    }

    fn __repr__(&self) -> String {
        format!(
            "PyQuote(bid={}, bid_size={}, ask={}, ask_size={}, ts_ms={})",
            self.inner.bid.normalize(),
            self.inner.bid_size.normalize(),
            self.inner.ask.normalize(),
            self.inner.ask_size.normalize(),
            self.inner.ts_ms
        )
    }
}

/// 多档订单簿快照（零拷贝持有 `Arc<Vec<(Decimal, Decimal)>>`）。
#[pyclass(name = "PyOrderBook", frozen)]
#[derive(Clone)]
pub struct PyOrderBook {
    pub(crate) inner: OrderBookLevels,
}

impl From<OrderBookLevels> for PyOrderBook {
    fn from(inner: OrderBookLevels) -> Self {
        Self { inner }
    }
}

fn sweep_vwap(levels: &[(Decimal, Decimal)], target_qty: Decimal) -> Option<Decimal> {
    sweep_vwap_scaled(levels, target_qty, Decimal::ONE)
}

/// 按目标合约 base 单位数量 `target_base_qty` 扫盘口，档位数量先乘 `contract_size` 换成 base 单位。
fn sweep_vwap_scaled(
    levels: &[(Decimal, Decimal)],
    target_base_qty: Decimal,
    contract_size: Decimal,
) -> Option<Decimal> {
    if target_base_qty <= Decimal::ZERO || contract_size <= Decimal::ZERO {
        return None;
    }
    let mut remaining = target_base_qty;
    let mut notional = Decimal::ZERO;
    for &(price, native_qty) in levels {
        if price <= Decimal::ZERO || native_qty <= Decimal::ZERO {
            continue;
        }
        let level_base = native_qty * contract_size;
        let take = remaining.min(level_base);
        notional += take * price;
        remaining -= take;
        if remaining <= Decimal::ZERO {
            return Some(notional / target_base_qty);
        }
    }
    None
}

/// 按目标 USDT 名义金额 `target_usdt` 扫盘口，返回原始合约报价口径的 VWAP 均价；深度不足返回 `None`。
fn sweep_vwap_notional(
    levels: &[(Decimal, Decimal)],
    target_usdt: Decimal,
    contract_size: Decimal,
) -> Option<Decimal> {
    if target_usdt <= Decimal::ZERO || contract_size <= Decimal::ZERO {
        return None;
    }
    let mut remaining_usdt = target_usdt;
    let mut accum_base = Decimal::ZERO;
    for &(price, native_qty) in levels {
        if price <= Decimal::ZERO || native_qty <= Decimal::ZERO {
            continue;
        }
        let level_base = native_qty * contract_size;
        let level_usdt = level_base * price;
        let take_usdt = remaining_usdt.min(level_usdt);
        accum_base += take_usdt / price;
        remaining_usdt -= take_usdt;
        if remaining_usdt <= Decimal::ZERO {
            if accum_base <= Decimal::ZERO {
                return None;
            }
            return Some(target_usdt / accum_base);
        }
    }
    None
}

fn sum_top_notional(levels: &[(Decimal, Decimal)], depth: usize, contract_size: Decimal) -> Decimal {
    if depth == 0 || contract_size <= Decimal::ZERO {
        return Decimal::ZERO;
    }
    levels
        .iter()
        .take(depth)
        .filter(|&&(p, q)| p > Decimal::ZERO && q > Decimal::ZERO)
        .map(|&(p, q)| p * q * contract_size)
        .sum()
}

#[pymethods]
impl PyOrderBook {
    #[getter]
    fn ts_ms(&self) -> u64 {
        self.inner.ts_ms
    }

    #[getter]
    fn bid_depth(&self) -> usize {
        self.inner.bids.len()
    }

    #[getter]
    fn ask_depth(&self) -> usize {
        self.inner.asks.len()
    }

    #[getter]
    fn best_bid(&self) -> Option<(f64, f64)> {
        self.inner.bids.first().map(|&(p, q)| (dec_to_f64(p), dec_to_f64(q)))
    }

    #[getter]
    fn best_ask(&self) -> Option<(f64, f64)> {
        self.inner.asks.first().map(|&(p, q)| (dec_to_f64(p), dec_to_f64(q)))
    }

    #[getter]
    fn best_bid_str(&self) -> Option<(String, String)> {
        self.inner
            .bids
            .first()
            .map(|&(p, q)| (p.normalize().to_string(), q.normalize().to_string()))
    }

    #[getter]
    fn best_ask_str(&self) -> Option<(String, String)> {
        self.inner
            .asks
            .first()
            .map(|&(p, q)| (p.normalize().to_string(), q.normalize().to_string()))
    }

    #[getter]
    fn mid(&self) -> Option<f64> {
        let bid = self.inner.bids.first()?.0;
        let ask = self.inner.asks.first()?.0;
        if bid <= Decimal::ZERO || ask <= Decimal::ZERO {
            return None;
        }
        Some(dec_to_f64((bid + ask) / Decimal::TWO))
    }

    /// 按需提取前 `depth` 档买盘 `(price_f64, qty_f64)`，`depth=None` 提取全部档位。
    #[pyo3(signature = (depth = None))]
    fn bids(&self, depth: Option<usize>) -> Vec<(f64, f64)> {
        let limit = depth.unwrap_or(self.inner.bids.len());
        self.inner
            .bids
            .iter()
            .take(limit)
            .map(|&(p, q)| (dec_to_f64(p), dec_to_f64(q)))
            .collect()
    }

    /// 按需提取前 `depth` 档卖盘 `(price_f64, qty_f64)`，`depth=None` 提取全部档位。
    #[pyo3(signature = (depth = None))]
    fn asks(&self, depth: Option<usize>) -> Vec<(f64, f64)> {
        let limit = depth.unwrap_or(self.inner.asks.len());
        self.inner
            .asks
            .iter()
            .take(limit)
            .map(|&(p, q)| (dec_to_f64(p), dec_to_f64(q)))
            .collect()
    }

    /// 按需提取前 `depth` 档精确字符串买盘 `(price_str, qty_str)`。
    #[pyo3(signature = (depth = None))]
    fn bids_str(&self, depth: Option<usize>) -> Vec<(String, String)> {
        let limit = depth.unwrap_or(self.inner.bids.len());
        self.inner
            .bids
            .iter()
            .take(limit)
            .map(|&(p, q)| (p.normalize().to_string(), q.normalize().to_string()))
            .collect()
    }

    /// 按需提取前 `depth` 档精确字符串卖盘 `(price_str, qty_str)`。
    #[pyo3(signature = (depth = None))]
    fn asks_str(&self, depth: Option<usize>) -> Vec<(String, String)> {
        let limit = depth.unwrap_or(self.inner.asks.len());
        self.inner
            .asks
            .iter()
            .take(limit)
            .map(|&(p, q)| (p.normalize().to_string(), q.normalize().to_string()))
            .collect()
    }

    /// 在 Rust 侧直接扫卖盘计算吃单买入 `base_qty`（合约 base 单位）的 VWAP 均价；深度不足返回 `None`。
    fn vwap_buy(&self, base_qty: &Bound<'_, PyAny>) -> PyResult<Option<f64>> {
        let qty = parse_decimal_py(base_qty, "base_qty")?;
        if qty <= Decimal::ZERO {
            return Err(PyValueError::new_err("base_qty must be positive"));
        }
        Ok(sweep_vwap(&self.inner.asks, qty).map(dec_to_f64))
    }

    /// 在 Rust 侧直接扫买盘计算吃单卖出 `base_qty`（合约 base 单位）的 VWAP 均价；深度不足返回 `None`。
    fn vwap_sell(&self, base_qty: &Bound<'_, PyAny>) -> PyResult<Option<f64>> {
        let qty = parse_decimal_py(base_qty, "base_qty")?;
        if qty <= Decimal::ZERO {
            return Err(PyValueError::new_err("base_qty must be positive"));
        }
        Ok(sweep_vwap(&self.inner.bids, qty).map(dec_to_f64))
    }

    /// 扫卖盘返回精确十进制字符串 VWAP。
    fn vwap_buy_str(&self, base_qty: &Bound<'_, PyAny>) -> PyResult<Option<String>> {
        let qty = parse_decimal_py(base_qty, "base_qty")?;
        if qty <= Decimal::ZERO {
            return Err(PyValueError::new_err("base_qty must be positive"));
        }
        Ok(sweep_vwap(&self.inner.asks, qty).map(|p| p.normalize().to_string()))
    }

    /// 扫买盘返回精确十进制字符串 VWAP。
    fn vwap_sell_str(&self, base_qty: &Bound<'_, PyAny>) -> PyResult<Option<String>> {
        let qty = parse_decimal_py(base_qty, "base_qty")?;
        if qty <= Decimal::ZERO {
            return Err(PyValueError::new_err("base_qty must be positive"));
        }
        Ok(sweep_vwap(&self.inner.bids, qty).map(|p| p.normalize().to_string()))
    }

    /// 带 `contract_size` 面值系数的买盘/卖盘前 `depth` 档累计 USDT 挂单厚度。
    #[pyo3(signature = (side, depth = 10, contract_size = None))]
    fn top_notional_usdt(
        &self,
        side: &str,
        depth: usize,
        contract_size: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<String> {
        let c_sz = match contract_size {
            Some(v) => parse_decimal_py(v, "contract_size")?,
            None => Decimal::ONE,
        };
        if c_sz <= Decimal::ZERO {
            return Err(PyValueError::new_err("contract_size must be positive"));
        }
        let levels = match side.trim().to_ascii_lowercase().as_str() {
            "bid" | "bids" | "sell" => &self.inner.bids,
            "ask" | "asks" | "buy" => &self.inner.asks,
            other => {
                return Err(PyValueError::new_err(format!(
                    "invalid side '{other}', expected 'bids' or 'asks'"
                )))
            }
        };
        Ok(sum_top_notional(levels, depth, c_sz).normalize().to_string())
    }

    /// 按单腿目标 USDT 金额扫卖盘（买入吃单），兼容 Gate/OKX 张数面值 `contract_size`，返回原始报价口径的 VWAP 字符串。
    #[pyo3(signature = (quote_usdt, contract_size = None))]
    fn vwap_buy_notional(
        &self,
        quote_usdt: &Bound<'_, PyAny>,
        contract_size: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Option<String>> {
        let target = parse_decimal_py(quote_usdt, "quote_usdt")?;
        if target <= Decimal::ZERO {
            return Err(PyValueError::new_err("quote_usdt must be positive"));
        }
        let c_sz = match contract_size {
            Some(v) => parse_decimal_py(v, "contract_size")?,
            None => Decimal::ONE,
        };
        if c_sz <= Decimal::ZERO {
            return Err(PyValueError::new_err("contract_size must be positive"));
        }
        Ok(sweep_vwap_notional(&self.inner.asks, target, c_sz).map(|p| p.normalize().to_string()))
    }

    /// 按单腿目标 USDT 金额扫买盘（卖出吃单），兼容 Gate/OKX 张数面值 `contract_size`，返回原始报价口径的 VWAP 字符串。
    #[pyo3(signature = (quote_usdt, contract_size = None))]
    fn vwap_sell_notional(
        &self,
        quote_usdt: &Bound<'_, PyAny>,
        contract_size: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Option<String>> {
        let target = parse_decimal_py(quote_usdt, "quote_usdt")?;
        if target <= Decimal::ZERO {
            return Err(PyValueError::new_err("quote_usdt must be positive"));
        }
        let c_sz = match contract_size {
            Some(v) => parse_decimal_py(v, "contract_size")?,
            None => Decimal::ONE,
        };
        if c_sz <= Decimal::ZERO {
            return Err(PyValueError::new_err("contract_size must be positive"));
        }
        Ok(sweep_vwap_notional(&self.inner.bids, target, c_sz).map(|p| p.normalize().to_string()))
    }

    /// 按合约 base 单位数量扫卖盘（兼容 `contract_size`），返回原始报价口径的 VWAP 字符串。
    #[pyo3(signature = (base_qty, contract_size = None))]
    fn vwap_buy_base(
        &self,
        base_qty: &Bound<'_, PyAny>,
        contract_size: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Option<String>> {
        let qty = parse_decimal_py(base_qty, "base_qty")?;
        if qty <= Decimal::ZERO {
            return Err(PyValueError::new_err("base_qty must be positive"));
        }
        let c_sz = match contract_size {
            Some(v) => parse_decimal_py(v, "contract_size")?,
            None => Decimal::ONE,
        };
        if c_sz <= Decimal::ZERO {
            return Err(PyValueError::new_err("contract_size must be positive"));
        }
        Ok(sweep_vwap_scaled(&self.inner.asks, qty, c_sz).map(|p| p.normalize().to_string()))
    }

    /// 按合约 base 单位数量扫买盘（兼容 `contract_size`），返回原始报价口径的 VWAP 字符串。
    #[pyo3(signature = (base_qty, contract_size = None))]
    fn vwap_sell_base(
        &self,
        base_qty: &Bound<'_, PyAny>,
        contract_size: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Option<String>> {
        let qty = parse_decimal_py(base_qty, "base_qty")?;
        if qty <= Decimal::ZERO {
            return Err(PyValueError::new_err("base_qty must be positive"));
        }
        let c_sz = match contract_size {
            Some(v) => parse_decimal_py(v, "contract_size")?,
            None => Decimal::ONE,
        };
        if c_sz <= Decimal::ZERO {
            return Err(PyValueError::new_err("contract_size must be positive"));
        }
        Ok(sweep_vwap_scaled(&self.inner.bids, qty, c_sz).map(|p| p.normalize().to_string()))
    }

    #[pyo3(signature = (depth = 5))]
    fn describe(&self, depth: usize) -> String {
        describe_order_book(&self.inner, None, depth)
    }

    fn __repr__(&self) -> String {
        format!(
            "PyOrderBook(levels={}/{}, best_bid={:?}, best_ask={:?}, ts_ms={})",
            self.inner.bids.len(),
            self.inner.asks.len(),
            self.best_bid_str(),
            self.best_ask_str(),
            self.inner.ts_ms
        )
    }
}

/// 策略名下的订单状态事件。
#[pyclass(name = "PyOrderEvent", frozen)]
#[derive(Clone)]
pub struct PyOrderEvent {
    pub(crate) inner: OrderEvent,
}

impl From<OrderEvent> for PyOrderEvent {
    fn from(inner: OrderEvent) -> Self {
        Self { inner }
    }
}

#[pymethods]
impl PyOrderEvent {
    #[getter]
    fn kind(&self) -> &'static str {
        match &self.inner {
            OrderEvent::Submitted { .. } => "submitted",
            OrderEvent::Accepted { .. } => "accepted",
            OrderEvent::RejectedByRisk { .. } => "rejected_by_risk",
            OrderEvent::RejectedByExchange { .. } => "rejected_by_exchange",
            OrderEvent::PartiallyFilled { .. } => "partially_filled",
            OrderEvent::Filled { .. } => "filled",
            OrderEvent::Transferred { .. } => "transferred",
            OrderEvent::TransferConfirmed { .. } => "transfer_confirmed",
            OrderEvent::Cancelled { .. } => "cancelled",
        }
    }

    #[getter]
    fn is_terminal(&self) -> bool {
        matches!(
            &self.inner,
            OrderEvent::Filled { .. }
                | OrderEvent::Cancelled { .. }
                | OrderEvent::RejectedByRisk { .. }
                | OrderEvent::RejectedByExchange { .. }
                | OrderEvent::TransferConfirmed { .. }
        )
    }

    #[getter]
    fn order_id(&self) -> String {
        self.inner.order_id().to_string()
    }

    #[getter]
    fn client_order_id(&self) -> Option<String> {
        self.inner.client_order_id().map(str::to_string)
    }

    #[getter]
    fn filled_qty(&self) -> Option<String> {
        match &self.inner {
            OrderEvent::PartiallyFilled { filled_qty, .. }
            | OrderEvent::Filled { filled_qty, .. }
            | OrderEvent::Cancelled { filled_qty, .. } => Some(filled_qty.normalize().to_string()),
            OrderEvent::Transferred { qty, .. } => Some(qty.normalize().to_string()),
            OrderEvent::TransferConfirmed { actual_delta, .. } => Some(actual_delta.normalize().to_string()),
            _ => None,
        }
    }

    #[getter]
    fn filled_qty_f64(&self) -> Option<f64> {
        match &self.inner {
            OrderEvent::PartiallyFilled { filled_qty, .. }
            | OrderEvent::Filled { filled_qty, .. }
            | OrderEvent::Cancelled { filled_qty, .. } => Some(dec_to_f64(*filled_qty)),
            OrderEvent::Transferred { qty, .. } => Some(dec_to_f64(*qty)),
            OrderEvent::TransferConfirmed { actual_delta, .. } => Some(dec_to_f64(*actual_delta)),
            _ => None,
        }
    }

    #[getter]
    fn avg_price(&self) -> Option<String> {
        match &self.inner {
            OrderEvent::PartiallyFilled { avg_price, .. }
            | OrderEvent::Filled { avg_price, .. }
            | OrderEvent::Cancelled { avg_price, .. } => Some(avg_price.normalize().to_string()),
            _ => None,
        }
    }

    #[getter]
    fn avg_price_f64(&self) -> Option<f64> {
        match &self.inner {
            OrderEvent::PartiallyFilled { avg_price, .. }
            | OrderEvent::Filled { avg_price, .. }
            | OrderEvent::Cancelled { avg_price, .. } => Some(dec_to_f64(*avg_price)),
            _ => None,
        }
    }

    #[getter]
    fn fee(&self) -> Option<String> {
        match &self.inner {
            OrderEvent::PartiallyFilled { fee: Some(f), .. }
            | OrderEvent::Filled { fee: Some(f), .. }
            | OrderEvent::Cancelled { fee: Some(f), .. } => Some(f.normalize().to_string()),
            _ => None,
        }
    }

    #[getter]
    fn fee_f64(&self) -> Option<f64> {
        match &self.inner {
            OrderEvent::PartiallyFilled { fee: Some(f), .. }
            | OrderEvent::Filled { fee: Some(f), .. }
            | OrderEvent::Cancelled { fee: Some(f), .. } => Some(dec_to_f64(*f)),
            _ => None,
        }
    }

    #[getter]
    fn fee_asset(&self) -> Option<String> {
        match &self.inner {
            OrderEvent::PartiallyFilled { fee_asset, .. }
            | OrderEvent::Filled { fee_asset, .. }
            | OrderEvent::Cancelled { fee_asset, .. } => fee_asset.clone(),
            _ => None,
        }
    }

    #[getter]
    fn reason(&self) -> Option<String> {
        match &self.inner {
            OrderEvent::RejectedByRisk { reason, .. } | OrderEvent::RejectedByExchange { reason, .. } => {
                Some(reason.clone())
            }
            _ => None,
        }
    }

    fn __repr__(&self) -> String {
        format!(
            "PyOrderEvent(kind='{}', order_id='{}', client_order_id={:?}, filled_qty={:?}, avg_price={:?}, fee={:?}, fee_asset={:?}, reason={:?})",
            self.kind(),
            self.order_id(),
            self.client_order_id(),
            self.filled_qty(),
            self.avg_price(),
            self.fee(),
            self.fee_asset(),
            self.reason()
        )
    }
}

fn status_str(status: OrderStatus) -> &'static str {
    match status {
        OrderStatus::New => "new",
        OrderStatus::PartiallyFilled => "partially_filled",
        OrderStatus::Filled => "filled",
        OrderStatus::Transferred => "transferred",
        OrderStatus::DepositConfirmed => "deposit_confirmed",
        OrderStatus::Rejected => "rejected",
        OrderStatus::Expired => "expired",
        OrderStatus::Cancelled => "cancelled",
    }
}

/// OrderManager 持久化的权威订单快照。
#[pyclass(name = "PyOrder", frozen)]
#[derive(Clone)]
pub struct PyOrder {
    pub(crate) inner: Order,
}

impl From<Order> for PyOrder {
    fn from(inner: Order) -> Self {
        Self { inner }
    }
}

#[pymethods]
impl PyOrder {
    #[getter]
    fn order_id(&self) -> String {
        self.inner.order_id.to_string()
    }

    #[getter]
    fn client_order_id(&self) -> Option<String> {
        self.inner.request.client_order_id().map(str::to_string)
    }

    #[getter]
    fn exchange_order_id(&self) -> Option<String> {
        self.inner.exchange_order_id.clone()
    }

    #[getter]
    fn strategy_id(&self) -> String {
        self.inner.request.strategy_id().to_string()
    }

    #[getter]
    fn venue(&self) -> String {
        self.inner.request.from_venue().to_string()
    }

    #[getter]
    fn symbol(&self) -> String {
        match &self.inner.request {
            crate::order_manager::types::AnyOrderRequest::Trade(r) => r.symbol.to_string(),
            crate::order_manager::types::AnyOrderRequest::Transfer(r) => r.symbol.to_string(),
        }
    }

    #[getter]
    fn side(&self) -> Option<&'static str> {
        self.inner.request.as_trade().map(|r| match r.side {
            OrderSide::Buy => "buy",
            OrderSide::Sell => "sell",
        })
    }

    #[getter]
    fn reduce_only(&self) -> bool {
        self.inner.request.as_trade().map(|r| r.reduce_only).unwrap_or(false)
    }

    #[getter]
    fn status(&self) -> &'static str {
        status_str(self.inner.status)
    }

    #[getter]
    fn filled_qty(&self) -> String {
        self.inner.filled_qty.normalize().to_string()
    }

    #[getter]
    fn filled_qty_f64(&self) -> f64 {
        dec_to_f64(self.inner.filled_qty)
    }

    #[getter]
    fn avg_price(&self) -> Option<String> {
        self.inner.avg_price.map(|p| p.normalize().to_string())
    }

    #[getter]
    fn avg_price_f64(&self) -> Option<f64> {
        self.inner.avg_price.map(dec_to_f64)
    }

    #[getter]
    fn fee(&self) -> Option<String> {
        self.inner.fee.map(|f| f.normalize().to_string())
    }

    #[getter]
    fn fee_f64(&self) -> Option<f64> {
        self.inner.fee.map(dec_to_f64)
    }

    #[getter]
    fn fee_asset(&self) -> Option<String> {
        self.inner.fee_asset.clone()
    }

    #[getter]
    fn reject_reason(&self) -> Option<String> {
        self.inner.reject_reason.clone()
    }

    #[getter]
    fn created_at_ms(&self) -> u64 {
        self.inner.created_at_ms
    }

    #[getter]
    fn updated_at_ms(&self) -> u64 {
        self.inner.updated_at_ms
    }

    fn __repr__(&self) -> String {
        format!(
            "PyOrder(order_id='{}', client_order_id={:?}, venue='{}', symbol='{}', status='{}', reduce_only={}, filled_qty='{}', avg_price={:?}, fee={:?})",
            self.order_id(),
            self.client_order_id(),
            self.venue(),
            self.symbol(),
            self.status(),
            self.reduce_only(),
            self.filled_qty(),
            self.avg_price(),
            self.fee()
        )
    }
}

/// 永续合约计价与下单单位规格。
#[pyclass(name = "PyPerpContractSpec", frozen)]
#[derive(Clone, Copy)]
pub struct PyPerpContractSpec {
    pub(crate) inner: PerpContractSpec,
}

impl From<PerpContractSpec> for PyPerpContractSpec {
    fn from(inner: PerpContractSpec) -> Self {
        Self { inner }
    }
}

#[pymethods]
impl PyPerpContractSpec {
    #[getter]
    fn price_unit(&self) -> String {
        self.inner.price_unit.normalize().to_string()
    }

    #[getter]
    fn qty_unit(&self) -> String {
        self.inner.qty_unit.normalize().to_string()
    }

    #[getter]
    fn price_unit_f64(&self) -> f64 {
        dec_to_f64(self.inner.price_unit)
    }

    #[getter]
    fn qty_unit_f64(&self) -> f64 {
        dec_to_f64(self.inner.qty_unit)
    }

    #[getter]
    fn contract_size(&self) -> String {
        self.inner.contract_size().normalize().to_string()
    }

    /// 实际币数 -> 合约 base 下单量（如币安 `1000PEPE/USDT` 1000 币 -> `"1"`）。
    fn coins_to_base(&self, coins: &Bound<'_, PyAny>) -> PyResult<String> {
        let coins = parse_decimal_py(coins, "coins")?;
        Ok(self.inner.coins_to_base(coins).normalize().to_string())
    }

    /// 合约 base 单位数量 -> 实际币数。
    fn base_to_coins(&self, base_qty: &Bound<'_, PyAny>) -> PyResult<String> {
        let qty = parse_decimal_py(base_qty, "base_qty")?;
        Ok(self.inner.base_to_coins(qty).normalize().to_string())
    }

    fn __repr__(&self) -> String {
        format!(
            "PyPerpContractSpec(price_unit='{}', qty_unit='{}', contract_size='{}')",
            self.price_unit(),
            self.qty_unit(),
            self.contract_size()
        )
    }
}

/// 历史已收盘 K 线。
#[pyclass(name = "PyKline", frozen)]
#[derive(Clone, Copy)]
pub struct PyKline {
    pub(crate) inner: Kline,
}

impl From<Kline> for PyKline {
    fn from(inner: Kline) -> Self {
        Self { inner }
    }
}

#[pymethods]
impl PyKline {
    #[getter]
    fn open_time_ms(&self) -> u64 {
        self.inner.open_time_ms
    }

    #[getter]
    fn close(&self) -> f64 {
        dec_to_f64(self.inner.close)
    }

    #[getter]
    fn volume(&self) -> f64 {
        dec_to_f64(self.inner.volume)
    }

    #[getter]
    fn close_str(&self) -> String {
        self.inner.close.normalize().to_string()
    }

    #[getter]
    fn volume_str(&self) -> String {
        self.inner.volume.normalize().to_string()
    }

    fn __repr__(&self) -> String {
        format!(
            "PyKline(open_time_ms={}, close='{}', volume='{}')",
            self.inner.open_time_ms,
            self.close_str(),
            self.volume_str()
        )
    }
}

/// 账户实际 maker/taker 费率（单位 bps，1 bps = 0.01%）。
#[pyclass(name = "PyTradingFee", frozen)]
#[derive(Clone, Copy)]
pub struct PyTradingFee {
    pub(crate) inner: TradingFee,
}

impl From<TradingFee> for PyTradingFee {
    fn from(inner: TradingFee) -> Self {
        Self { inner }
    }
}

#[pymethods]
impl PyTradingFee {
    #[getter]
    fn maker_bps(&self) -> f64 {
        dec_to_f64(self.inner.maker_bps)
    }

    #[getter]
    fn taker_bps(&self) -> f64 {
        dec_to_f64(self.inner.taker_bps)
    }

    #[getter]
    fn maker_bps_str(&self) -> String {
        self.inner.maker_bps.normalize().to_string()
    }

    #[getter]
    fn taker_bps_str(&self) -> String {
        self.inner.taker_bps.normalize().to_string()
    }

    fn __repr__(&self) -> String {
        format!("PyTradingFee(maker_bps='{}', taker_bps='{}')", self.maker_bps_str(), self.taker_bps_str())
    }
}

/// 历史已结算资金费率记录。
#[pyclass(name = "PyFundingRate", frozen)]
#[derive(Clone)]
pub struct PyFundingRate {
    pub(crate) inner: FundingRateRecord,
}

impl From<FundingRateRecord> for PyFundingRate {
    fn from(inner: FundingRateRecord) -> Self {
        Self { inner }
    }
}

#[pymethods]
impl PyFundingRate {
    #[getter]
    fn symbol(&self) -> String {
        self.inner.symbol.to_string()
    }

    #[getter]
    fn rate(&self) -> f64 {
        dec_to_f64(self.inner.rate)
    }

    #[getter]
    fn rate_str(&self) -> String {
        self.inner.rate.normalize().to_string()
    }

    #[getter]
    fn funding_time_ms(&self) -> u64 {
        self.inner.funding_time_ms
    }

    fn __repr__(&self) -> String {
        format!(
            "PyFundingRate(symbol='{}', rate='{}', funding_time_ms={})",
            self.symbol(),
            self.rate_str(),
            self.inner.funding_time_ms
        )
    }
}

/// 下一期预测资金费率及结算周期。
#[pyclass(name = "PyPredictedFundingRate", frozen)]
#[derive(Clone)]
pub struct PyPredictedFundingRate {
    pub(crate) inner: PredictedFundingRate,
}

impl From<PredictedFundingRate> for PyPredictedFundingRate {
    fn from(inner: PredictedFundingRate) -> Self {
        Self { inner }
    }
}

#[pymethods]
impl PyPredictedFundingRate {
    #[getter]
    fn symbol(&self) -> String {
        self.inner.symbol.to_string()
    }

    #[getter]
    fn rate(&self) -> f64 {
        dec_to_f64(self.inner.rate)
    }

    #[getter]
    fn rate_str(&self) -> String {
        self.inner.rate.normalize().to_string()
    }

    #[getter]
    fn next_funding_time_ms(&self) -> u64 {
        self.inner.next_funding_time_ms
    }

    #[getter]
    fn funding_interval_hours(&self) -> u32 {
        self.inner.funding_interval_hours
    }

    fn __repr__(&self) -> String {
        format!(
            "PyPredictedFundingRate(symbol='{}', rate='{}', next_funding_time_ms={}, interval_hours={})",
            self.symbol(),
            self.rate_str(),
            self.inner.next_funding_time_ms,
            self.inner.funding_interval_hours
        )
    }
}

/// 单个 USDT 永续合约的公开市场快照封装。
#[pyclass(name = "PyPerpMarketSnapshot", frozen)]
#[derive(Clone)]
pub struct PyPerpMarketSnapshot {
    pub(crate) inner: PerpMarketSnapshot,
}

impl From<PerpMarketSnapshot> for PyPerpMarketSnapshot {
    fn from(inner: PerpMarketSnapshot) -> Self {
        Self { inner }
    }
}

#[pymethods]
impl PyPerpMarketSnapshot {
    #[getter]
    fn symbol(&self) -> String {
        self.inner.symbol.to_string()
    }

    #[getter]
    fn base(&self) -> String {
        self.inner.symbol.base.to_string()
    }

    #[getter]
    fn quote(&self) -> String {
        self.inner.symbol.quote.to_string()
    }

    #[getter]
    fn mark_price(&self) -> f64 {
        dec_to_f64(self.inner.mark_price)
    }

    #[getter]
    fn mark_price_str(&self) -> String {
        self.inner.mark_price.normalize().to_string()
    }

    #[getter]
    fn index_price(&self) -> f64 {
        dec_to_f64(self.inner.index_price)
    }

    #[getter]
    fn index_price_str(&self) -> String {
        self.inner.index_price.normalize().to_string()
    }

    #[getter]
    fn quote_volume_24h(&self) -> f64 {
        dec_to_f64(self.inner.quote_volume_24h)
    }

    #[getter]
    fn quote_volume_24h_str(&self) -> String {
        self.inner.quote_volume_24h.normalize().to_string()
    }

    #[getter]
    fn is_trading(&self) -> bool {
        self.inner.is_trading
    }

    #[getter]
    fn min_notional_usdt(&self) -> f64 {
        dec_to_f64(self.inner.min_notional_usdt)
    }

    #[getter]
    fn min_notional_usdt_str(&self) -> String {
        self.inner.min_notional_usdt.normalize().to_string()
    }

    #[getter]
    fn qty_step_str(&self) -> String {
        self.inner.precision.market.qty_step.normalize().to_string()
    }

    #[getter]
    fn limit_qty_step_str(&self) -> String {
        self.inner.precision.limit.qty_step.normalize().to_string()
    }

    #[getter]
    fn min_qty_str(&self) -> String {
        self.inner.precision.market.min_qty.normalize().to_string()
    }

    #[getter]
    fn limit_min_qty_str(&self) -> String {
        self.inner.precision.limit.min_qty.normalize().to_string()
    }

    #[getter]
    fn price_tick_str(&self) -> String {
        self.inner.precision.price_tick.normalize().to_string()
    }

    #[getter]
    fn spec(&self) -> PyPerpContractSpec {
        PyPerpContractSpec::from(self.inner.spec)
    }

    #[getter]
    fn fee(&self) -> PyTradingFee {
        PyTradingFee::from(self.inner.fee)
    }

    fn __repr__(&self) -> String {
        format!(
            "PyPerpMarketSnapshot(symbol='{}', mark='{}', index='{}', qvol_24h='{}', trading={})",
            self.symbol(),
            self.mark_price_str(),
            self.index_price_str(),
            self.quote_volume_24h_str(),
            self.inner.is_trading
        )
    }
}

/// USDT 永续合约账户资金快照封装。
#[pyclass(name = "PyPerpAccountBalance", frozen)]
#[derive(Clone)]
pub struct PyPerpAccountBalance {
    pub(crate) inner: PerpAccountBalance,
}

impl From<PerpAccountBalance> for PyPerpAccountBalance {
    fn from(inner: PerpAccountBalance) -> Self {
        Self { inner }
    }
}

#[pymethods]
impl PyPerpAccountBalance {
    #[getter]
    fn wallet_balance_usdt(&self) -> f64 {
        dec_to_f64(self.inner.wallet_balance_usdt)
    }

    #[getter]
    fn wallet_balance_usdt_str(&self) -> String {
        self.inner.wallet_balance_usdt.normalize().to_string()
    }

    #[getter]
    fn unrealized_pnl_usdt(&self) -> f64 {
        dec_to_f64(self.inner.unrealized_pnl_usdt)
    }

    #[getter]
    fn unrealized_pnl_usdt_str(&self) -> String {
        self.inner.unrealized_pnl_usdt.normalize().to_string()
    }

    #[getter]
    fn total_equity_usdt(&self) -> f64 {
        dec_to_f64(self.inner.total_equity_usdt)
    }

    #[getter]
    fn total_equity_usdt_str(&self) -> String {
        self.inner.total_equity_usdt.normalize().to_string()
    }

    #[getter]
    fn available_usdt(&self) -> f64 {
        dec_to_f64(self.inner.available_usdt)
    }

    #[getter]
    fn available_usdt_str(&self) -> String {
        self.inner.available_usdt.normalize().to_string()
    }

    fn __repr__(&self) -> String {
        format!(
            "PyPerpAccountBalance(equity='{}', wallet='{}', available='{}', upnl='{}')",
            self.total_equity_usdt_str(),
            self.wallet_balance_usdt_str(),
            self.available_usdt_str(),
            self.unrealized_pnl_usdt_str()
        )
    }
}

/// 单个活跃永续合约持仓与逐仓风险快照封装。
#[pyclass(name = "PyPerpPosition", frozen)]
#[derive(Clone)]
pub struct PyPerpPosition {
    pub(crate) inner: PerpPositionDetail,
}

impl From<PerpPositionDetail> for PyPerpPosition {
    fn from(inner: PerpPositionDetail) -> Self {
        Self { inner }
    }
}

#[pymethods]
impl PyPerpPosition {
    #[getter]
    fn symbol(&self) -> String {
        self.inner.symbol.to_string()
    }

    #[getter]
    fn net_qty(&self) -> f64 {
        dec_to_f64(self.inner.net_qty)
    }

    #[getter]
    fn net_qty_str(&self) -> String {
        self.inner.net_qty.normalize().to_string()
    }

    #[getter]
    fn entry_price(&self) -> f64 {
        dec_to_f64(self.inner.entry_price)
    }

    #[getter]
    fn entry_price_str(&self) -> String {
        self.inner.entry_price.normalize().to_string()
    }

    #[getter]
    fn mark_price(&self) -> f64 {
        dec_to_f64(self.inner.mark_price)
    }

    #[getter]
    fn mark_price_str(&self) -> String {
        self.inner.mark_price.normalize().to_string()
    }

    #[getter]
    fn unrealized_pnl_usdt(&self) -> f64 {
        dec_to_f64(self.inner.unrealized_pnl_usdt)
    }

    #[getter]
    fn unrealized_pnl_usdt_str(&self) -> String {
        self.inner.unrealized_pnl_usdt.normalize().to_string()
    }

    #[getter]
    fn margin_mode(&self) -> &'static str {
        match self.inner.margin_mode {
            MarginMode::Isolated => "isolated",
            MarginMode::Cross => "cross",
        }
    }

    #[getter]
    fn leverage(&self) -> Option<f64> {
        self.inner.leverage.map(dec_to_f64)
    }

    #[getter]
    fn leverage_str(&self) -> Option<String> {
        self.inner.leverage.map(|v| v.normalize().to_string())
    }

    #[getter]
    fn isolated_margin_usdt(&self) -> Option<f64> {
        self.inner.isolated_margin_usdt.map(dec_to_f64)
    }

    #[getter]
    fn isolated_margin_usdt_str(&self) -> Option<String> {
        self.inner.isolated_margin_usdt.map(|v| v.normalize().to_string())
    }

    #[getter]
    fn liquidation_price(&self) -> Option<f64> {
        self.inner.liquidation_price.map(dec_to_f64)
    }

    #[getter]
    fn liquidation_price_str(&self) -> Option<String> {
        self.inner.liquidation_price.map(|v| v.normalize().to_string())
    }

    #[getter]
    fn margin_ratio(&self) -> Option<f64> {
        self.inner.margin_ratio.map(dec_to_f64)
    }

    #[getter]
    fn margin_ratio_str(&self) -> Option<String> {
        self.inner.margin_ratio.map(|v| v.normalize().to_string())
    }

    fn __repr__(&self) -> String {
        format!(
            "PyPerpPosition(symbol='{}', net_qty='{}', mode='{}', iso_margin={:?}, liq={:?}, margin_ratio={:?})",
            self.symbol(),
            self.net_qty_str(),
            self.margin_mode(),
            self.isolated_margin_usdt_str(),
            self.liquidation_price_str(),
            self.margin_ratio_str()
        )
    }
}

/// 交易所签名账单返回的真实资金费结算流水记录。
#[pyclass(name = "PyFundingIncome", frozen)]
#[derive(Clone)]
pub struct PyFundingIncome {
    pub(crate) inner: FundingIncomeRecord,
}

impl From<FundingIncomeRecord> for PyFundingIncome {
    fn from(inner: FundingIncomeRecord) -> Self {
        Self { inner }
    }
}

#[pymethods]
impl PyFundingIncome {
    #[getter]
    fn symbol(&self) -> String {
        self.inner.symbol.to_string()
    }

    #[getter]
    fn income(&self) -> f64 {
        dec_to_f64(self.inner.income)
    }

    #[getter]
    fn income_str(&self) -> String {
        self.inner.income.normalize().to_string()
    }

    #[getter]
    fn time_ms(&self) -> u64 {
        self.inner.time_ms
    }

    #[getter]
    fn tran_id(&self) -> i64 {
        self.inner.tran_id
    }

    fn __repr__(&self) -> String {
        format!(
            "PyFundingIncome(symbol='{}', income='{}', time_ms={}, tran_id={})",
            self.symbol(),
            self.income_str(),
            self.inner.time_ms,
            self.inner.tran_id
        )
    }
}
