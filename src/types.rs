use std::collections::BTreeSet;
use std::sync::Arc;

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// 交易所/交易场所标识，如 "binance"、"okx"。用字符串封装而非枚举，
/// 便于在不改动核心代码的情况下接入任意新的场所。
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Venue(pub Arc<str>);

impl Venue {
    pub fn new(name: impl Into<Arc<str>>) -> Self {
        Self(name.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for Venue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// 交易对，如 base=BTC quote=USDT。
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Symbol {
    pub base: Arc<str>,
    pub quote: Arc<str>,
}

impl Symbol {
    pub fn new(base: impl Into<Arc<str>>, quote: impl Into<Arc<str>>) -> Self {
        Self {
            base: base.into(),
            quote: quote.into(),
        }
    }
}

impl std::fmt::Display for Symbol {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}/{}", self.base, self.quote)
    }
}

/// 某个 (venue, symbol) 上的最优买卖一档快照。
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Quote {
    pub bid: Decimal,
    pub bid_size: Decimal,
    pub ask: Decimal,
    pub ask_size: Decimal,
    pub ts_ms: u64,
}

/// 策略模块向某个 `venue` 下游（WS 行情源、`MarketDataCache`）广播的最新生效订阅合约全集。
/// 携带全量快照（`Arc` 零拷贝共享）而非单步增量，使下游在合并突发请求或 `broadcast` 发生
/// `Lagged` 跳过中间帧后仍能一步 `diff` 自愈对齐。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct VenueSubscription {
    pub symbols: Arc<BTreeSet<Symbol>>,
}

impl VenueSubscription {
    pub fn new(symbols: Arc<BTreeSet<Symbol>>) -> Self {
        Self { symbols }
    }

    pub fn from_symbols(symbols: impl IntoIterator<Item = Symbol>) -> Self {
        Self {
            symbols: Arc::new(symbols.into_iter().collect()),
        }
    }

    /// 计算从本地已订集合 `subscribed` 迁移到当前目标集合所需的 `(to_add, to_remove)`。
    pub fn diff(&self, subscribed: &BTreeSet<Symbol>) -> (Vec<Symbol>, Vec<Symbol>) {
        diff_symbol_sets(subscribed, &self.symbols)
    }
}

/// 计算从 `subscribed` 迁移到 `desired` 需要新增订阅（`to_add`）与取消订阅（`to_remove`）的合约列表。
pub fn diff_symbol_sets(
    subscribed: &BTreeSet<Symbol>,
    desired: &BTreeSet<Symbol>,
) -> (Vec<Symbol>, Vec<Symbol>) {
    let to_add = desired.difference(subscribed).cloned().collect();
    let to_remove = subscribed.difference(desired).cloned().collect();
    (to_add, to_remove)
}

