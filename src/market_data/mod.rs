pub mod binance;
pub mod binance_futures;
pub mod bitget_futures;
pub mod cache;
pub mod coinex;
pub mod gate;
pub mod gate_futures;
pub mod kline;
pub mod kraken;
pub mod link_health;
pub mod mock;
pub mod okx_futures;
pub mod orderbook;

use std::sync::Arc;

use async_trait::async_trait;
use rust_decimal::Decimal;
use tokio::task::JoinHandle;

use crate::market_data::orderbook::OrderBookLevels;
use crate::topic::TopicBus;
use crate::types::{Symbol, Venue};

pub use kline::{HOUR_MS, Kline, KlineInterval};
pub(crate) use kline::{RANGE_MAX_PAGES, closed_klines, closed_klines_in_range};

pub(crate) fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or_default()
}

/// 行情数据源扩展点：每个交易所/场所实现一个 `MarketDataSource`，
/// 将行情发布到 `TopicBus` 上按 (数据类型, venue, symbol) 区分的 topic。
///
/// 接入真实交易所时，只需新增一个实现该 trait 的类型（如 WS 客户端），
/// 在 main.rs 中注册即可，无需改动 engine/strategy 代码。
pub trait MarketDataSource: Send + 'static {
    fn venue(&self) -> Venue;

    /// 消费 self 并在后台任务中运行，持续把行情发布到 bus 上。
    fn spawn(self: Box<Self>, bus: Arc<TopicBus>) -> JoinHandle<()>;
}

/// 公开行情数据（历史 K 线、24h 成交额、多档订单簿快照）的按需 REST 查询扩展点。
/// 和 [`MarketDataSource`] 不同，这是按需调用的请求/响应接口，不往 `TopicBus` 发布任何东西。
#[async_trait]
pub trait MarketDataProvider: Send + Sync {
    fn venue(&self) -> Venue;

    /// 最近 `limit` 根**已收盘**的 `interval` 周期 K 线，按开盘时间升序。交易所
    /// 返回的最后一根通常是当前还没走完的那根，由实现负责剔除(见 [`closed_klines`])。
    async fn klines(&self, symbol: &Symbol, interval: KlineInterval, limit: usize) -> anyhow::Result<Vec<Kline>>;

    /// 开盘时间落在 `[start_ms, end_ms]` 内的**已收盘** K 线，按开盘时间升序、
    /// 去重。用于拉一年这种远超单次请求上限的历史，实现负责翻页(见
    /// [`closed_klines_in_range`])。
    async fn klines_range(
        &self,
        symbol: &Symbol,
        interval: KlineInterval,
        start_ms: u64,
        end_ms: u64,
    ) -> anyhow::Result<Vec<Kline>>;

    /// 最近 24h 的计价币(USDT)成交额。
    async fn quote_volume_24h(&self, symbol: &Symbol) -> anyhow::Result<Decimal>;

    /// 按需拉取单个交易对/合约的 REST 多档订单簿快照（`bids` 降序、`asks` 升序，每侧最多 `limit` 档）。
    async fn fetch_order_book(&self, symbol: &Symbol, limit: usize) -> anyhow::Result<OrderBookLevels>;
}
