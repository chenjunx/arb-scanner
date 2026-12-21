use async_trait::async_trait;
use rust_decimal::Decimal;

use crate::order::types::MarginMode;
use crate::types::{Symbol, Venue};

/// 单条资金费结算记录，跨交易所统一形状。
#[derive(Debug, Clone, PartialEq)]
pub struct FundingIncomeRecord {
    pub symbol: Symbol,
    /// 正=收到资金费，负=支付资金费。
    pub income: Decimal,
    pub time_ms: u64,
    /// 交易所侧的流水 ID，保证同一 (venue, symbol) 内单调递增，用于
    /// `accounting::FundingCursorStore` 去重。
    pub tran_id: i64,
}

/// 资金费查询接口：每个交易所的期货 provider 实现一份，
/// `FundingFeeTracker` 只依赖这个 trait，不关心具体交易所的签名/REST 细节。
#[async_trait]
pub trait FundingFeeProvider: Send + Sync {
    fn venue(&self) -> Venue;

    /// 拉取该 symbol 从 `start_time_ms`(含)起的资金费流水，按 `tran_id` 升序
    /// 返回。`start_time_ms` 为 `None` 时由具体实现决定默认回溯窗口。
    async fn funding_income(&self, symbol: &Symbol, start_time_ms: Option<u64>) -> anyhow::Result<Vec<FundingIncomeRecord>>;
}

/// USDT 本位永续合约账户资金快照（跨交易所统一口径）。
#[derive(Debug, Clone, PartialEq)]
pub struct PerpAccountBalance {
    /// 钱包已实现余额（USDT，不含未实现盈亏）。
    pub wallet_balance_usdt: Decimal,
    /// 全账户当前未实现盈亏合计（USDT）。
    pub unrealized_pnl_usdt: Decimal,
    /// 账户总净值（USDT，通常等于 `wallet_balance_usdt + unrealized_pnl_usdt`，用于单日回撤断路器）。
    pub total_equity_usdt: Decimal,
    /// 当前可用于开新仓或追加保证金的可用余额（USDT，用于 G3 门卫检查）。
    pub available_usdt: Decimal,
}

/// 单个活跃永续合约持仓及逐仓保证金风险详情（仅包含 `net_qty != 0` 的活跃持仓）。
#[derive(Debug, Clone, PartialEq)]
pub struct PerpPositionDetail {
    pub symbol: Symbol,
    /// 净持仓数量（合约 base 币单位，多头为正、空头为负；OKX/Gate 张数已在网关换算为币）。
    pub net_qty: Decimal,
    /// 开仓均价（原始合约报价口径）。
    pub entry_price: Decimal,
    /// 当前标记价格（原始合约报价口径）。
    pub mark_price: Decimal,
    /// 当前未实现盈亏（USDT）。
    pub unrealized_pnl_usdt: Decimal,
    /// 保证金模式（`Isolated` / `Cross`）。
    pub margin_mode: MarginMode,
    /// 当前表观杠杆倍数。
    pub leverage: Option<Decimal>,
    /// 逐仓模式下分配给该仓位的投入本金（USDT，**不含未实现盈亏**，如 Binance 取 `isolatedWallet`）；全仓为 `None`。
    pub isolated_margin_usdt: Option<Decimal>,
    /// 预估强平价格（无强平价或交易所返回 `<= 0` 时为 `None`）。
    pub liquidation_price: Option<Decimal>,
    /// 归一化维持保证金风险度（**越大越危险**：`0` 最安全，`>= 0.50` 触发 P0 预警，`>= 1.0` 强平；OKX 已在解析层取倒数 `1 / mgnRatio`）。
    pub margin_ratio: Option<Decimal>,
}

/// 永续合约账户管理、逐仓保证金与风险查询统一接口（独立于现货共用的 `OrderProvider`）。
#[async_trait]
pub trait PerpAccountProvider: Send + Sync {
    fn venue(&self) -> Venue;

    /// 查询 USDT 永续合约账户余额与总净值快照。
    async fn perp_account_balance(&self) -> anyhow::Result<PerpAccountBalance>;

    /// 批量查询当前所有非零活跃永续合约持仓及逐仓保证金/强平风险详情。
    async fn perp_positions(&self) -> anyhow::Result<Vec<PerpPositionDetail>>;

    /// 只读核验账户是否处于单向持仓模式（One-Way Mode）且未开启违规联合保证金。
    /// 核验不通过直接返回 `Err`，绝不擅自修改用户全局账户模式。
    async fn verify_one_way_mode(&self) -> anyhow::Result<()>;

    /// 开仓前准备单个合约：切换为逐仓模式（`Isolated`）并设定表观杠杆倍数（如 `2x`），幂等执行。
    async fn prepare_isolated_symbol(&self, symbol: &Symbol, leverage: u32) -> anyhow::Result<()>;

    /// 调节活跃逐仓仓位的保证金（USDT）：正数为追加保证金，负数为减少保证金。
    async fn adjust_isolated_margin(&self, symbol: &Symbol, amount_usdt: Decimal) -> anyhow::Result<()>;
}
