use async_trait::async_trait;
use rust_decimal::Decimal;

use crate::order::OrderProvider;
use crate::order::binance_futures::BinanceFuturesOrderProvider;
use crate::types::{Symbol, Venue};

use super::provider::{
    FundingFeeProvider, FundingIncomeRecord, PerpAccountBalance, PerpAccountProvider, PerpPositionDetail,
};

#[async_trait]
impl FundingFeeProvider for BinanceFuturesOrderProvider {
    fn venue(&self) -> Venue {
        OrderProvider::venue(self)
    }

    async fn funding_income(&self, symbol: &Symbol, start_time_ms: Option<u64>) -> anyhow::Result<Vec<FundingIncomeRecord>> {
        self.income_history(symbol, start_time_ms).await
    }
}

#[async_trait]
impl PerpAccountProvider for BinanceFuturesOrderProvider {
    fn venue(&self) -> Venue {
        OrderProvider::venue(self)
    }

    async fn perp_account_balance(&self) -> anyhow::Result<PerpAccountBalance> {
        self.account_balance().await
    }

    async fn perp_positions(&self) -> anyhow::Result<Vec<PerpPositionDetail>> {
        self.position_details().await
    }

    async fn verify_one_way_mode(&self) -> anyhow::Result<()> {
        self.verify_one_way_account_mode().await
    }

    async fn prepare_isolated_symbol(&self, symbol: &Symbol, leverage: u32) -> anyhow::Result<()> {
        BinanceFuturesOrderProvider::prepare_isolated_symbol(self, symbol, leverage).await
    }

    async fn adjust_isolated_margin(&self, symbol: &Symbol, amount_usdt: Decimal) -> anyhow::Result<()> {
        BinanceFuturesOrderProvider::adjust_isolated_margin(self, symbol, amount_usdt).await
    }
}
