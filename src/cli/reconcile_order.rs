//! `reconcile-order` 子命令：一次性核对/修正卡在非终态(通常是 `New` 或 `PartiallyFilled`)
//! 的历史订单。支持 `binance_spot`、`gate_spot` 及四家永续合约场所
//! （`binance_futures` / `okx_futures` / `gate_futures` / `bitget_futures`）。
//!
//! 默认只读：从 Redis 读订单 -> 按 exchange_order_id 查交易所 REST -> 打印
//! 结果，不落库。确认输出和交易所后台一致后，加 `--confirm` 重新执行一次
//! 才会真正调用 `OrderManager::apply_reconciled_result` 写回 Redis——这是修改生产数据的一步，
//! 刻意要求分两次执行、不给默认写权限。

use std::sync::Arc;

use anyhow::Context;
use clap::Args;
use dashmap::DashMap;
use log::info;

use crate::exchange_info::ExchangeInfoProvider;
use crate::exchange_info::gate::GateExchangeInfoProvider;
use crate::exchange_info::okx::OkxExchangeInfoProvider;
use crate::net;
use crate::order::OrderProvider;
use crate::order::binance::BinanceOrderProvider;
use crate::order::binance_futures::BinanceFuturesOrderProvider;
use crate::order::bitget_futures::BitgetFuturesOrderProvider;
use crate::order::contract_size::ContractSizeCache;
use crate::order::gate::GateOrderProvider;
use crate::order::gate_futures::GateFuturesOrderProvider;
use crate::order::okx_futures::OkxFuturesOrderProvider;
use crate::order::types::MarginMode;
use crate::order_manager::types::OrderId;
use crate::order_manager::{OrderManager, OrderStore, RedisOrderStore};
use crate::topic::TopicBus;
use crate::types::Venue;

use super::wiring;

#[derive(Args, Debug)]
pub struct ReconcileOrderArgs {
    /// 要核对的订单号，如 ORD-...
    #[arg(long)]
    pub order_id: String,

    /// 手工指定交易所订单号(币安后台查到的 orderId)：Redis 里的订单丢了
    /// exchange_order_id(下单回执没落库)时用；Redis 里已有时以这里为准
    #[arg(long)]
    pub exchange_order_id: Option<String>,

    /// 使用币安测试网
    #[arg(long)]
    pub testnet: bool,

    /// 把 REST 查到的结果真正写回 Redis(默认只读打印)
    #[arg(long)]
    pub confirm: bool,
}

pub async fn run(args: ReconcileOrderArgs) -> anyhow::Result<()> {
    let ReconcileOrderArgs { order_id, exchange_order_id: exchange_order_id_override, testnet, confirm } = args;
    let order_id = OrderId::new(order_id);

    let redis_url = wiring::redis_url();
    info!("reconcile-order: connecting to redis at {redis_url}");
    let order_store = Arc::new(RedisOrderStore::new(&redis_url).context("failed to connect RedisOrderStore to redis")?);
    let bus = Arc::new(TopicBus::new());
    let (position_manager, _portfolio_manager) = wiring::build_portfolio_stack(&redis_url, Arc::new(DashMap::new()))?;

    let order = order_store
        .get(&order_id)
        .with_context(|| format!("order {order_id} not found in redis"))?;
    let trade = order
        .request
        .as_trade()
        .with_context(|| format!("order {order_id} 是划转单而非交易单，reconcile-order 不适用"))?;

    info!(
        "reconcile-order: 从 Redis 读到订单 venue={} symbol={} status={:?} filled_qty={} avg_price={:?} exchange_order_id={:?}",
        trade.venue, trade.symbol, order.status, order.filled_qty, order.avg_price, order.exchange_order_id
    );

    let exchange_order_id = exchange_order_id_override
        .or_else(|| order.exchange_order_id.clone())
        .with_context(|| format!("order {order_id} 没有 exchange_order_id，请用 --exchange-order-id 手工指定"))?;

    let proxy = net::proxy_from_env();
    let provider = build_reconcile_provider(&trade.venue, testnet, proxy.as_deref())?;

    let result = provider
        .query_order(&trade.symbol, &exchange_order_id)
        .await
        .with_context(|| format!("REST query_order 失败 (exchange_order_id={exchange_order_id})"))?;

    info!(
        "reconcile-order: REST 查询结果 status={:?} filled_qty={} avg_price={:?} fee={:?} fee_asset={:?}",
        result.status, result.filled_qty, result.avg_price, result.fee, result.fee_asset
    );
    println!("REST query_order result: {result:#?}");

    if !confirm {
        println!(
            "只读模式(默认)：以上是 REST 查到的结果，尚未写入 Redis。确认和交易所后台一致后，加 --confirm 重新执行以落库。"
        );
        return Ok(());
    }

    info!("reconcile-order: --confirm 已指定，写入 apply_reconciled_result 落库");

    let order_manager = Arc::new(OrderManager::new(bus.clone(), position_manager, order_store, None));

    order_manager.seed_order(order.clone());
    order_manager
        .apply_reconciled_result(&order, &exchange_order_id, result)
        .await;

    let final_order = order_manager.get_order(&order_id);
    println!("落库后订单状态: {final_order:#?}");

    Ok(())
}

fn build_reconcile_provider(venue: &Venue, testnet: bool, proxy: Option<&str>) -> anyhow::Result<Arc<dyn OrderProvider>> {
    Ok(match venue.as_str() {
        "binance_spot" => Arc::new(BinanceOrderProvider::from_env(venue.clone(), testnet, proxy)?),
        "binance_futures" => Arc::new(BinanceFuturesOrderProvider::from_env(venue.clone(), testnet, proxy)?),
        "gate_spot" => Arc::new(GateOrderProvider::from_env(venue.clone(), proxy)?),
        "gate_futures" => {
            let info: Arc<dyn ExchangeInfoProvider> = Arc::new(GateExchangeInfoProvider::from_env(venue.clone(), proxy)?);
            Arc::new(GateFuturesOrderProvider::from_env(
                venue.clone(),
                Arc::new(ContractSizeCache::new(info)),
                proxy,
            )?)
        }
        "okx_futures" => {
            let info: Arc<dyn ExchangeInfoProvider> = Arc::new(OkxExchangeInfoProvider::new(venue.clone(), proxy)?);
            Arc::new(OkxFuturesOrderProvider::from_env(
                venue.clone(),
                MarginMode::Cross,
                Arc::new(ContractSizeCache::new(info)),
                proxy,
            )?)
        }
        "bitget_futures" => Arc::new(BitgetFuturesOrderProvider::from_env(
            venue.clone(),
            MarginMode::Cross,
            proxy,
        )?),
        other => anyhow::bail!(
            "reconcile-order: venue {other} 不支持 REST 核对(支持 binance_spot / gate_spot / binance_futures / okx_futures / gate_futures / bitget_futures)"
        ),
    })
}
