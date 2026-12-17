pub mod binance;
pub mod binance_futures;
pub mod bitget_futures;
pub mod contract_size;
pub mod gate;
pub mod gate_futures;
pub mod kraken;
pub mod okx_futures;
pub mod types;

use async_trait::async_trait;
use rust_decimal::Decimal;

use crate::types::{Symbol, Venue};
use types::{LimitIocOrderRequest, LimitOrderRequest, MarketOrderRequest, OrderResult, OrderStatus};

/// 下单请求可能已经到达交易所、但没拿到明确结果(响应前连接断开、交易所自己
/// 报"结果未知"等)。和交易所明确拒单区分开：这种情况订单在交易所上可能存活，
/// 不能当成被拒处理。
#[derive(Debug)]
pub struct OrderOutcomeUnknown(pub String);

impl std::fmt::Display for OrderOutcomeUnknown {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "order outcome unknown: {}", self.0)
    }
}

impl std::error::Error for OrderOutcomeUnknown {}

/// 下单报错时订单是否可能已经存在于交易所：错误链里有 [`OrderOutcomeUnknown`]，
/// 或者有 `reqwest::Error`(HTTP 请求发送/读响应失败，包括超时——请求可能已经
/// 被交易所受理)。其余错误都是拿到了交易所的明确拒绝或者请求根本没发出去。
pub fn order_outcome_unknown(err: &anyhow::Error) -> bool {
    err.chain().any(|e| e.is::<OrderOutcomeUnknown>() || e.is::<reqwest::Error>())
}

/// 下单(执行层)扩展点：每个交易所实现市价单提交逻辑。这是按需调用的请求/响应
/// 接口，和 `wallet::WalletProvider` 一样不接入 engine 主循环，供需要真实下单
/// 的场景按需调用。
#[async_trait]
pub trait OrderProvider: Send + Sync {
    fn venue(&self) -> Venue;

    /// 交易所具体的市价单提交调用。只应由 `place_market_order` 的默认实现在
    /// 校验通过后调用，各交易所实现不需要重复做数量精度/最小量校验——精度
    /// 转换是调用方(如 `execution`、以后的自动策略)通过
    /// `exchange_info::PrecisionCache` 提前算好的，这一层只信任传进来的数量。
    /// `req.amount` 为 `OrderAmount::Quote` 时，不支持按计价币金额下单的交易所
    /// 应直接报错，见 `OrderAmount` 说明。
    async fn place_market_order_raw(&self, req: &MarketOrderRequest) -> anyhow::Result<OrderResult>;

    /// 市价单提交统一入口：只校验下单量为正，数量精度/最小下单量由调用方
    /// 负责(见 `exchange_info::PrecisionCache`)。`dry_run=true` 时校验通过后
    /// 直接返回、不发起真实下单请求。
    async fn place_market_order(&self, req: MarketOrderRequest) -> anyhow::Result<OrderResult> {
        if req.amount.value() <= Decimal::ZERO {
            anyhow::bail!("order amount must be positive, got {}", req.amount.value());
        }
        if req.dry_run {
            log::info!("order place dry_run passed venue={} req={:?}", self.venue(), req);
            return Ok(OrderResult {
                order_id: "dry-run".to_string(),
                status: OrderStatus::New,
                filled_qty: Decimal::ZERO,
                avg_price: None,
                fee: None,
                fee_asset: None,
            });
        }
        self.place_market_order_raw(&req).await
    }

    /// 交易所具体的限价 IOC 单提交调用。只应由 `place_limit_ioc_order` 的默认
    /// 实现在校验通过后调用。默认实现直接报错——和 `query_order`/
    /// `quote_usdt_price` 的默认-报错约定一致，交易所没有实现这个方法时不需要
    /// 改动，调用方按失败处理。
    async fn place_limit_ioc_order_raw(&self, _req: &LimitIocOrderRequest) -> anyhow::Result<OrderResult> {
        anyhow::bail!("place_limit_ioc_order not supported for venue {}", self.venue())
    }

    /// 限价 IOC 单提交统一入口：校验数量、价格均为正，精度由调用方负责(同
    /// `place_market_order`)。`dry_run=true` 时校验通过后直接返回、不发起真实
    /// 下单请求。
    async fn place_limit_ioc_order(&self, req: LimitIocOrderRequest) -> anyhow::Result<OrderResult> {
        if req.quantity <= Decimal::ZERO {
            anyhow::bail!("order quantity must be positive, got {}", req.quantity);
        }
        if req.price <= Decimal::ZERO {
            anyhow::bail!("order price must be positive, got {}", req.price);
        }
        if req.dry_run {
            log::info!("limit ioc order place dry_run passed venue={} req={:?}", self.venue(), req);
            return Ok(OrderResult {
                order_id: "dry-run".to_string(),
                status: OrderStatus::New,
                filled_qty: Decimal::ZERO,
                avg_price: None,
                fee: None,
                fee_asset: None,
            });
        }
        self.place_limit_ioc_order_raw(&req).await
    }

    /// 交易所具体的普通限价 (GTC) 单提交调用。只应由 `place_limit_order` 的
    /// 默认实现在校验通过后调用。默认实现直接报错，约定同
    /// `place_limit_ioc_order_raw`。
    async fn place_limit_order_raw(&self, _req: &LimitOrderRequest) -> anyhow::Result<OrderResult> {
        anyhow::bail!("place_limit_order not supported for venue {}", self.venue())
    }

    /// 普通限价 (GTC) 单提交统一入口：校验数量、价格均为正，精度由调用方
    /// 负责(同 `place_market_order`)。`dry_run=true` 时校验通过后直接返回、
    /// 不发起真实下单请求。
    async fn place_limit_order(&self, req: LimitOrderRequest) -> anyhow::Result<OrderResult> {
        if req.quantity <= Decimal::ZERO {
            anyhow::bail!("order quantity must be positive, got {}", req.quantity);
        }
        if req.price <= Decimal::ZERO {
            anyhow::bail!("order price must be positive, got {}", req.price);
        }
        if req.dry_run {
            log::info!("limit order place dry_run passed venue={} req={:?}", self.venue(), req);
            return Ok(OrderResult {
                order_id: "dry-run".to_string(),
                status: OrderStatus::New,
                filled_qty: Decimal::ZERO,
                avg_price: None,
                fee: None,
                fee_asset: None,
            });
        }
        self.place_limit_order_raw(&req).await
    }

    /// 撤销一笔尚未完全成交的挂单(目前只服务于普通限价 GTC 单；限价 IOC 单
    /// 立即成交或失效，没有可撤销的窗口)。只表示"撤单指令本身被交易所接受"，
    /// 不携带撤单那一刻的成交状态——真正的终态(`Cancelled`/`Filled`)仍然只
    /// 信任交易所私有 WS 的后续推送，见 `OrderManager::handle_exchange_update`。
    /// 默认实现是报错，交易所没有实现撤单时不需要改动。
    async fn cancel_order(&self, _symbol: &Symbol, _exchange_order_id: &str) -> anyhow::Result<()> {
        anyhow::bail!("cancel_order not supported for venue {}", self.venue())
    }

    /// 按交易所自己的订单号回查一笔订单当前的状态/成交量/均价，用于
    /// `wait_for_fill` 在私有 WS 迟迟没有推送确认时的 REST 兜底核对
    /// (见 `execution::wait_for_fill`)——只在这一条防御路径上使用，正常
    /// 成交确认仍然只信任 WS，不改变 `place_market_order_raw` 的既有约定。
    /// 默认实现是报错，交易所没有对应查询接口(如 Kraken `AddOrder` 之外
    /// 没有实现)时不需要改动。
    async fn query_order(&self, _symbol: &Symbol, _exchange_order_id: &str) -> anyhow::Result<OrderResult> {
        anyhow::bail!("query_order not supported for venue {}", self.venue())
    }

    /// 查询 `asset` 相对 USDT(或等值稳定币)的现价，用于把非 base/quote 币种
    /// (如 Binance 现货的 BNB、Kraken 的 KFEE)支付的手续费换算成 USDT 计价。
    /// 只在 `pricing::FeeUsdtConverter::query_async` 里按需调用，是公开行情
    /// 查询，不需要签名。默认实现是报错，交易所没有合适的报价对时不需要改动，
    /// 由调用方按失败处理。
    async fn quote_usdt_price(&self, _asset: &str) -> anyhow::Result<Decimal> {
        anyhow::bail!("quote_usdt_price not supported for venue {}", self.venue())
    }

    /// 查询某个永续合约当前的净持仓(单向持仓模式)，多头为正、空头为负、
    /// 无持仓为 0。单位是合约 base 单位(和交易所界面显示的持仓数量一致；
    /// Gate/OKX 的张数由网关换算好)。账户不是单向持仓模式时报错——下单都不带持仓方向参数，
    /// 双向持仓下会被交易所拒单，调用方靠这里提前拦住。默认实现是报错，
    /// 现货交易所不需要实现。
    async fn perp_position(&self, symbol: &Symbol) -> anyhow::Result<Decimal> {
        anyhow::bail!("perp_position not supported for venue {} ({symbol})", self.venue())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    use crate::types::Symbol;
    use types::{OrderAmount, OrderSide};

    /// 测试替身:记录 place_market_order_raw 被真正调用(即走过 dry_run 之外
    /// 分支)的次数,用来验证默认方法的护栏逻辑,不依赖任何真实交易所实现。
    /// `supports_quote=false` 时对 `OrderAmount::Quote` 报错,用来验证"不支持
    /// 按计价币下单"的交易所该怎么接入这套 trait。
    struct FakeProvider {
        raw_calls: Arc<AtomicUsize>,
        limit_raw_calls: Arc<AtomicUsize>,
        limit_gtc_raw_calls: Arc<AtomicUsize>,
        cancel_calls: Arc<AtomicUsize>,
        supports_quote: bool,
    }

    #[async_trait]
    impl OrderProvider for FakeProvider {
        fn venue(&self) -> Venue {
            Venue::new("fake")
        }

        async fn place_market_order_raw(&self, req: &MarketOrderRequest) -> anyhow::Result<OrderResult> {
            match req.amount {
                OrderAmount::Base(quantity) => {
                    self.raw_calls.fetch_add(1, Ordering::SeqCst);
                    Ok(OrderResult {
                        order_id: format!("real-{}", req.symbol),
                        status: OrderStatus::Filled,
                        filled_qty: quantity,
                        avg_price: Some(Decimal::ONE),
                        fee: None,
                        fee_asset: None,
                    })
                }
                OrderAmount::Quote(quote_amount) => {
                    if !self.supports_quote {
                        anyhow::bail!("{} does not support quote-amount market orders", self.venue());
                    }
                    self.raw_calls.fetch_add(1, Ordering::SeqCst);
                    Ok(OrderResult {
                        order_id: format!("real-quote-{}", req.symbol),
                        status: OrderStatus::Filled,
                        filled_qty: quote_amount / Decimal::new(2, 0),
                        avg_price: Some(Decimal::new(2, 0)),
                        fee: None,
                        fee_asset: None,
                    })
                }
            }
        }

        async fn place_limit_ioc_order_raw(&self, req: &LimitIocOrderRequest) -> anyhow::Result<OrderResult> {
            self.limit_raw_calls.fetch_add(1, Ordering::SeqCst);
            Ok(OrderResult {
                order_id: format!("real-limit-{}", req.symbol),
                status: OrderStatus::Filled,
                filled_qty: req.quantity,
                avg_price: Some(req.price),
                fee: None,
                fee_asset: None,
            })
        }

        async fn place_limit_order_raw(&self, req: &LimitOrderRequest) -> anyhow::Result<OrderResult> {
            self.limit_gtc_raw_calls.fetch_add(1, Ordering::SeqCst);
            Ok(OrderResult {
                order_id: format!("real-limit-gtc-{}", req.symbol),
                status: OrderStatus::New,
                filled_qty: Decimal::ZERO,
                avg_price: None,
                fee: None,
                fee_asset: None,
            })
        }

        async fn cancel_order(&self, _symbol: &Symbol, _exchange_order_id: &str) -> anyhow::Result<()> {
            self.cancel_calls.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    fn request(amount: OrderAmount, dry_run: bool) -> MarketOrderRequest {
        MarketOrderRequest {
            symbol: Symbol::new("BTC", "USDT"),
            side: OrderSide::Buy,
            amount,
            client_order_id: None,
            reduce_only: false,
            dry_run,
        }
    }

    fn limit_request(quantity: Decimal, price: Decimal, dry_run: bool) -> LimitIocOrderRequest {
        LimitIocOrderRequest {
            symbol: Symbol::new("BTC", "USDT"),
            side: OrderSide::Buy,
            quantity,
            price,
            client_order_id: None,
            reduce_only: false,
            dry_run,
        }
    }

    fn limit_gtc_request(quantity: Decimal, price: Decimal, dry_run: bool) -> LimitOrderRequest {
        LimitOrderRequest {
            symbol: Symbol::new("BTC", "USDT"),
            side: OrderSide::Buy,
            quantity,
            price,
            post_only: false,
            reduce_only: false,
            client_order_id: None,
            dry_run,
        }
    }

    fn provider(
        supports_quote: bool,
    ) -> (FakeProvider, Arc<AtomicUsize>, Arc<AtomicUsize>, Arc<AtomicUsize>, Arc<AtomicUsize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        let limit_calls = Arc::new(AtomicUsize::new(0));
        let limit_gtc_calls = Arc::new(AtomicUsize::new(0));
        let cancel_calls = Arc::new(AtomicUsize::new(0));
        let provider = FakeProvider {
            raw_calls: calls.clone(),
            limit_raw_calls: limit_calls.clone(),
            limit_gtc_raw_calls: limit_gtc_calls.clone(),
            cancel_calls: cancel_calls.clone(),
            supports_quote,
        };
        (provider, calls, limit_calls, limit_gtc_calls, cancel_calls)
    }

    #[tokio::test]
    async fn rejects_non_positive_quantity() {
        let (provider, calls, _limit_calls, _gtc_calls, _cancel_calls) = provider(false);
        let err = provider
            .place_market_order(request(OrderAmount::Base(Decimal::ZERO), false))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("must be positive"));
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn dry_run_short_circuits_before_raw_call() {
        let (provider, calls, _limit_calls, _gtc_calls, _cancel_calls) = provider(false);
        let result = provider
            .place_market_order(request(OrderAmount::Base(Decimal::new(1, 2)), true)) // 0.01
            .await
            .unwrap();
        assert_eq!(result.order_id, "dry-run");
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn valid_request_calls_place_market_order_raw_once() {
        let (provider, calls, _limit_calls, _gtc_calls, _cancel_calls) = provider(false);
        let result = provider
            .place_market_order(request(OrderAmount::Base(Decimal::new(1, 2)), false)) // 0.01
            .await
            .unwrap();
        assert_eq!(result.order_id, "real-BTC/USDT");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn quote_order_rejects_non_positive_amount() {
        let (provider, calls, _limit_calls, _gtc_calls, _cancel_calls) = provider(true);
        let err = provider
            .place_market_order(request(OrderAmount::Quote(Decimal::ZERO), false))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("must be positive"));
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn quote_order_dry_run_short_circuits_before_raw_call() {
        let (provider, calls, _limit_calls, _gtc_calls, _cancel_calls) = provider(true);
        let result = provider
            .place_market_order(request(OrderAmount::Quote(Decimal::new(100, 0)), true))
            .await
            .unwrap();
        assert_eq!(result.order_id, "dry-run");
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn quote_order_unsupported_venue_errors() {
        let (provider, calls, _limit_calls, _gtc_calls, _cancel_calls) = provider(false);
        let err = provider
            .place_market_order(request(OrderAmount::Quote(Decimal::new(100, 0)), false))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("does not support quote-amount market orders"));
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn quote_order_valid_request_calls_raw_once() {
        let (provider, calls, _limit_calls, _gtc_calls, _cancel_calls) = provider(true);
        let result = provider
            .place_market_order(request(OrderAmount::Quote(Decimal::new(100, 0)), false))
            .await
            .unwrap();
        assert_eq!(result.order_id, "real-quote-BTC/USDT");
        assert_eq!(result.filled_qty, Decimal::new(50, 0));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn limit_ioc_rejects_non_positive_quantity() {
        let (provider, _calls, limit_calls, _gtc_calls, _cancel_calls) = provider(false);
        let err = provider
            .place_limit_ioc_order(limit_request(Decimal::ZERO, Decimal::new(100, 0), false))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("must be positive"));
        assert_eq!(limit_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn limit_ioc_rejects_non_positive_price() {
        let (provider, _calls, limit_calls, _gtc_calls, _cancel_calls) = provider(false);
        let err = provider
            .place_limit_ioc_order(limit_request(Decimal::new(1, 2), Decimal::ZERO, false)) // 0.01
            .await
            .unwrap_err();
        assert!(err.to_string().contains("must be positive"));
        assert_eq!(limit_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn limit_ioc_dry_run_short_circuits_before_raw_call() {
        let (provider, _calls, limit_calls, _gtc_calls, _cancel_calls) = provider(false);
        let result = provider
            .place_limit_ioc_order(limit_request(Decimal::new(1, 2), Decimal::new(100, 0), true)) // 0.01
            .await
            .unwrap();
        assert_eq!(result.order_id, "dry-run");
        assert_eq!(limit_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn limit_ioc_valid_request_calls_raw_once() {
        let (provider, _calls, limit_calls, _gtc_calls, _cancel_calls) = provider(false);
        let result = provider
            .place_limit_ioc_order(limit_request(Decimal::new(1, 2), Decimal::new(100, 0), false)) // 0.01
            .await
            .unwrap();
        assert_eq!(result.order_id, "real-limit-BTC/USDT");
        assert_eq!(limit_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn limit_gtc_rejects_non_positive_quantity() {
        let (provider, _calls, _limit_calls, gtc_calls, _cancel_calls) = provider(false);
        let err = provider
            .place_limit_order(limit_gtc_request(Decimal::ZERO, Decimal::new(100, 0), false))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("must be positive"));
        assert_eq!(gtc_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn limit_gtc_rejects_non_positive_price() {
        let (provider, _calls, _limit_calls, gtc_calls, _cancel_calls) = provider(false);
        let err = provider
            .place_limit_order(limit_gtc_request(Decimal::new(1, 2), Decimal::ZERO, false)) // 0.01
            .await
            .unwrap_err();
        assert!(err.to_string().contains("must be positive"));
        assert_eq!(gtc_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn limit_gtc_dry_run_short_circuits_before_raw_call() {
        let (provider, _calls, _limit_calls, gtc_calls, _cancel_calls) = provider(false);
        let result = provider
            .place_limit_order(limit_gtc_request(Decimal::new(1, 2), Decimal::new(100, 0), true)) // 0.01
            .await
            .unwrap();
        assert_eq!(result.order_id, "dry-run");
        assert_eq!(gtc_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn limit_gtc_valid_request_calls_raw_once() {
        let (provider, _calls, _limit_calls, gtc_calls, _cancel_calls) = provider(false);
        let result = provider
            .place_limit_order(limit_gtc_request(Decimal::new(1, 2), Decimal::new(100, 0), false)) // 0.01
            .await
            .unwrap();
        assert_eq!(result.order_id, "real-limit-gtc-BTC/USDT");
        assert_eq!(gtc_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn cancel_order_default_impl_errors_for_unsupported_venue() {
        struct NoCancelProvider;
        #[async_trait]
        impl OrderProvider for NoCancelProvider {
            fn venue(&self) -> Venue {
                Venue::new("no-cancel")
            }

            async fn place_market_order_raw(&self, _req: &MarketOrderRequest) -> anyhow::Result<OrderResult> {
                unimplemented!()
            }
        }

        let err = NoCancelProvider
            .cancel_order(&Symbol::new("BTC", "USDT"), "123")
            .await
            .unwrap_err();
        assert!(err.to_string().contains("cancel_order not supported"));
    }

    #[tokio::test]
    async fn cancel_order_calls_provider_once() {
        let (provider, _calls, _limit_calls, _gtc_calls, cancel_calls) = provider(false);
        provider.cancel_order(&Symbol::new("BTC", "USDT"), "123").await.unwrap();
        assert_eq!(cancel_calls.load(Ordering::SeqCst), 1);
    }
}
