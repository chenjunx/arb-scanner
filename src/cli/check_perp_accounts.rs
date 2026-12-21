//! `check-perp-accounts` 只读合约账户自检子命令：
//! 面向四家 USDT 永续合约交易所（`binance_futures` / `okx_futures` / `gate_futures` /
//! `bitget_futures`）做 100% 只读的实盘前准入核验：
//! 1. `verify_one_way_mode()`：单向持仓模式 & 联合保证金/跨币种保证金合规校验；
//! 2. `perp_account_balance()`：USDT 钱包余额、总净值、可用余额与未实现盈亏快照；
//! 3. `perp_positions()`：当前全部非零活跃持仓与逐仓保证金/强平风险度巡检。
//!
//! 绝不发起任何下单、撤单、模式切换、杠杆修改或保证金划转请求。

use std::sync::Arc;

use clap::Args;

use crate::accounting::{PerpAccountBalance, PerpAccountProvider, PerpPositionDetail};
use crate::exchange_info::ExchangeInfoProvider;
use crate::exchange_info::gate::GateExchangeInfoProvider;
use crate::exchange_info::okx::OkxExchangeInfoProvider;
use crate::net;
use crate::order::binance_futures::BinanceFuturesOrderProvider;
use crate::order::bitget_futures::BitgetFuturesOrderProvider;
use crate::order::contract_size::ContractSizeCache;
use crate::order::gate_futures::GateFuturesOrderProvider;
use crate::order::okx_futures::OkxFuturesOrderProvider;
use crate::order::types::MarginMode;
use crate::strategy::cross_funding::PerpExchange;
use crate::types::Venue;

#[derive(Args, Debug, Clone)]
pub struct CheckPerpAccountsArgs {
    /// 待核验的永续交易所列表（逗号分隔）：binance,okx,gate,bitget
    #[arg(long, default_value = "binance,okx,gate,bitget")]
    pub venues: String,

    /// 币安侧使用测试网（仅影响 binance_futures）
    #[arg(long)]
    pub testnet: bool,

    /// 严格模式：任一请求的交易所缺少 API Key 环境变量也视为失败并返回非零退出码
    #[arg(long)]
    pub strict: bool,

    /// 可选 HTTP/HTTPS 代理地址（未传时读取环境变量 HTTPS_PROXY / HTTP_PROXY）
    #[arg(long)]
    pub proxy: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum EnvReadiness {
    Ready,
    AllMissing(Vec<&'static str>),
    PartiallyMissing(Vec<&'static str>),
}

#[derive(Debug, Clone)]
enum VenueCheckOutcome {
    Checked {
        venue: Venue,
        mode_err: Option<String>,
        balance: Result<PerpAccountBalance, String>,
        positions: Result<Vec<PerpPositionDetail>, String>,
    },
    Skipped {
        venue: Venue,
        missing_vars: Vec<&'static str>,
    },
    InitFailed {
        venue: Venue,
        reason: String,
    },
}

fn parse_target_exchanges(raw: &str) -> anyhow::Result<Vec<PerpExchange>> {
    let mut out = Vec::new();
    for part in raw.split(',') {
        let token = part.trim();
        if token.is_empty() {
            continue;
        }
        let ex = match token.to_ascii_lowercase().as_str() {
            "binance" | "binance_futures" => PerpExchange::Binance,
            "okx" | "okx_futures" => PerpExchange::Okx,
            "gate" | "gate_futures" => PerpExchange::Gate,
            "bitget" | "bitget_futures" => PerpExchange::Bitget,
            other => anyhow::bail!(
                "unsupported perp venue '{other}': expected one of binance, okx, gate, bitget"
            ),
        };
        if !out.contains(&ex) {
            out.push(ex);
        }
    }
    if out.is_empty() {
        anyhow::bail!("--venues must specify at least one venue");
    }
    Ok(out)
}

fn required_env_vars(exchange: PerpExchange) -> &'static [&'static str] {
    match exchange {
        PerpExchange::Binance => &["BINANCE_API_KEY", "BINANCE_API_SECRET"],
        PerpExchange::Okx => &["OKX_API_KEY", "OKX_API_SECRET", "OKX_API_PASSPHRASE"],
        PerpExchange::Gate => &["GATE_API_KEY", "GATE_API_SECRET"],
        PerpExchange::Bitget => &["BITGET_API_KEY", "BITGET_API_SECRET", "BITGET_API_PASSPHRASE"],
    }
}

fn venue_for(exchange: PerpExchange) -> Venue {
    match exchange {
        PerpExchange::Binance => Venue::new("binance_futures"),
        PerpExchange::Okx => Venue::new("okx_futures"),
        PerpExchange::Gate => Venue::new("gate_futures"),
        PerpExchange::Bitget => Venue::new("bitget_futures"),
    }
}

fn classify_env_vars<F>(required: &[&'static str], mut lookup: F) -> EnvReadiness
where
    F: FnMut(&str) -> Option<String>,
{
    let mut missing = Vec::new();
    for &key in required {
        match lookup(key) {
            Some(v) if !v.trim().is_empty() => {}
            _ => missing.push(key),
        }
    }
    if missing.is_empty() {
        EnvReadiness::Ready
    } else if missing.len() == required.len() {
        EnvReadiness::AllMissing(missing)
    } else {
        EnvReadiness::PartiallyMissing(missing)
    }
}

fn build_account_provider(
    exchange: PerpExchange,
    testnet: bool,
    proxy: Option<&str>,
) -> anyhow::Result<Arc<dyn PerpAccountProvider>> {
    let venue = venue_for(exchange);
    match exchange {
        PerpExchange::Binance => Ok(Arc::new(BinanceFuturesOrderProvider::from_env(venue, testnet, proxy)?)),
        PerpExchange::Okx => {
            let info: Arc<dyn ExchangeInfoProvider> = Arc::new(OkxExchangeInfoProvider::new(venue.clone(), proxy)?);
            let sizes = Arc::new(ContractSizeCache::new(info));
            Ok(Arc::new(OkxFuturesOrderProvider::from_env(
                venue,
                MarginMode::Isolated,
                sizes,
                proxy,
            )?))
        }
        PerpExchange::Gate => {
            let info: Arc<dyn ExchangeInfoProvider> =
                Arc::new(GateExchangeInfoProvider::new_public(venue.clone(), proxy)?);
            let sizes = Arc::new(ContractSizeCache::new(info));
            Ok(Arc::new(GateFuturesOrderProvider::from_env(venue, sizes, proxy)?))
        }
        PerpExchange::Bitget => Ok(Arc::new(BitgetFuturesOrderProvider::from_env(
            venue,
            MarginMode::Isolated,
            proxy,
        )?)),
    }
}

async fn check_single_exchange(exchange: PerpExchange, testnet: bool, proxy: Option<&str>) -> VenueCheckOutcome {
    let venue = venue_for(exchange);
    let required = required_env_vars(exchange);
    match classify_env_vars(required, |k| std::env::var(k).ok()) {
        EnvReadiness::AllMissing(missing_vars) => {
            return VenueCheckOutcome::Skipped { venue, missing_vars };
        }
        EnvReadiness::PartiallyMissing(missing_vars) => {
            return VenueCheckOutcome::InitFailed {
                venue,
                reason: format!("incomplete API credentials in environment, missing: {}", missing_vars.join(", ")),
            };
        }
        EnvReadiness::Ready => {}
    }

    let provider = match build_account_provider(exchange, testnet, proxy) {
        Ok(p) => p,
        Err(err) => {
            return VenueCheckOutcome::InitFailed {
                venue,
                reason: format!("provider init error: {err:#}"),
            };
        }
    };

    let mode_err = provider
        .verify_one_way_mode()
        .await
        .err()
        .map(|e| format!("verify_one_way_mode: {e:#}"));
    let balance = provider
        .perp_account_balance()
        .await
        .map_err(|e| format!("perp_account_balance: {e:#}"));
    let positions = provider
        .perp_positions()
        .await
        .map_err(|e| format!("perp_positions: {e:#}"));

    VenueCheckOutcome::Checked {
        venue,
        mode_err,
        balance,
        positions,
    }
}

fn format_report_and_evaluate(outcomes: &[VenueCheckOutcome], strict: bool) -> (String, anyhow::Result<()>) {
    let mut lines = Vec::new();
    lines.push("=== Perp Account Pre-Flight Check (Rust CLI Read-Only) ===".to_string());

    let mut passed = 0usize;
    let mut skipped = 0usize;
    let mut failed = 0usize;

    for item in outcomes {
        match item {
            VenueCheckOutcome::Checked {
                venue,
                mode_err,
                balance,
                positions,
            } => {
                let mut errs = Vec::new();
                if let Some(e) = mode_err {
                    errs.push(e.clone());
                }
                if let Err(e) = balance {
                    errs.push(e.clone());
                }
                if let Err(e) = positions {
                    errs.push(e.clone());
                }

                let tag = if errs.is_empty() {
                    passed += 1;
                    "PASS"
                } else {
                    failed += 1;
                    "FAIL"
                };
                let mode_summary = if mode_err.is_none() { "one-way" } else { "NON-COMPLIANT" };
                let bal_summary = match balance {
                    Ok(b) => format!(
                        "equity={} USDT | wallet={} USDT | avail={} USDT | upnl={} USDT",
                        b.total_equity_usdt.normalize(),
                        b.wallet_balance_usdt.normalize(),
                        b.available_usdt.normalize(),
                        b.unrealized_pnl_usdt.normalize()
                    ),
                    Err(_) => "balance=ERROR".to_string(),
                };
                let pos_summary = match positions {
                    Ok(p) => format!("active_positions={}", p.len()),
                    Err(_) => "active_positions=ERROR".to_string(),
                };
                lines.push(format!(
                    "[{tag}] {venue:<16} | mode={mode_summary} | {bal_summary} | {pos_summary}"
                ));
                for err in &errs {
                    lines.push(format!("       !! {err}"));
                }
                if let Ok(pos_list) = positions {
                    for pos in pos_list {
                        let mode_str = match pos.margin_mode {
                            MarginMode::Isolated => "isolated",
                            MarginMode::Cross => "cross",
                        };
                        let lev = pos
                            .leverage
                            .map(|v| format!("{}x", v.normalize()))
                            .unwrap_or_else(|| "-".to_string());
                        let iso = pos
                            .isolated_margin_usdt
                            .map(|v| format!("{} USDT", v.normalize()))
                            .unwrap_or_else(|| "-".to_string());
                        let liq = pos
                            .liquidation_price
                            .map(|v| v.normalize().to_string())
                            .unwrap_or_else(|| "-".to_string());
                        let mr = pos
                            .margin_ratio
                            .map(|v| v.round_dp(4).normalize().to_string())
                            .unwrap_or_else(|| "-".to_string());
                        lines.push(format!(
                            "       -> {:<14} qty={} entry={} mark={} upnl={} mode={} lev={} iso_margin={} liq={} margin_ratio={}",
                            pos.symbol,
                            pos.net_qty.normalize(),
                            pos.entry_price.normalize(),
                            pos.mark_price.normalize(),
                            pos.unrealized_pnl_usdt.normalize(),
                            mode_str,
                            lev,
                            iso,
                            liq,
                            mr
                        ));
                    }
                }
            }
            VenueCheckOutcome::Skipped { venue, missing_vars } => {
                skipped += 1;
                lines.push(format!(
                    "[SKIP] {venue:<16} | credentials not configured ({})",
                    missing_vars.join(", ")
                ));
            }
            VenueCheckOutcome::InitFailed { venue, reason } => {
                failed += 1;
                lines.push(format!("[FAIL] {venue:<16} | {reason}"));
            }
        }
    }

    lines.push(format!("Summary: {passed} passed, {skipped} skipped, {failed} failed"));
    let report = lines.join("\n");

    let verdict = if failed > 0 {
        Err(anyhow::anyhow!(
            "perp account pre-flight check failed on {failed} venue(s)"
        ))
    } else if strict && skipped > 0 {
        Err(anyhow::anyhow!(
            "perp account pre-flight check skipped {skipped} venue(s) under --strict mode"
        ))
    } else {
        Ok(())
    };

    (report, verdict)
}

pub async fn run(args: CheckPerpAccountsArgs) -> anyhow::Result<()> {
    let exchanges = parse_target_exchanges(&args.venues)?;
    let proxy = args.proxy.clone().or_else(net::proxy_from_env);

    let mut outcomes = Vec::with_capacity(exchanges.len());
    for ex in exchanges {
        outcomes.push(check_single_exchange(ex, args.testnet, proxy.as_deref()).await);
    }

    let (report, verdict) = format_report_and_evaluate(&outcomes, args.strict);
    println!("{report}");
    verdict
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Symbol;
    use rust_decimal::Decimal;
    use std::collections::HashMap;

    #[test]
    fn parse_target_exchanges_normalizes_and_deduplicates() {
        let parsed = parse_target_exchanges("binance, OKX_FUTURES, gate, binance_futures").unwrap();
        assert_eq!(
            parsed,
            vec![PerpExchange::Binance, PerpExchange::Okx, PerpExchange::Gate]
        );
        assert!(parse_target_exchanges("unknown_venue").is_err());
        assert!(parse_target_exchanges(" , ").is_err());
    }

    #[test]
    fn classify_env_vars_distinguishes_all_missing_from_partial() {
        let req = required_env_vars(PerpExchange::Okx);
        let empty: HashMap<&str, String> = HashMap::new();
        assert_eq!(
            classify_env_vars(req, |k| empty.get(k).cloned()),
            EnvReadiness::AllMissing(vec!["OKX_API_KEY", "OKX_API_SECRET", "OKX_API_PASSPHRASE"])
        );

        let mut partial = HashMap::new();
        partial.insert("OKX_API_KEY", "k".to_string());
        assert_eq!(
            classify_env_vars(req, |k| partial.get(k).cloned()),
            EnvReadiness::PartiallyMissing(vec!["OKX_API_SECRET", "OKX_API_PASSPHRASE"])
        );

        partial.insert("OKX_API_SECRET", "s".to_string());
        partial.insert("OKX_API_PASSPHRASE", "p".to_string());
        assert_eq!(classify_env_vars(req, |k| partial.get(k).cloned()), EnvReadiness::Ready);
    }

    #[test]
    fn format_report_and_evaluate_respects_strict_and_failures() {
        let outcomes = vec![
            VenueCheckOutcome::Checked {
                venue: Venue::new("binance_futures"),
                mode_err: None,
                balance: Ok(PerpAccountBalance {
                    wallet_balance_usdt: Decimal::from(1000),
                    unrealized_pnl_usdt: Decimal::from(5),
                    total_equity_usdt: Decimal::from(1005),
                    available_usdt: Decimal::from(500),
                }),
                positions: Ok(vec![PerpPositionDetail {
                    symbol: Symbol::new("BTC", "USDT"),
                    net_qty: Decimal::new(1, 2),
                    entry_price: Decimal::from(50000),
                    mark_price: Decimal::from(50500),
                    unrealized_pnl_usdt: Decimal::from(5),
                    margin_mode: MarginMode::Isolated,
                    leverage: Some(Decimal::TWO),
                    isolated_margin_usdt: Some(Decimal::from(500)),
                    liquidation_price: None,
                    margin_ratio: Some(Decimal::new(5, 3)),
                }]),
            },
            VenueCheckOutcome::Skipped {
                venue: Venue::new("gate_futures"),
                missing_vars: vec!["GATE_API_KEY", "GATE_API_SECRET"],
            },
        ];

        let (report, non_strict_res) = format_report_and_evaluate(&outcomes, false);
        assert!(non_strict_res.is_ok());
        assert!(report.contains("[PASS] binance_futures"));
        assert!(report.contains("[SKIP] gate_futures"));
        assert!(report.contains("BTC/USDT"));

        let (_, strict_res) = format_report_and_evaluate(&outcomes, true);
        assert!(strict_res.is_err());

        let mut with_fail = outcomes;
        with_fail.push(VenueCheckOutcome::Checked {
            venue: Venue::new("okx_futures"),
            mode_err: Some("verify_one_way_mode: posMode is long_short_mode".to_string()),
            balance: Ok(PerpAccountBalance {
                wallet_balance_usdt: Decimal::from(200),
                unrealized_pnl_usdt: Decimal::ZERO,
                total_equity_usdt: Decimal::from(200),
                available_usdt: Decimal::from(200),
            }),
            positions: Ok(Vec::new()),
        });
        let (fail_report, fail_res) = format_report_and_evaluate(&with_fail, false);
        assert!(fail_res.is_err());
        assert!(fail_report.contains("[FAIL] okx_futures"));
        assert!(fail_report.contains("equity=200 USDT"));
    }
}
