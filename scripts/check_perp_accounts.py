#!/usr/bin/env python3
"""
四家 USDT 永续合约交易所只读账户准入与账单基建自检脚本（Python PyO3 链路）。

通过 `arb_scanner.EngineRunner(live=False)`（零 WS 订阅、零 Redis 连接、写操作安全锁开启）
对已配置 API Key 的永续交易所依次执行 100% 只读校验：
1. 写操作安全锁核验：在加载真实 API Key 的情况下确认 `prepare_isolated_symbol` / `adjust_isolated_margin` 被 `live=False` 硬性拦截；
2. `ctx.verify_one_way_mode(venue)`：核验单向持仓模式与联合保证金合规性；
3. `ctx.perp_account_balance(venue)`：读取 USDT 钱包余额、总净值、可用余额与未实现盈亏；
4. `ctx.perp_positions(venue)`：巡检当前所有非零活跃持仓与逐仓保证金/强平风险度；
5. `ctx.funding_income(venue, symbol, start_ms)`：验证四所签名资金费账单 REST 接口鉴权与解析。

用法示例：
  python scripts/check_perp_accounts.py
  python scripts/check_perp_accounts.py --venues binance,okx --strict
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass, field
from decimal import Decimal
import os
import sys
from typing import Optional

import arb_scanner as arb

REQUIRED_ENV_VARS: dict[str, tuple[str, ...]] = {
    "binance_futures": ("BINANCE_API_KEY", "BINANCE_API_SECRET"),
    "okx_futures": ("OKX_API_KEY", "OKX_API_SECRET", "OKX_API_PASSPHRASE"),
    "gate_futures": ("GATE_API_KEY", "GATE_API_SECRET"),
    "bitget_futures": ("BITGET_API_KEY", "BITGET_API_SECRET", "BITGET_API_PASSPHRASE"),
}


@dataclass
class VenueCheckResult:
    venue: str
    status: str  # "PASS" | "SKIP" | "FAIL"
    reason: str = ""
    write_lock_ok: bool = False
    one_way_ok: bool = False
    balance: Optional[arb.PyPerpAccountBalance] = None
    positions: Optional[list[arb.PyPerpPosition]] = None
    funding_probe_symbol: str = "BTC/USDT"
    funding_records: Optional[list[arb.PyFundingIncome]] = None
    errors: list[str] = field(default_factory=list)


def parse_venues(raw: str) -> list[str]:
    venues: list[str] = []
    for part in raw.split(","):
        token = part.strip()
        if not token:
            continue
        norm = arb.normalize_perp_venue(token)
        if norm not in venues:
            venues.append(norm)
    if not venues:
        raise ValueError("--venues must specify at least one venue")
    return venues


def classify_env(venue: str) -> tuple[str, list[str]]:
    required = REQUIRED_ENV_VARS[venue]
    missing = [k for k in required if not os.environ.get(k, "").strip()]
    if not missing:
        return "READY", []
    if len(missing) == len(required):
        return "ALL_MISSING", missing
    return "PARTIAL_MISSING", missing


class _ReadOnlyPreFlightStrategy:
    name = "perp_account_preflight_check"

    def __init__(self, target_venues: list[str], funding_symbol: str, funding_lookback_hours: int) -> None:
        self.target_venues = target_venues
        self.funding_symbol = funding_symbol
        self.funding_lookback_hours = funding_lookback_hours
        self.results: dict[str, VenueCheckResult] = {}

    def init(self, ctx: arb.StrategyContext) -> None:
        assert ctx.is_live is False, "pre-flight check must always run with EngineRunner(live=False)"
        start_ms = max(0, ctx.now_ms() - self.funding_lookback_hours * 3600 * 1000)

        for venue in self.target_venues:
            errs: list[str] = []
            write_lock_ok = True

            # 1) 验证带真实 Key 时 EngineRunner(live=False) 写操作安全锁必须生效
            try:
                ctx.prepare_isolated_symbol(venue, "BTC/USDT", 2)
                write_lock_ok = False
                errs.append("SAFETY LOCK BROKEN: prepare_isolated_symbol did not raise RuntimeError in live=False")
            except RuntimeError as exc:
                if "disabled when EngineRunner(live=False)" not in str(exc):
                    write_lock_ok = False
                    errs.append(f"unexpected error from prepare_isolated_symbol lock: {exc}")

            try:
                ctx.adjust_isolated_margin(venue, "BTC/USDT", "1")
                write_lock_ok = False
                errs.append("SAFETY LOCK BROKEN: adjust_isolated_margin did not raise RuntimeError in live=False")
            except RuntimeError as exc:
                if "disabled when EngineRunner(live=False)" not in str(exc):
                    write_lock_ok = False
                    errs.append(f"unexpected error from adjust_isolated_margin lock: {exc}")

            # 2) 只读核验单向持仓与联合保证金合规性（失败也不中断后续余额/持仓/账单探测）
            one_way_ok = False
            try:
                ctx.verify_one_way_mode(venue)
                one_way_ok = True
            except Exception as exc:  # noqa: BLE001
                errs.append(f"verify_one_way_mode: {exc}")

            # 3) 只读查询 USDT 账户净值快照
            bal: Optional[arb.PyPerpAccountBalance] = None
            try:
                bal = ctx.perp_account_balance(venue)
            except Exception as exc:  # noqa: BLE001
                errs.append(f"perp_account_balance: {exc}")

            # 4) 只读批量查询当前非零活跃持仓与逐仓风险详情
            positions: Optional[list[arb.PyPerpPosition]] = None
            try:
                positions = ctx.perp_positions(venue)
            except Exception as exc:  # noqa: BLE001
                errs.append(f"perp_positions: {exc}")

            # 5) 只读验证签名真实资金费账单接口（优先探测当前活跃持仓币种，无持仓则探测 BTC/USDT）
            probe_sym = positions[0].symbol if positions else self.funding_symbol
            funding_records: Optional[list[arb.PyFundingIncome]] = None
            try:
                funding_records = ctx.funding_income(venue, probe_sym, start_ms=start_ms)
            except Exception as exc:  # noqa: BLE001
                errs.append(f"funding_income({probe_sym}): {exc}")

            self.results[venue] = VenueCheckResult(
                venue=venue,
                status="PASS" if not errs else "FAIL",
                write_lock_ok=write_lock_ok,
                one_way_ok=one_way_ok,
                balance=bal,
                positions=positions,
                funding_probe_symbol=probe_sym,
                funding_records=funding_records,
                errors=errs,
            )

        ctx.request_stop()


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Read-only pre-flight account & funding-bill check for Binance/OKX/Gate/Bitget USDT perpetuals."
    )
    parser.add_argument(
        "--venues",
        default="binance,okx,gate,bitget",
        help="Comma-separated perp venues to check (default: binance,okx,gate,bitget)",
    )
    parser.add_argument(
        "--testnet",
        action="store_true",
        help="Use testnet on Binance futures",
    )
    parser.add_argument(
        "--strict",
        action="store_true",
        help="Return non-zero exit code if any requested venue lacks API key env vars",
    )
    parser.add_argument(
        "--proxy",
        default=None,
        help="Optional HTTP/HTTPS proxy URL (defaults to HTTPS_PROXY / HTTP_PROXY env vars)",
    )
    parser.add_argument(
        "--funding-symbol",
        default="BTC/USDT",
        help="Fallback symbol to probe signed funding_income bill endpoint when flat (default: BTC/USDT)",
    )
    parser.add_argument(
        "--funding-lookback-hours",
        type=int,
        default=168,
        help="Lookback window in hours for signed funding_income probe (default: 168 = 7d)",
    )
    return parser


def main(argv: Optional[list[str]] = None) -> int:
    args = build_arg_parser().parse_args(argv)
    try:
        venues = parse_venues(args.venues)
    except ValueError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 2

    ordered_results: dict[str, VenueCheckResult] = {}
    ready_venues: list[str] = []

    for venue in venues:
        state, missing = classify_env(venue)
        if state == "ALL_MISSING":
            ordered_results[venue] = VenueCheckResult(
                venue=venue,
                status="SKIP",
                reason=f"credentials not configured ({', '.join(missing)})",
            )
        elif state == "PARTIAL_MISSING":
            ordered_results[venue] = VenueCheckResult(
                venue=venue,
                status="FAIL",
                errors=[f"incomplete API credentials in environment, missing: {', '.join(missing)}"],
            )
        else:
            ready_venues.append(venue)

    if ready_venues:
        venue_cfgs = [arb.VenueConfig(v, symbols=[], testnet=args.testnet) for v in ready_venues]
        runner = arb.EngineRunner(
            venue_cfgs,
            live=False,
            proxy=args.proxy,
            report_interval_secs=0,
            funding_interval_secs=0,
            timer_interval_ms=None,
        )
        strat = _ReadOnlyPreFlightStrategy(
            ready_venues,
            funding_symbol=args.funding_symbol,
            funding_lookback_hours=max(1, args.funding_lookback_hours),
        )
        runner.run(strat)
        ordered_results.update(strat.results)

    print("=== Perp Account Pre-Flight Check (Python PyO3 Read-Only) ===")
    passed = skipped = failed = 0
    total_equity = Decimal("0")
    total_avail = Decimal("0")
    queried_balances = 0

    for venue in venues:
        res = ordered_results[venue]
        if res.status == "SKIP":
            skipped += 1
            print(f"[SKIP] {venue:<16} | {res.reason}")
            continue

        if res.status == "PASS":
            passed += 1
        else:
            failed += 1

        lock_str = "locked" if res.write_lock_ok else "BROKEN"
        mode_str = "one-way" if res.one_way_ok else "NON-COMPLIANT"
        if res.balance is not None:
            b = res.balance
            queried_balances += 1
            total_equity += Decimal(b.total_equity_usdt_str)
            total_avail += Decimal(b.available_usdt_str)
            bal_str = (
                f"equity={b.total_equity_usdt_str} USDT | wallet={b.wallet_balance_usdt_str} USDT "
                f"| avail={b.available_usdt_str} USDT | upnl={b.unrealized_pnl_usdt_str} USDT"
            )
        else:
            bal_str = "balance=ERROR"

        pos_str = f"active_positions={len(res.positions)}" if res.positions is not None else "active_positions=ERROR"
        if res.funding_records is not None:
            fund_sum = sum((Decimal(r.income_str) for r in res.funding_records), Decimal("0"))
            fund_str = (
                f"funding_bill({res.funding_probe_symbol}, {args.funding_lookback_hours}h)="
                f"{len(res.funding_records)} recs (sum={fund_sum.normalize()} USDT)"
            )
        else:
            fund_str = f"funding_bill({res.funding_probe_symbol})=ERROR"

        print(
            f"[{res.status}] {venue:<16} | write_lock={lock_str} | mode={mode_str} "
            f"| {bal_str} | {pos_str} | {fund_str}"
        )
        for err in res.errors:
            print(f"       !! {err}")
        if res.positions:
            for pos in res.positions:
                lev = f"{pos.leverage_str}x" if pos.leverage_str is not None else "-"
                iso = f"{pos.isolated_margin_usdt_str} USDT" if pos.isolated_margin_usdt_str is not None else "-"
                liq = pos.liquidation_price_str or "-"
                mr = pos.margin_ratio_str or "-"
                print(
                    f"       -> {pos.symbol:<14} qty={pos.net_qty_str} entry={pos.entry_price_str} "
                    f"mark={pos.mark_price_str} upnl={pos.unrealized_pnl_usdt_str} "
                    f"mode={pos.margin_mode} lev={lev} iso_margin={iso} liq={liq} margin_ratio={mr}"
                )

    if queried_balances > 0:
        print(
            f"Total across {queried_balances} queried venue(s): "
            f"equity={total_equity.normalize()} USDT | available={total_avail.normalize()} USDT"
        )
    print(f"Summary: {passed} passed, {skipped} skipped, {failed} failed")
    if failed > 0:
        return 1
    if args.strict and skipped > 0:
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
