#!/usr/bin/env python3
"""
四家 USDT 永续合约交易所只读账户准入自检脚本（Python PyO3 链路）。

通过 `arb_scanner.EngineRunner(live=False)`（零 WS 订阅、零 Redis 连接、写操作安全锁开启）
对已配置 API Key 的永续交易所依次执行 100% 只读校验：
1. `ctx.verify_one_way_mode(venue)`：核验单向持仓模式与联合保证金合规性；
2. `ctx.perp_account_balance(venue)`：读取 USDT 钱包余额、总净值、可用余额与未实现盈亏；
3. `ctx.perp_positions(venue)`：巡检当前所有非零活跃持仓与逐仓保证金/强平风险度。

用法示例：
  python scripts/check_perp_accounts.py
  python scripts/check_perp_accounts.py --venues binance,okx --strict
"""

from __future__ import annotations

import argparse
import os
import sys
from dataclasses import dataclass, field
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
    balance: Optional[arb.PyPerpAccountBalance] = None
    positions: list[arb.PyPerpPosition] = field(default_factory=list)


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

    def __init__(self, target_venues: list[str]) -> None:
        self.target_venues = target_venues
        self.results: dict[str, VenueCheckResult] = {}

    def init(self, ctx: arb.StrategyContext) -> None:
        assert ctx.is_live is False, "pre-flight check must always run with EngineRunner(live=False)"
        for venue in self.target_venues:
            try:
                ctx.verify_one_way_mode(venue)
                bal = ctx.perp_account_balance(venue)
                positions = ctx.perp_positions(venue)
                self.results[venue] = VenueCheckResult(
                    venue=venue,
                    status="PASS",
                    balance=bal,
                    positions=positions,
                )
            except Exception as exc:  # noqa: BLE001
                self.results[venue] = VenueCheckResult(
                    venue=venue,
                    status="FAIL",
                    reason=str(exc),
                )
        ctx.request_stop()


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Read-only pre-flight account check for Binance/OKX/Gate/Bitget USDT perpetuals."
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
                reason=f"incomplete API credentials in environment, missing: {', '.join(missing)}",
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
        strat = _ReadOnlyPreFlightStrategy(ready_venues)
        runner.run(strat)
        ordered_results.update(strat.results)

    print("=== Perp Account Pre-Flight Check (Python PyO3 Read-Only) ===")
    passed = skipped = failed = 0
    for venue in venues:
        res = ordered_results[venue]
        if res.status == "PASS" and res.balance is not None:
            passed += 1
            b = res.balance
            print(
                f"[PASS] {venue:<16} | mode=one-way | equity={b.total_equity_usdt_str} USDT "
                f"| wallet={b.wallet_balance_usdt_str} USDT | avail={b.available_usdt_str} USDT "
                f"| upnl={b.unrealized_pnl_usdt_str} USDT | active_positions={len(res.positions)}"
            )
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
        elif res.status == "SKIP":
            skipped += 1
            print(f"[SKIP] {venue:<16} | {res.reason}")
        else:
            failed += 1
            print(f"[FAIL] {venue:<16} | {res.reason}")

    print(f"Summary: {passed} passed, {skipped} skipped, {failed} failed")
    if failed > 0:
        return 1
    if args.strict and skipped > 0:
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
