from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

from .config import StrategyConfig, display_exchange_name
from .contracts import native_qty_unit_label
from .execution import ShadowDriver
from .gates import HOUR_MS, run_full_market_scan
from .guardian import accrue_shadow_funding_for_position, evaluate_position_exit
from .ledger import PairPosition, StrategyLedger, format_utc_ts
from .notifier import StrategyNotifier
from .scanner import format_scan_report, should_use_fast_scan_interval


def format_shadow_status_report(ledger: StrategyLedger, config: StrategyConfig, now_ms: int | None = None) -> str:
    """从独立策略 Redis 命名空间读取所有活跃/历史 Shadow 仓位，输出三维归因账单面板。"""
    ts_ms = now_ms if now_ms is not None else int(datetime.now(tz=timezone.utc).timestamp() * 1000)
    all_pos = ledger.list_all_positions()
    active = [p for p in all_pos if p.status in ("OPENING", "ACTIVE", "CLOSING")]
    closed = [p for p in all_pos if p.status == "CLOSED"]
    attr = ledger.compute_attribution()
    cooldowns = ledger.active_cooldown_coins(ts_ms)

    lines: list[str] = []
    lines.append("=" * 96)
    lines.append(
        f"[Step 2 Shadow 影子账本面板] Redis 命名空间: {ledger.namespace} | UTC {format_utc_ts(ts_ms)}"
    )
    lines.append(
        f"槽位占用: {attr.active_count}/{config.capital.max_positions} | "
        f"历史已平仓: {attr.closed_count} 笔 | 冷却中币种: {sorted(cooldowns) if cooldowns else '无'}"
    )
    lines.append(
        f"已平仓三维归因总账: 累计净盈亏 = ${attr.total_closed_net_pnl_usd:+.4f} USDT "
        f"[租金账=${sum((p.realized_funding_usd for p in closed), Decimal('0')):+.4f} "
        f"+ 价差账=${attr.total_closed_price_pnl_usd:+.4f} "
        f"- 摩擦手续费=${attr.total_closed_fee_usd:.4f}]"
    )
    lines.append(
        f"活跃持仓实时累计  : 已入账租金 = ${attr.active_funding_usd:+.4f} USDT | "
        f"已付开仓手续费 = ${attr.active_entry_fee_usd:.4f} USDT"
    )
    lines.append("-" * 96)

    if not active:
        lines.append("当前活跃 Shadow 持仓: 无")
    else:
        lines.append(f"当前活跃 Shadow 持仓 ({len(active)} 笔):")
        for idx, p in enumerate(active, start=1):
            held_h = max(Decimal("0"), Decimal(ts_ms - p.entry_time_ms) / Decimal(HOUR_MS))
            s_disp = display_exchange_name(p.short_venue)
            l_disp = display_exchange_name(p.long_venue)
            s_unit = native_qty_unit_label(p.short_venue, p.short_symbol.split("/")[0])
            l_unit = native_qty_unit_label(p.long_venue, p.long_symbol.split("/")[0])
            lines.append(
                f"  [{idx}] {p.position_id} | {p.canonical_coin} | 持仓 {held_h:.2f}h | 结算次数={p.settlement_count}"
            )
            lines.append(
                f"      • 空 {s_disp}({p.short_native_symbol}) 数量={p.qty_short_native} {s_unit} @ {p.entry_price_coin_short:.8f} | "
                f"多 {l_disp}({p.long_native_symbol}) 数量={p.qty_long_native} {l_unit} @ {p.entry_price_coin_long:.8f}"
            )
            lines.append(
                f"      • 开仓基差={p.entry_spread_pct:+.3f}% | 已收净租金=${p.realized_funding_usd:+.4f} | "
                f"开仓手续费=${p.entry_fee_usd:.4f}"
            )

    lines.append("-" * 96)
    if not closed:
        lines.append("最近已平仓历史记录: 无")
    else:
        recent_closed = closed[-10:]
        lines.append(f"最近已平仓历史记录 (展示最近 {len(recent_closed)}/{len(closed)} 笔):")
        for p in reversed(recent_closed):
            held_h = (
                Decimal((p.exit_time_ms or p.entry_time_ms) - p.entry_time_ms) / Decimal(HOUR_MS)
            )
            s_disp = display_exchange_name(p.short_venue)
            l_disp = display_exchange_name(p.long_venue)
            lines.append(
                f"  • {p.position_id} | {p.canonical_coin:<8} ({s_disp}->{l_disp}) | "
                f"原因={p.exit_reason:<13} | 持仓={held_h:.2f}h | "
                f"净盈亏=${p.net_pnl_usd:+.4f} "
                f"(租金={p.realized_funding_usd:+.4f}, 价差={p.realized_price_pnl_usd:+.4f}, 手续费=-{p.realized_fee_usd:.4f})"
            )

    lines.append("=" * 96)
    return "\n".join(lines)


class FundingArbShadowStrategy:
    """Step 2 影子实盘全生命周期策略（纯公开行情 + 独立 Redis 策略命名空间持久化，绝不发真实订单）：
    1. 启动时从 `{ns}:active_ids` 秒级恢复活跃虚拟持仓；
    2. 每 `guardian_interval_sec`（默认 10s）执行持仓守护：结算新到期资金费率、按 P2 -> P3 -> P4 检查退出并虚拟平仓记账；
    3. 每 `normal_scan_sec`（默认 60s，整点前 30m 自动加密至 10s）在有空闲槽位且未触发 Kill-Switch 时扫描全市场虚拟建仓。
    """

    def __init__(
        self,
        config: StrategyConfig,
        ledger: StrategyLedger,
        *,
        notifier: StrategyNotifier | None = None,
        once: bool = False,
        normal_scan_sec: int = 60,
        fast_scan_sec: int = 10,
        guardian_interval_sec: int = 10,
        funding_poll_sec: int = 30,
    ) -> None:
        self.config = config
        self.ledger = ledger
        self.notifier = notifier if notifier is not None else StrategyNotifier(config.notifications)
        self.driver = ShadowDriver(config, ledger)
        self.name = f"{config.strategy_id}_shadow"
        self.once = once
        self.normal_scan_ms = max(1, normal_scan_sec) * 1000
        self.fast_scan_ms = max(1, fast_scan_sec) * 1000
        self.guardian_interval_ms = max(1, guardian_interval_sec) * 1000
        self.funding_poll_ms = max(1, funding_poll_sec) * 1000

        self._started_at_ms: int = 0
        self._last_scan_ms: int = 0
        self._last_guardian_ms: int = 0
        self._last_funding_poll_ms: int = 0
        self._last_status_notify_ms: int = 0
        self._kill_switch_notified: bool = False
        self.scan_count: int = 0
        self.opened_positions: list[PairPosition] = []
        self.closed_positions: list[PairPosition] = []

    def _kill_switch_active(self) -> bool:
        ks = self.config.breakers.kill_switch_file
        return bool(ks) and Path(ks).exists()

    def init(self, ctx: Any) -> None:
        now_ms = int(ctx.now_ms())
        self._started_at_ms = now_ms
        self._last_status_notify_ms = now_ms
        recovered = self.ledger.list_active_positions()
        print(
            f"[Shadow 启动] Redis 命名空间={self.ledger.namespace} | "
            f"恢复活跃虚拟持仓={len(recovered)}/{self.config.capital.max_positions}",
            flush=True,
        )
        self.notifier.notify_startup(ctx, self.config, self.ledger, mode="SHADOW", now_ms=now_ms)
        # 启动首拍：先对恢复的活跃持仓跑一次资金费补记与风控退出检查，再扫描新机会
        self._run_guardian_tick(ctx, now_ms, force_funding_poll=True)
        self._run_scan_and_open_tick(ctx, now_ms)
        self._publish_summary(ctx, now_ms)
        if self.once:
            print(format_shadow_status_report(self.ledger, self.config, now_ms), flush=True)
            ctx.request_stop()

    def on_timer(self, ctx: Any, now_ms: int) -> None:
        if self.once:
            ctx.request_stop()
            return

        did_work = False
        if now_ms - self._last_guardian_ms >= self.guardian_interval_ms:
            force_funding = (now_ms - self._last_funding_poll_ms) >= self.funding_poll_ms
            self._run_guardian_tick(ctx, now_ms, force_funding_poll=force_funding)
            did_work = True

        scan_interval_ms = (
            self.fast_scan_ms if should_use_fast_scan_interval(now_ms) else self.normal_scan_ms
        )
        if now_ms - self._last_scan_ms >= scan_interval_ms:
            self._run_scan_and_open_tick(ctx, now_ms)
            did_work = True

        status_interval_min = self.config.notifications.status_report_interval_minutes
        if status_interval_min > 0:
            status_interval_ms = status_interval_min * 60_000
            if now_ms - self._last_status_notify_ms >= status_interval_ms:
                self._last_status_notify_ms = now_ms
                self.notifier.notify_periodic_status(
                    ctx,
                    self.config,
                    self.ledger,
                    mode="SHADOW",
                    now_ms=now_ms,
                    started_at_ms=self._started_at_ms,
                    scan_count=self.scan_count,
                    kill_switch_active=self._kill_switch_active(),
                )

        if did_work:
            self._publish_summary(ctx, now_ms)

    def on_stop(self, ctx: Any) -> None:
        now_ms = int(ctx.now_ms())
        self.notifier.notify_shutdown(
            ctx,
            self.config,
            self.ledger,
            mode="SHADOW",
            now_ms=now_ms,
            started_at_ms=self._started_at_ms or None,
            scan_count=self.scan_count,
        )

    def _run_guardian_tick(self, ctx: Any, now_ms: int, *, force_funding_poll: bool) -> None:
        self._last_guardian_ms = now_ms
        active_list = self.ledger.list_active_positions()
        if not active_list:
            if force_funding_poll:
                self._last_funding_poll_ms = now_ms
            return

        if force_funding_poll:
            self._last_funding_poll_ms = now_ms
            for pos in active_list:
                flows = accrue_shadow_funding_for_position(ctx, pos, self.ledger, now_ms)
                for fl in flows:
                    print(
                        f"[Shadow 资金费入账] {pos.position_id} | {pos.canonical_coin} {fl.leg} ({fl.venue}) | "
                        f"费率={fl.funding_rate * Decimal('100'):+.4f}% | 本笔=${fl.cashflow_usd:+.4f} | "
                        f"该仓累计净租金=${pos.realized_funding_usd:+.4f}",
                        flush=True,
                    )
                if flows:
                    self.notifier.notify_funding_settled(ctx, pos, flows, now_ms=now_ms)

        for pos in active_list:
            decision = evaluate_position_exit(ctx, pos, self.ledger, self.config, now_ms)
            if decision.should_exit and decision.reason is not None:
                closed = self.driver.close_pair(
                    ctx,
                    pos,
                    decision.reason,
                    now_ms,
                    force_double_taker=decision.force_double_taker,
                    books=decision.books,
                )
                if closed is not None:
                    self.closed_positions.append(closed)
                    print(
                        f"[Shadow 虚拟平仓] {closed.position_id} | {closed.canonical_coin} | "
                        f"触发原因={closed.exit_reason} | 持仓={decision.hours_held:.2f}h | "
                        f"净盈亏=${closed.net_pnl_usd:+.4f} USDT "
                        f"(租金=${closed.realized_funding_usd:+.4f}, 价差=${closed.realized_price_pnl_usd:+.4f}, "
                        f"四笔手续费=-${closed.realized_fee_usd:.4f})",
                        flush=True,
                    )
                    self.notifier.notify_position_closed(
                        ctx,
                        self.config,
                        self.ledger,
                        closed,
                        hours_held=decision.hours_held,
                        now_ms=now_ms,
                    )

    def _run_scan_and_open_tick(self, ctx: Any, now_ms: int) -> None:
        self._last_scan_ms = now_ms
        if self._kill_switch_active():
            print(
                f"[Shadow Kill-Switch] 检测到 {self.config.breakers.kill_switch_file}，暂停新开模拟仓位（存量仓位继续守护）",
                flush=True,
            )
            if not self._kill_switch_notified:
                self._kill_switch_notified = True
                self.notifier.notify_alert(
                    ctx,
                    "检测到 Kill-Switch 文件，已暂停新开仓",
                    [
                        f"文件路径: {self.config.breakers.kill_switch_file}",
                        "在途活跃持仓仍继续正常执行计租与退出守护，删除该文件即可恢复开新仓",
                    ],
                    mode="SHADOW",
                    dedup_key="shadow_kill_switch_on",
                    cooldown_ms=60_000,
                    now_ms=now_ms,
                )
            return

        if self._kill_switch_notified:
            self._kill_switch_notified = False
            self.notifier.notify_alert(
                ctx,
                "Kill-Switch 文件已移除，恢复扫描建仓",
                [f"文件路径: {self.config.breakers.kill_switch_file}"],
                mode="SHADOW",
                dedup_key="shadow_kill_switch_off",
                cooldown_ms=10_000,
                now_ms=now_ms,
            )

        active_list = self.ledger.list_active_positions()
        occupied = len(active_list)
        if occupied >= self.config.capital.max_positions:
            return

        active_coins = {p.canonical_coin for p in active_list}
        cooldown_coins = self.ledger.active_cooldown_coins(now_ms)

        self.scan_count += 1
        report = run_full_market_scan(
            ctx,
            self.config,
            active_coins=active_coins,
            cooldown_coins=cooldown_coins,
            occupied_slots=occupied,
        )
        print(format_scan_report(report, self.config), flush=True)

        if len(report.stats.venue_errors) >= len(self.config.enabled_venues):
            err_lines = [
                f"{display_exchange_name(v)}: {msg[:120]}"
                for v, msg in report.stats.venue_errors.items()
            ]
            self.notifier.notify_alert(
                ctx,
                "全市场扫描所有交易所行情拉取均失败",
                err_lines,
                mode="SHADOW",
                dedup_key="all_venues_scan_failed",
                cooldown_ms=1_800_000,
                now_ms=now_ms,
            )

        for cand in report.selected_candidates:
            opened = self.driver.open_pair(ctx, cand, int(ctx.now_ms()))
            if opened is not None:
                self.opened_positions.append(opened)
                print(
                    f"[Shadow 虚拟建仓] {opened.position_id} | {opened.canonical_coin} | "
                    f"空 {display_exchange_name(opened.short_venue)}({opened.short_native_symbol}) "
                    f"数量={opened.qty_short_native} @ {opened.entry_price_coin_short:.8f} | "
                    f"多 {display_exchange_name(opened.long_venue)}({opened.long_native_symbol}) "
                    f"数量={opened.qty_long_native} @ {opened.entry_price_coin_long:.8f} | "
                    f"进场基差={opened.entry_spread_pct:+.3f}% | 开仓手续费=${opened.entry_fee_usd:.4f}",
                    flush=True,
                )
                self.notifier.notify_position_opened(
                    ctx,
                    self.config,
                    self.ledger,
                    opened,
                    cand=cand,
                    now_ms=opened.entry_time_ms,
                )

    def _publish_summary(self, ctx: Any, now_ms: int) -> None:
        attr = self.ledger.compute_attribution()
        summary = {
            "updated_at_ms": now_ms,
            "updated_at_utc": format_utc_ts(now_ms),
            "active_count": attr.active_count,
            "closed_count": attr.closed_count,
            "total_funding_usd": attr.total_funding_usd,
            "total_closed_price_pnl_usd": attr.total_closed_price_pnl_usd,
            "total_closed_fee_usd": attr.total_closed_fee_usd,
            "total_closed_net_pnl_usd": attr.total_closed_net_pnl_usd,
        }
        self.ledger.save_runtime_summary(summary)
        ctx.publish_report_snapshot(
            f"shadow active={attr.active_count}/{self.config.capital.max_positions} "
            f"closed={attr.closed_count} net_pnl=${attr.total_closed_net_pnl_usd:+.4f}"
        )
