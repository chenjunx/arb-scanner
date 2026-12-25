from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
import os
from pathlib import Path
from typing import Any, Sequence

import arb_scanner

from .config import NotificationsConfig, StrategyConfig, display_exchange_name
from .contracts import native_qty_unit_label
from .gates import HOUR_MS, ArbitrageCandidate
from .ledger import FundingCashflow, PairPosition, StrategyLedger, format_utc_ts

ZERO = Decimal("0")


def _now_utc_ms() -> int:
    return int(datetime.now(tz=timezone.utc).timestamp() * 1000)


def load_dotenv_file(dotenv_path: str | Path) -> dict[str, str]:
    """轻量解析项目 `.env` 文件（支持 `export KEY=VAL`、单双引号包裹及 `#` 行尾注释）。"""
    path = Path(dotenv_path)
    if not path.is_file():
        return {}

    parsed: dict[str, str] = {}
    for raw_line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export ") :].strip()
        if "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip()
        val = val.strip()
        if not key:
            continue
        if val and val[0] in ('"', "'"):
            quote_ch = val[0]
            end_idx = val.find(quote_ch, 1)
            if end_idx != -1:
                val = val[1:end_idx]
        elif " #" in val:
            val = val.split(" #", 1)[0].strip()
        parsed[key] = val
    return parsed


def inject_dotenv_into_environ(dotenv_path: str | Path, target_env: dict[str, str] | None = None) -> None:
    """将 `.env` 中尚未在当前进程环境变量设置的键值补齐注入，供底层 Rust `TelegramChannel::from_env` 读取。"""
    if target_env is not None:
        for k, v in load_dotenv_file(dotenv_path).items():
            if not target_env.get(k, "").strip() and v:
                target_env[k] = v
        return

    for k, v in load_dotenv_file(dotenv_path).items():
        if not os.environ.get(k, "").strip() and v:
            os.environ[k] = v


def _mode_badge(mode: str) -> str:
    return "Shadow 模拟盘" if mode.strip().upper() == "SHADOW" else "Live 实盘"


def describe_rust_telegram_status(config: NotificationsConfig, proxy: str | None = None) -> str:
    """查询底层 Rust `TelegramChannel` 当前状态描述文本。"""
    if not config.enabled:
        return "YAML notifications.enabled=false（外部通知已关闭，仅输出本地 LogChannel）"
    try:
        target = arb_scanner.telegram_channel_status(proxy)
    except Exception as exc:  # noqa: BLE001
        return f"Rust TelegramChannel 初始化告警（已回退仅本地日志）: {exc}"
    if target is None:
        return "未检测到 TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID，已自动回退为仅本地 LogChannel"
    return f"Rust TelegramChannel 已就绪 ({target})"


def format_test_notification_text(
    config: StrategyConfig,
    *,
    ledger: StrategyLedger | None = None,
    now_ms: int | None = None,
) -> str:
    ts_ms = now_ms if now_ms is not None else _now_utc_ms()
    interval_min = config.notifications.status_report_interval_minutes
    interval_txt = f"每 {interval_min} 分钟" if interval_min > 0 else "已关闭"

    lines = [
        "🔔 [连通性测试] Production_v2C (Rust TelegramChannel) 通知通道已就绪",
        f"• 策略 ID: {config.strategy_id}",
        (
            f"• 资金档位: 总本金 ${config.capital.total_capital_usd:.0f} | "
            f"单槽位 ${config.capital.slot_total_usd:.0f} (${config.capital.single_leg_usd:.0f}/腿) | "
            f"最大槽位 {config.capital.max_positions}"
        ),
        (
            f"• 推送规则: 启停={'开' if config.notifications.notify_on_start_stop else '关'} | "
            f"开平仓={'开' if config.notifications.notify_on_open_close else '关'} | "
            f"定时汇总={interval_txt}"
        ),
    ]
    if ledger is not None:
        try:
            attr = ledger.compute_attribution()
            lines.append(
                f"• Shadow 账本快照: 活跃持仓 {attr.active_count}/{config.capital.max_positions} | "
                f"历史已平 {attr.closed_count} 笔 | 累计净盈亏 ${attr.total_closed_net_pnl_usd:+.4f} USDT"
            )
        except Exception as exc:  # noqa: BLE001
            lines.append(f"• Shadow 账本读取跳过: {exc}")
    lines.append(f"• 时间: UTC {format_utc_ts(ts_ms)}")
    return "\n".join(lines)


def send_test_notification_via_rust(
    config: StrategyConfig,
    *,
    proxy: str | None = None,
    ledger: StrategyLedger | None = None,
    now_ms: int | None = None,
) -> tuple[bool, str]:
    """通过 Rust `TelegramChannel` 同步发送一条连通性自检消息。"""
    text = format_test_notification_text(config, ledger=ledger, now_ms=now_ms)
    try:
        target = arb_scanner.send_telegram_notification(text, proxy)
        return True, target
    except Exception as exc:  # noqa: BLE001
        return False, str(exc)


class StrategyNotifier:
    """薄业务通知格式化层：根据 YAML 开关拼装结构化文案，统一通过 `ctx.publish_notification(title, body)`
    交由 Rust `Topic::report()` -> `ReportTracker` -> `TelegramChannel` / `LogChannel` 异步投递。
    """

    def __init__(self, config: NotificationsConfig) -> None:
        self.config = config
        self._alert_last_sent_ms: dict[str, int] = {}

    def _emit(self, ctx: Any, title: str, lines: Sequence[str]) -> bool:
        if not self.config.enabled:
            return False
        ctx.publish_notification(title, "\n".join(lines))
        return True

    def notify_startup(
        self,
        ctx: Any,
        config: StrategyConfig,
        ledger: StrategyLedger,
        *,
        mode: str = "SHADOW",
        now_ms: int | None = None,
    ) -> bool:
        if not self.config.enabled or not self.config.notify_on_start_stop:
            return False
        ts_ms = now_ms if now_ms is not None else _now_utc_ms()
        badge = _mode_badge(mode)
        active = ledger.list_active_positions()
        attr = ledger.compute_attribution()
        interval_min = config.notifications.status_report_interval_minutes
        interval_txt = f"每 {interval_min} 分钟" if interval_min > 0 else "已关闭"

        title = f"🟢 [{badge}启动] Production_v2C 已上线运行"
        lines = [
            (
                f"• 资金预设: 总本金 ${config.capital.total_capital_usd:.0f} | "
                f"单槽位 ${config.capital.slot_total_usd:.0f} (${config.capital.single_leg_usd:.0f}/腿) | "
                f"口径={config.execution.execution_style}"
            ),
            (
                f"• 账本恢复: 活跃槽位 {len(active)}/{config.capital.max_positions} | "
                f"历史已平 {attr.closed_count} 笔 | 累计净盈亏 ${attr.total_closed_net_pnl_usd:+.4f} USDT"
            ),
            f"• 定时汇总: {interval_txt} | 时间: UTC {format_utc_ts(ts_ms)}",
        ]
        if active:
            lines.append("• 恢复在途持仓:")
            for pos in active:
                held_h = max(ZERO, Decimal(ts_ms - pos.entry_time_ms) / Decimal(HOUR_MS))
                s_disp = display_exchange_name(pos.short_venue)
                l_disp = display_exchange_name(pos.long_venue)
                lines.append(
                    f"  - {pos.position_id} {pos.canonical_coin} ({s_disp}->{l_disp}) | "
                    f"已持 {held_h:.2f}h | 已收租 ${pos.realized_funding_usd:+.4f}"
                )
        return self._emit(ctx, title, lines)

    def notify_shutdown(
        self,
        ctx: Any,
        config: StrategyConfig,
        ledger: StrategyLedger,
        *,
        mode: str = "SHADOW",
        now_ms: int | None = None,
        started_at_ms: int | None = None,
        scan_count: int = 0,
    ) -> bool:
        if not self.config.enabled or not self.config.notify_on_start_stop:
            return False
        ts_ms = now_ms if now_ms is not None else _now_utc_ms()
        badge = _mode_badge(mode)
        attr = ledger.compute_attribution()
        uptime_txt = (
            f"{max(ZERO, Decimal(ts_ms - started_at_ms) / Decimal(HOUR_MS)):.2f}h"
            if started_at_ms is not None
            else "-"
        )
        title = f"⏹️ [{badge}停止] Production_v2C 进程已退出"
        lines = [
            f"• 本次运行时长: {uptime_txt} | 累计扫描: {scan_count} 轮",
            (
                f"• 账本状态: 在途持仓 {attr.active_count}/{config.capital.max_positions} (已持久化至 Redis) | "
                f"历史已平 {attr.closed_count} 笔 | 累计净盈亏 ${attr.total_closed_net_pnl_usd:+.4f} USDT"
            ),
            f"• 时间: UTC {format_utc_ts(ts_ms)}",
        ]
        return self._emit(ctx, title, lines)

    def notify_position_opened(
        self,
        ctx: Any,
        config: StrategyConfig,
        ledger: StrategyLedger,
        pos: PairPosition,
        cand: ArbitrageCandidate | None = None,
        *,
        now_ms: int | None = None,
    ) -> bool:
        if not self.config.enabled or not self.config.notify_on_open_close:
            return False
        ts_ms = now_ms if now_ms is not None else pos.entry_time_ms
        badge = _mode_badge(pos.mode)
        s_disp = display_exchange_name(pos.short_venue)
        l_disp = display_exchange_name(pos.long_venue)
        s_unit = native_qty_unit_label(pos.short_venue, pos.short_symbol.split("/")[0])
        l_unit = native_qty_unit_label(pos.long_venue, pos.long_symbol.split("/")[0])
        occupied = len(ledger.list_active_positions())

        title = f"📥 [{badge}建仓] {pos.position_id} | {pos.canonical_coin}"
        lines = [
            (
                f"• 空头: {s_disp} ({pos.short_native_symbol}) | "
                f"数量={pos.qty_short_native} {s_unit} @ {pos.entry_price_coin_short:.8f}"
            ),
            (
                f"• 多头: {l_disp} ({pos.long_native_symbol}) | "
                f"数量={pos.qty_long_native} {l_unit} @ {pos.entry_price_coin_long:.8f}"
            ),
            (
                f"• 进场基差: {pos.entry_spread_pct:+.3f}% | "
                f"开仓手续费: ${pos.entry_fee_usd:.4f} | 口径: {pos.execution_style}"
            ),
        ]
        if cand is not None:
            lines.append(
                f"• 信号指标: ΔFR_t0={cand.delta_fr_t0_8h_pct:+.3f}%/8h "
                f"(t-1={cand.delta_fr_prev_8h_pct:+.3f}%) | "
                f"距首笔收租={cand.hours_to_next_funding:.2f}h | "
                f"预估4腿摩擦={cand.active_cost_4leg_pct:.3f}%"
            )
        lines.append(
            f"• 当前槽位: {occupied}/{config.capital.max_positions} | 时间: UTC {format_utc_ts(ts_ms)}"
        )
        return self._emit(ctx, title, lines)

    def notify_position_closed(
        self,
        ctx: Any,
        config: StrategyConfig,
        ledger: StrategyLedger,
        pos: PairPosition,
        *,
        hours_held: Decimal | None = None,
        now_ms: int | None = None,
    ) -> bool:
        if not self.config.enabled or not self.config.notify_on_open_close:
            return False
        ts_ms = now_ms if now_ms is not None else (pos.exit_time_ms or _now_utc_ms())
        held_h = (
            hours_held
            if hours_held is not None
            else max(ZERO, Decimal(ts_ms - pos.entry_time_ms) / Decimal(HOUR_MS))
        )
        badge = _mode_badge(pos.mode)
        s_disp = display_exchange_name(pos.short_venue)
        l_disp = display_exchange_name(pos.long_venue)
        attr = ledger.compute_attribution()

        if pos.exit_reason in ("proactive_derisk", "emergency_sl"):
            icon = "🚨"
        elif pos.net_pnl_usd >= ZERO:
            icon = "✅"
        else:
            icon = "🔻"

        exit_s = f"{pos.exit_price_coin_short:.8f}" if pos.exit_price_coin_short is not None else "-"
        exit_l = f"{pos.exit_price_coin_long:.8f}" if pos.exit_price_coin_long is not None else "-"
        exit_sp = f"{pos.exit_spread_pct:+.3f}%" if pos.exit_spread_pct is not None else "-"

        title = (
            f"📤 [{badge}平仓] {pos.position_id} | {pos.canonical_coin} ({icon} ${pos.net_pnl_usd:+.4f} USDT)"
        )
        lines = [
            (
                f"• 触发原因: {pos.exit_reason} | 持仓时长: {held_h:.2f}h | "
                f"结算次数: {pos.settlement_count} | 出场基差: {exit_sp}"
            ),
            f"• 空头 ({s_disp}): 开 {pos.entry_price_coin_short:.8f} -> 平 {exit_s}",
            f"• 多头 ({l_disp}): 开 {pos.entry_price_coin_long:.8f} -> 平 {exit_l}",
            (
                f"• 三维归因: 净盈亏 ${pos.net_pnl_usd:+.4f} = "
                f"租金 ${pos.realized_funding_usd:+.4f} + "
                f"价差 ${pos.realized_price_pnl_usd:+.4f} - "
                f"四腿手续费 ${pos.realized_fee_usd:.4f}"
            ),
            (
                f"• 账户累计: 已平 {attr.closed_count} 笔 | "
                f"累计净盈亏 ${attr.total_closed_net_pnl_usd:+.4f} USDT | "
                f"剩余槽位 {attr.active_count}/{config.capital.max_positions} | "
                f"UTC {format_utc_ts(ts_ms)}"
            ),
        ]
        return self._emit(ctx, title, lines)

    def notify_funding_settled(
        self,
        ctx: Any,
        pos: PairPosition,
        flows: Sequence[FundingCashflow],
        *,
        now_ms: int | None = None,
    ) -> bool:
        if not flows or not self.config.enabled or not self.config.notify_on_funding:
            return False
        ts_ms = now_ms if now_ms is not None else _now_utc_ms()
        badge = _mode_badge(pos.mode)
        batch_net = sum((fl.cashflow_usd for fl in flows), ZERO)
        title = (
            f"💰 [{badge}资金费入账] {pos.position_id} | {pos.canonical_coin} (本批净额 ${batch_net:+.4f})"
        )
        lines: list[str] = []
        for fl in flows:
            lines.append(
                f"• {fl.leg} ({display_exchange_name(fl.venue)}): "
                f"费率={fl.funding_rate * Decimal('100'):+.4f}% | 金额=${fl.cashflow_usd:+.4f}"
            )
        lines.append(
            f"• 该仓累计净租金: ${pos.realized_funding_usd:+.4f} (共 {pos.settlement_count} 笔) | "
            f"UTC {format_utc_ts(ts_ms)}"
        )
        return self._emit(ctx, title, lines)

    def notify_periodic_status(
        self,
        ctx: Any,
        config: StrategyConfig,
        ledger: StrategyLedger,
        *,
        mode: str = "SHADOW",
        now_ms: int | None = None,
        started_at_ms: int | None = None,
        scan_count: int = 0,
        kill_switch_active: bool = False,
    ) -> bool:
        if not self.config.enabled or self.config.status_report_interval_minutes <= 0:
            return False
        ts_ms = now_ms if now_ms is not None else _now_utc_ms()
        badge = _mode_badge(mode)
        all_pos = ledger.list_all_positions()
        active = [p for p in all_pos if p.status in ("OPENING", "ACTIVE", "CLOSING")]
        closed = [p for p in all_pos if p.status == "CLOSED"]
        attr = ledger.compute_attribution()
        cooldowns = sorted(ledger.active_cooldown_coins(ts_ms))
        closed_funding = sum((p.realized_funding_usd for p in closed), ZERO)
        uptime_txt = (
            f"{max(ZERO, Decimal(ts_ms - started_at_ms) / Decimal(HOUR_MS)):.2f}h"
            if started_at_ms is not None
            else "-"
        )
        ks_txt = "⏸️ Kill-Switch 已激活(暂停开新仓)" if kill_switch_active else "正常运行中"

        title = f"📊 [{badge}定时状态汇总] {ks_txt}"
        lines = [
            (
                f"• 运行时长: {uptime_txt} | 累计扫描: {scan_count} 轮 | "
                f"槽位占用: {attr.active_count}/{config.capital.max_positions} | "
                f"冷却币种: {cooldowns if cooldowns else '无'}"
            ),
            (
                f"• 已平仓总账 ({attr.closed_count} 笔): 净盈亏 ${attr.total_closed_net_pnl_usd:+.4f} USDT "
                f"[租金 ${closed_funding:+.4f} + 价差 ${attr.total_closed_price_pnl_usd:+.4f} "
                f"- 手续费 ${attr.total_closed_fee_usd:.4f}]"
            ),
            (
                f"• 在途持仓累计: 已入账租金 ${attr.active_funding_usd:+.4f} USDT | "
                f"已付开仓费 ${attr.active_entry_fee_usd:.4f} USDT"
            ),
        ]
        if not active:
            lines.append("• 当前在途持仓: 无")
        else:
            lines.append(f"• 当前在途持仓 ({len(active)} 笔):")
            for pos in active:
                held_h = max(ZERO, Decimal(ts_ms - pos.entry_time_ms) / Decimal(HOUR_MS))
                s_disp = display_exchange_name(pos.short_venue)
                l_disp = display_exchange_name(pos.long_venue)
                lines.append(
                    f"  - {pos.position_id} | {pos.canonical_coin} ({s_disp}->{l_disp}) | "
                    f"持仓 {held_h:.2f}h | 进场基差 {pos.entry_spread_pct:+.3f}% | "
                    f"结算 {pos.settlement_count} 次 | 已收租 ${pos.realized_funding_usd:+.4f}"
                )
        lines.append(f"• 时间: UTC {format_utc_ts(ts_ms)}")
        return self._emit(ctx, title, lines)

    def notify_alert(
        self,
        ctx: Any,
        title: str,
        details: Sequence[str],
        *,
        mode: str = "SHADOW",
        dedup_key: str | None = None,
        cooldown_ms: int = 300_000,
        now_ms: int | None = None,
    ) -> bool:
        """通用风控/异常告警入口（内置同 key 冷却防刷屏，Shadow 与 Step 6/7 实盘 P0/P1/断路器共用）。"""
        if not self.config.enabled or not self.config.notify_on_error:
            return False
        ts_ms = now_ms if now_ms is not None else _now_utc_ms()
        if dedup_key:
            prev_ms = self._alert_last_sent_ms.get(dedup_key)
            if prev_ms is not None and (ts_ms - prev_ms) < cooldown_ms:
                return False
            self._alert_last_sent_ms[dedup_key] = ts_ms

        badge = _mode_badge(mode)
        full_title = f"⚠️ [{badge}告警] {title}"
        lines = [f"• {item}" for item in details]
        lines.append(f"• 时间: UTC {format_utc_ts(ts_ms)}")
        return self._emit(ctx, full_title, lines)
