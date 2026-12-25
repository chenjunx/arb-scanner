from __future__ import annotations

from dataclasses import replace
from decimal import Decimal
import os
from pathlib import Path

import arb_scanner
from strategies.funding_arb_v2c.config import load_strategy_config
from strategies.funding_arb_v2c.ledger import InMemoryStrategyStore, StrategyLedger
from strategies.funding_arb_v2c.notifier import (
    describe_rust_telegram_status,
    format_test_notification_text,
    inject_dotenv_into_environ,
    load_dotenv_file,
)
from strategies.funding_arb_v2c.strategy import FundingArbShadowStrategy
from tests_py.test_funding_arb_v2c_shadow import _build_pepe_mock_venues

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_YAML = PROJECT_ROOT / "configs" / "config_production_v2c.yaml"


def test_notifications_yaml_defaults_dotenv_and_rust_status_probe(tmp_path: Path, monkeypatch) -> None:
    cfg = load_strategy_config(DEFAULT_YAML)
    assert cfg.notifications.enabled is True
    assert cfg.notifications.notify_on_start_stop is True
    assert cfg.notifications.notify_on_open_close is True
    assert cfg.notifications.notify_on_funding is False
    assert cfg.notifications.notify_on_error is True
    assert cfg.notifications.status_report_interval_minutes == 240

    dotenv = tmp_path / ".env"
    dotenv.write_text(
        "# Telegram 凭证\n"
        'TELEGRAM_BOT_TOKEN="123456:SECRET_ABC"\n'
        "export TELEGRAM_CHAT_ID='-100987654321' # 群组 ID\n"
        "ARB_SCANNER_PROXY=127.0.0.1:7890 # 本地代理\n",
        encoding="utf-8",
    )
    parsed = load_dotenv_file(dotenv)
    assert parsed["TELEGRAM_BOT_TOKEN"] == "123456:SECRET_ABC"
    assert parsed["TELEGRAM_CHAT_ID"] == "-100987654321"
    assert parsed["ARB_SCANNER_PROXY"] == "127.0.0.1:7890"

    target_env = {"TELEGRAM_CHAT_ID": "override_chat"}
    inject_dotenv_into_environ(dotenv, target_env=target_env)
    assert target_env["TELEGRAM_BOT_TOKEN"] == "123456:SECRET_ABC"
    assert target_env["TELEGRAM_CHAT_ID"] == "override_chat"

    # 验证 Python os.environ 变更对底层 Rust TelegramChannel::from_env 即时可见且严格脱敏
    for k in ("TELEGRAM_BOT_TOKEN", "TG_BOT_TOKEN", "TELEGRAM_CHAT_ID", "TG_CHAT_ID", "TELEGRAM_MESSAGE_THREAD_ID"):
        monkeypatch.delenv(k, raising=False)
    assert arb_scanner.telegram_channel_status() is None
    assert "自动回退" in describe_rust_telegram_status(cfg.notifications)

    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "123456:SECRET_ABC")
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "-100987654321")
    monkeypatch.setenv("TELEGRAM_MESSAGE_THREAD_ID", "77")
    status = arb_scanner.telegram_channel_status()
    assert status == "chat=-10***321 (topic=77)"
    assert "SECRET_ABC" not in status

    ledger = StrategyLedger(InMemoryStrategyStore(cfg.strategy_redis_namespace("shadow")))
    test_txt = format_test_notification_text(cfg, ledger=ledger, now_ms=1_700_000_000_000)
    assert "Rust TelegramChannel" in test_txt
    assert "每 240 分钟" in test_txt
    assert "Shadow 账本快照" in test_txt


def test_shadow_strategy_notifications_flow_through_rust_report_bus() -> None:
    base_cfg = load_strategy_config(DEFAULT_YAML)
    cfg = replace(
        base_cfg,
        notifications=replace(base_cfg.notifications, status_report_interval_minutes=1),
    )
    ledger = StrategyLedger(InMemoryStrategyStore(cfg.strategy_redis_namespace("shadow")))
    t0 = arb_scanner.now_ms()

    class LifecycleProbeStrategy(FundingArbShadowStrategy):
        def __init__(self) -> None:
            super().__init__(
                cfg,
                ledger,
                once=False,
                normal_scan_sec=60,
                guardian_interval_sec=1,
            )
            self._triggered = False

        def on_timer(self, ctx: arb_scanner.StrategyContext, now_ms: int) -> None:
            if not self._triggered:
                self._triggered = True
                # 回拨定时汇总时间戳触发 1 次周期状态汇总，随后请求退出验证 on_stop 排空
                self._last_status_notify_ms = now_ms - 120_000
                super().on_timer(ctx, now_ms)
                ctx.request_stop()

    # 阶段 A：经由 Rust Topic::report() -> ReportTracker -> ReportChannel 捕获：
    #        启动通知 -> 模拟建仓 -> 定时状态汇总 -> 停止通知（on_stop 优雅排空）
    runner_a = arb_scanner.MockRunner(
        _build_pepe_mock_venues(t0),
        timer_interval_ms=30,
        max_runtime_ms=3000,
    )
    runner_a.run(LifecycleProbeStrategy())
    events_a = runner_a.published_notifications()

    assert len(events_a) == 4
    assert "🟢 [Shadow 模拟盘启动]" in events_a[0][0]
    assert "📥 [Shadow 模拟盘建仓]" in events_a[1][0]
    assert "PEPE" in events_a[1][0]
    assert "ΔFR_t0=" in events_a[1][1]
    assert "📊 [Shadow 模拟盘定时状态汇总]" in events_a[2][0]
    assert "当前在途持仓 (1 笔)" in events_a[2][1]
    assert "⏹️ [Shadow 模拟盘停止]" in events_a[3][0]

    # 阶段 B：重启恢复该在途持仓，遇到跨所脱锚立即触发 P2 平仓并通过 Rust 总线投递三维归因通知
    venues_sl = _build_pepe_mock_venues(
        t0 + 600_000,
        gate_bid="0.00001265",
        gate_ask="0.00001268",
        binance_bid="0.01199",
        binance_ask="0.01200",
    )
    runner_b = arb_scanner.MockRunner(venues_sl, max_runtime_ms=3000)
    runner_b.run(FundingArbShadowStrategy(cfg, ledger, once=True))
    events_b = runner_b.published_notifications()

    assert len(events_b) == 3
    assert "🟢 [Shadow 模拟盘启动]" in events_b[0][0]
    assert "恢复在途持仓" in events_b[0][1]
    assert "📤 [Shadow 模拟盘平仓]" in events_b[1][0]
    assert "emergency_sl" in events_b[1][1]
    assert "三维归因:" in events_b[1][1]
    assert "⏹️ [Shadow 模拟盘停止]" in events_b[2][0]
