from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path
from typing import Any

import yaml

# 统一交易所别名映射：内部 Venue 统一为 `*_futures`，展示与配置对齐规格书命名
_VENUE_ALIASES: dict[str, tuple[str, str]] = {
    "binance": ("binance_futures", "binanceusdm"),
    "binanceusdm": ("binance_futures", "binanceusdm"),
    "binance_futures": ("binance_futures", "binanceusdm"),
    "okx": ("okx_futures", "okx"),
    "okx_futures": ("okx_futures", "okx"),
    "gate": ("gate_futures", "gate"),
    "gateio": ("gate_futures", "gate"),
    "gate_futures": ("gate_futures", "gate"),
    "bitget": ("bitget_futures", "bitget"),
    "bitget_futures": ("bitget_futures", "bitget"),
}


def normalize_exchange_id(raw: str) -> str:
    """将任意配置交易所名规范化为内部 Venue 名（如 `'binanceusdm'` -> `'binance_futures'`）。"""
    key = raw.strip().lower()
    if key in _VENUE_ALIASES:
        return _VENUE_ALIASES[key][0]
    return key


def display_exchange_name(raw: str) -> str:
    """将内部 Venue 名转换为规格书展示名（如 `'binance_futures'` -> `'binanceusdm'`）。"""
    key = raw.strip().lower()
    if key in _VENUE_ALIASES:
        return _VENUE_ALIASES[key][1]
    return key


def _dec(val: Any) -> Decimal:
    return Decimal(str(val))


@dataclass(frozen=True)
class StorageConfig:
    redis_key_prefix: str = "arb_scanner:strategy"


@dataclass(frozen=True)
class CapitalSlotsConfig:
    total_capital_usd: Decimal = Decimal("10000")
    max_positions: int = 5
    effective_leverage: Decimal = Decimal("1.0")
    exchange_nominal_leverage: int = 2
    min_free_margin_buffer: Decimal = Decimal("1.05")

    @property
    def slot_total_usd(self) -> Decimal:
        return (self.total_capital_usd * self.effective_leverage) / Decimal(self.max_positions)

    @property
    def single_leg_usd(self) -> Decimal:
        return self.slot_total_usd / Decimal("2")


@dataclass(frozen=True)
class LiquidityBlacklistConfig:
    min_24h_qvol_usd: Decimal = Decimal("1000000")
    min_top10_depth_mult: Decimal = Decimal("5.0")
    max_index_price_diff_pct: Decimal = Decimal("1.50")
    max_coin_lot_mismatch_pct: Decimal = Decimal("1.00")
    static_blacklist_pairs: frozenset[tuple[str, str]] = field(default_factory=frozenset)


@dataclass(frozen=True)
class EntryGatesConfig:
    enter_fr_8h_pct: Decimal = Decimal("0.20")
    require_confirm_2p: bool = True
    prev_confirm_fr_8h_pct: Decimal = Decimal("0.10")
    min_entry_spread_pct: Decimal = Decimal("0.05")
    max_entry_spread_pct: Decimal = Decimal("5.00")
    cost_coverage_mult: Decimal = Decimal("1.25")
    max_hours_to_next_funding: Decimal = Decimal("2.5")


@dataclass(frozen=True)
class ExecutionConfig:
    execution_style: str = "maker_taker"
    maker_post_only: bool = True
    maker_timeout_sec: int = 20
    maker_abort_min_spread_pct: Decimal = Decimal("0.00")
    min_partial_hedge_usd: Decimal = Decimal("15.0")
    taker_ioc_slip_cap_pct: Decimal = Decimal("0.50")
    fee_overrides_bps: dict[str, tuple[Decimal, Decimal]] = field(default_factory=dict)


@dataclass(frozen=True)
class RiskExitConfig:
    derisk_margin_loss_pct: Decimal = Decimal("55.0")
    derisk_cooldown_hours: Decimal = Decimal("24")
    adl_mismatch_tol_pct: Decimal = Decimal("2.0")
    sl_single_leg_price_pct: Decimal = Decimal("-3.50")
    min_hold_hours: Decimal = Decimal("8")
    max_hold_hours: Decimal = Decimal("72")
    exit_fr_8h_pct: Decimal = Decimal("0.00")
    enable_pre_settlement_exit: bool = True
    pre_settlement_exit_fr_8h_pct: Decimal = Decimal("-0.05")
    pre_settlement_window_minutes: Decimal = Decimal("15")
    enable_spread_tp: bool = True
    tp_single_leg_price_pct: Decimal = Decimal("0.35")
    tp_max_rem_spread_pct: Decimal = Decimal("0.02")
    tp_min_net_profit_pct: Decimal = Decimal("0.10")


@dataclass(frozen=True)
class CircuitBreakersConfig:
    max_daily_account_dd_pct: Decimal = Decimal("3.0")
    max_ws_stale_sec: int = 5
    max_consecutive_hedge_errors: int = 2
    kill_switch_file: str = "logs/funding_arb_v2c.kill"


@dataclass(frozen=True)
class NotificationsConfig:
    enabled: bool = True
    notify_on_start_stop: bool = True
    notify_on_open_close: bool = True
    notify_on_funding: bool = False
    notify_on_error: bool = True
    status_report_interval_minutes: int = 240


@dataclass(frozen=True)
class StrategyConfig:
    strategy_id: str = "funding_arb_prod_v2c_smallcap"
    enabled_venues: tuple[str, ...] = (
        "binance_futures",
        "okx_futures",
        "gate_futures",
        "bitget_futures",
    )
    quote_currency: str = "USDT"
    storage: StorageConfig = field(default_factory=StorageConfig)
    capital: CapitalSlotsConfig = field(default_factory=CapitalSlotsConfig)
    liquidity: LiquidityBlacklistConfig = field(default_factory=LiquidityBlacklistConfig)
    gates: EntryGatesConfig = field(default_factory=EntryGatesConfig)
    execution: ExecutionConfig = field(default_factory=ExecutionConfig)
    risk: RiskExitConfig = field(default_factory=RiskExitConfig)
    breakers: CircuitBreakersConfig = field(default_factory=CircuitBreakersConfig)
    notifications: NotificationsConfig = field(default_factory=NotificationsConfig)

    def strategy_redis_namespace(self, mode: str) -> str:
        clean_mode = mode.strip().lower()
        return f"{self.storage.redis_key_prefix}:{self.strategy_id}:{clean_mode}"


def load_strategy_config(path: str | Path) -> StrategyConfig:
    raw_text = Path(path).read_text(encoding="utf-8")
    data = yaml.safe_load(raw_text) or {}

    strat_sec = data.get("strategy") or {}
    enabled_raw = strat_sec.get("enabled_exchanges") or ["binanceusdm", "okx", "gate", "bitget"]
    seen_venues: list[str] = []
    for ex in enabled_raw:
        v = normalize_exchange_id(str(ex))
        if v not in seen_venues:
            seen_venues.append(v)

    storage_sec = data.get("storage") or {}
    storage = StorageConfig(
        redis_key_prefix=str(storage_sec.get("redis_key_prefix", "arb_scanner:strategy")).rstrip(":"),
    )

    cap_sec = data.get("capital_and_slots") or {}
    max_positions = int(cap_sec.get("max_positions", 5))
    if max_positions <= 0:
        raise ValueError("capital_and_slots.max_positions must be > 0")
    capital = CapitalSlotsConfig(
        total_capital_usd=_dec(cap_sec.get("total_capital_usd", "10000.0")),
        max_positions=max_positions,
        effective_leverage=_dec(cap_sec.get("effective_leverage", "1.0")),
        exchange_nominal_leverage=int(cap_sec.get("exchange_nominal_leverage", 2)),
        min_free_margin_buffer=_dec(cap_sec.get("min_free_margin_buffer", "1.05")),
    )

    liq_sec = data.get("liquidity_and_blacklist") or {}
    bl_items: set[tuple[str, str]] = set()
    for item in liq_sec.get("static_blacklist_pairs") or []:
        coin = str(item["coin"]).strip().upper()
        venue = normalize_exchange_id(str(item["exchange"]))
        bl_items.add((coin, venue))
    liquidity = LiquidityBlacklistConfig(
        min_24h_qvol_usd=_dec(liq_sec.get("min_24h_qvol_usd", "1000000.0")),
        min_top10_depth_mult=_dec(liq_sec.get("min_top10_depth_mult", "5.0")),
        max_index_price_diff_pct=_dec(liq_sec.get("max_index_price_diff_pct", "1.50")),
        max_coin_lot_mismatch_pct=_dec(liq_sec.get("max_coin_lot_mismatch_pct", "1.00")),
        static_blacklist_pairs=frozenset(bl_items),
    )

    gate_sec = data.get("entry_gates") or {}
    gates = EntryGatesConfig(
        enter_fr_8h_pct=_dec(gate_sec.get("enter_fr_8h_pct", "0.20")),
        require_confirm_2p=bool(gate_sec.get("require_confirm_2p", True)),
        prev_confirm_fr_8h_pct=_dec(gate_sec.get("prev_confirm_fr_8h_pct", "0.10")),
        min_entry_spread_pct=_dec(gate_sec.get("min_entry_spread_pct", "0.05")),
        max_entry_spread_pct=_dec(gate_sec.get("max_entry_spread_pct", "5.00")),
        cost_coverage_mult=_dec(gate_sec.get("cost_coverage_mult", "1.25")),
        max_hours_to_next_funding=_dec(gate_sec.get("max_hours_to_next_funding", "2.5")),
    )

    exec_sec = data.get("execution") or {}
    style = str(exec_sec.get("execution_style", "maker_taker")).strip().lower()
    if style not in ("maker_taker", "double_taker"):
        raise ValueError(f"execution.execution_style must be 'maker_taker' or 'double_taker', got {style!r}")
    overrides: dict[str, tuple[Decimal, Decimal]] = {}
    for raw_ex, fee_cfg in (exec_sec.get("fee_overrides_bps") or {}).items():
        v = normalize_exchange_id(str(raw_ex))
        overrides[v] = (_dec(fee_cfg["maker_bps"]), _dec(fee_cfg["taker_bps"]))
    execution = ExecutionConfig(
        execution_style=style,
        maker_post_only=bool(exec_sec.get("maker_post_only", True)),
        maker_timeout_sec=int(exec_sec.get("maker_timeout_sec", 20)),
        maker_abort_min_spread_pct=_dec(exec_sec.get("maker_abort_min_spread_pct", "0.00")),
        min_partial_hedge_usd=_dec(exec_sec.get("min_partial_hedge_usd", "15.0")),
        taker_ioc_slip_cap_pct=_dec(exec_sec.get("taker_ioc_slip_cap_pct", "0.50")),
        fee_overrides_bps=overrides,
    )

    risk_sec = data.get("risk_and_exit") or {}
    risk = RiskExitConfig(
        derisk_margin_loss_pct=_dec(risk_sec.get("derisk_margin_loss_pct", "55.0")),
        derisk_cooldown_hours=_dec(risk_sec.get("derisk_cooldown_hours", "24")),
        adl_mismatch_tol_pct=_dec(risk_sec.get("adl_mismatch_tol_pct", "2.0")),
        sl_single_leg_price_pct=_dec(risk_sec.get("sl_single_leg_price_pct", "-3.50")),
        min_hold_hours=_dec(risk_sec.get("min_hold_hours", "8")),
        max_hold_hours=_dec(risk_sec.get("max_hold_hours", "72")),
        exit_fr_8h_pct=_dec(risk_sec.get("exit_fr_8h_pct", "0.00")),
        enable_pre_settlement_exit=bool(risk_sec.get("enable_pre_settlement_exit", True)),
        pre_settlement_exit_fr_8h_pct=_dec(risk_sec.get("pre_settlement_exit_fr_8h_pct", "-0.05")),
        pre_settlement_window_minutes=_dec(risk_sec.get("pre_settlement_window_minutes", "15")),
        enable_spread_tp=bool(risk_sec.get("enable_spread_tp", True)),
        tp_single_leg_price_pct=_dec(risk_sec.get("tp_single_leg_price_pct", "0.35")),
        tp_max_rem_spread_pct=_dec(risk_sec.get("tp_max_rem_spread_pct", "0.02")),
        tp_min_net_profit_pct=_dec(risk_sec.get("tp_min_net_profit_pct", "0.10")),
    )

    cb_sec = data.get("circuit_breakers") or {}
    breakers = CircuitBreakersConfig(
        max_daily_account_dd_pct=_dec(cb_sec.get("max_daily_account_dd_pct", "3.0")),
        max_ws_stale_sec=int(cb_sec.get("max_ws_stale_sec", 5)),
        max_consecutive_hedge_errors=int(cb_sec.get("max_consecutive_hedge_errors", 2)),
        kill_switch_file=str(cb_sec.get("kill_switch_file", "logs/funding_arb_v2c.kill")).strip(),
    )

    notif_sec = data.get("notifications") or {}
    status_interval_min = int(notif_sec.get("status_report_interval_minutes", 240))
    if status_interval_min < 0:
        raise ValueError("notifications.status_report_interval_minutes must be >= 0")
    notifications = NotificationsConfig(
        enabled=bool(notif_sec.get("enabled", True)),
        notify_on_start_stop=bool(notif_sec.get("notify_on_start_stop", True)),
        notify_on_open_close=bool(notif_sec.get("notify_on_open_close", True)),
        notify_on_funding=bool(notif_sec.get("notify_on_funding", False)),
        notify_on_error=bool(notif_sec.get("notify_on_error", True)),
        status_report_interval_minutes=status_interval_min,
    )

    return StrategyConfig(
        strategy_id=str(strat_sec.get("id", "funding_arb_prod_v2c_smallcap")).strip(),
        enabled_venues=tuple(seen_venues),
        quote_currency=str(strat_sec.get("quote_currency", "USDT")).strip().upper(),
        storage=storage,
        capital=capital,
        liquidity=liquidity,
        gates=gates,
        execution=execution,
        risk=risk,
        breakers=breakers,
        notifications=notifications,
    )
