from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Protocol

REQUIRED_STRATEGY_PREFIX = "arb_scanner:strategy:"


class KeyValueBackend(Protocol):
    @property
    def namespace(self) -> str: ...
    def full_key_for(self, subkey: str) -> str: ...
    def ping(self) -> bool: ...
    def get(self, subkey: str) -> str | None: ...
    def set(self, subkey: str, value: str) -> None: ...
    def delete(self, subkey: str) -> int: ...
    def hget(self, subkey: str, field: str) -> str | None: ...
    def hset(self, subkey: str, field: str, value: str) -> None: ...
    def hdel(self, subkey: str, field: str) -> int: ...
    def hgetall(self, subkey: str) -> dict[str, str]: ...
    def sadd(self, subkey: str, member: str) -> int: ...
    def srem(self, subkey: str, member: str) -> int: ...
    def smembers(self, subkey: str) -> list[str]: ...
    def rpush(self, subkey: str, value: str) -> int: ...
    def lrange(self, subkey: str, start: int = 0, stop: int = -1) -> list[str]: ...


class InMemoryStrategyStore:
    """与 Rust `arb_scanner.StrategyRedisStore` 完全同构的内存存储后端（供 `--mock` 与离线单测使用）。"""

    def __init__(self, namespace: str) -> None:
        trimmed = namespace.strip().rstrip(":")
        if not trimmed.startswith(REQUIRED_STRATEGY_PREFIX) or len(trimmed) <= len(REQUIRED_STRATEGY_PREFIX):
            raise ValueError(
                f"strategy redis namespace must start with '{REQUIRED_STRATEGY_PREFIX}' and include strategy_id, got {namespace!r}"
            )
        self._namespace = trimmed
        self._strings: dict[str, str] = {}
        self._hashes: dict[str, dict[str, str]] = {}
        self._sets: dict[str, set[str]] = {}
        self._lists: dict[str, list[str]] = {}

    @property
    def namespace(self) -> str:
        return self._namespace

    def full_key_for(self, subkey: str) -> str:
        clean = subkey.strip().strip(":")
        if not clean:
            raise ValueError("subkey must not be empty")
        return f"{self._namespace}:{clean}"

    def ping(self) -> bool:
        return True

    def get(self, subkey: str) -> str | None:
        return self._strings.get(self.full_key_for(subkey))

    def set(self, subkey: str, value: str) -> None:
        self._strings[self.full_key_for(subkey)] = str(value)

    def delete(self, subkey: str) -> int:
        k = self.full_key_for(subkey)
        existed = 0
        for bucket in (self._strings, self._hashes, self._sets, self._lists):
            if k in bucket:
                del bucket[k]
                existed = 1
        return existed

    def hget(self, subkey: str, field: str) -> str | None:
        return self._hashes.get(self.full_key_for(subkey), {}).get(field)

    def hset(self, subkey: str, field: str, value: str) -> None:
        self._hashes.setdefault(self.full_key_for(subkey), {})[field] = str(value)

    def hdel(self, subkey: str, field: str) -> int:
        h = self._hashes.get(self.full_key_for(subkey))
        if h and field in h:
            del h[field]
            return 1
        return 0

    def hgetall(self, subkey: str) -> dict[str, str]:
        return dict(self._hashes.get(self.full_key_for(subkey), {}))

    def sadd(self, subkey: str, member: str) -> int:
        s = self._sets.setdefault(self.full_key_for(subkey), set())
        before = len(s)
        s.add(str(member))
        return 1 if len(s) > before else 0

    def srem(self, subkey: str, member: str) -> int:
        s = self._sets.get(self.full_key_for(subkey))
        if s and member in s:
            s.remove(member)
            return 1
        return 0

    def smembers(self, subkey: str) -> list[str]:
        return sorted(self._sets.get(self.full_key_for(subkey), set()))

    def rpush(self, subkey: str, value: str) -> int:
        lst = self._lists.setdefault(self.full_key_for(subkey), [])
        lst.append(str(value))
        return len(lst)

    def lrange(self, subkey: str, start: int = 0, stop: int = -1) -> list[str]:
        lst = self._lists.get(self.full_key_for(subkey), [])
        if not lst:
            return []
        end = len(lst) if stop == -1 else stop + 1
        return list(lst[start:end])


def _utc_iso(ts_ms: int) -> str:
    return datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _serialize_decimals(obj: dict[str, Any]) -> str:
    conv = {k: (str(v) if isinstance(v, Decimal) else v) for k, v in obj.items()}
    return json.dumps(conv, ensure_ascii=False)


@dataclass
class PairPosition:
    """对应规格书 9.1 节 `positions_live`（存储在独立 Redis Hash `{ns}:pairs`）。"""

    position_id: str
    mode: str                    # "SHADOW" | "LIVE"
    canonical_coin: str
    short_venue: str
    long_venue: str
    short_symbol: str
    long_symbol: str
    short_native_symbol: str
    long_native_symbol: str
    short_prefix_mult: Decimal
    long_prefix_mult: Decimal
    short_contract_size: Decimal
    long_contract_size: Decimal
    short_maker_bps: Decimal
    short_taker_bps: Decimal
    long_maker_bps: Decimal
    long_taker_bps: Decimal
    status: str                  # "OPENING" | "ACTIVE" | "CLOSING" | "CLOSED" | "ERROR_LOCKED"
    execution_style: str         # "maker_taker" | "double_taker"
    thin_leg: str                # "short" | "long"
    matched_coins: Decimal
    coins_short: Decimal
    coins_long: Decimal
    qty_short_native: Decimal
    qty_long_native: Decimal
    qty_short_base: Decimal
    qty_long_base: Decimal
    slot_total_margin_usd: Decimal
    entry_time_ms: int
    entry_time_utc: str
    entry_price_coin_short: Decimal
    entry_price_coin_long: Decimal
    entry_spread_pct: Decimal
    entry_fee_usd: Decimal
    exit_time_ms: int | None = None
    exit_time_utc: str | None = None
    exit_reason: str | None = None
    exit_price_coin_short: Decimal | None = None
    exit_price_coin_long: Decimal | None = None
    exit_spread_pct: Decimal | None = None
    exit_fee_usd: Decimal = Decimal("0")
    realized_funding_usd: Decimal = Decimal("0")
    realized_price_pnl_usd: Decimal = Decimal("0")
    realized_fee_usd: Decimal = Decimal("0")
    net_pnl_usd: Decimal = Decimal("0")
    last_settled_ts_short_ms: int = 0
    last_settled_ts_long_ms: int = 0
    settlement_count: int = 0

    def to_json(self) -> str:
        return _serialize_decimals(asdict(self))

    @classmethod
    def from_json(cls, raw: str) -> PairPosition:
        d = json.loads(raw)
        dec_fields = {
            "short_prefix_mult",
            "long_prefix_mult",
            "short_contract_size",
            "long_contract_size",
            "short_maker_bps",
            "short_taker_bps",
            "long_maker_bps",
            "long_taker_bps",
            "matched_coins",
            "coins_short",
            "coins_long",
            "qty_short_native",
            "qty_long_native",
            "qty_short_base",
            "qty_long_base",
            "slot_total_margin_usd",
            "entry_price_coin_short",
            "entry_price_coin_long",
            "entry_spread_pct",
            "entry_fee_usd",
            "exit_fee_usd",
            "realized_funding_usd",
            "realized_price_pnl_usd",
            "realized_fee_usd",
            "net_pnl_usd",
        }
        opt_dec_fields = {
            "exit_price_coin_short",
            "exit_price_coin_long",
            "exit_spread_pct",
        }
        kwargs: dict[str, Any] = {}
        for k, v in d.items():
            if k in dec_fields:
                kwargs[k] = Decimal(str(v))
            elif k in opt_dec_fields:
                kwargs[k] = Decimal(str(v)) if v is not None else None
            else:
                kwargs[k] = v
        return cls(**kwargs)


@dataclass(frozen=True)
class LegOrderAudit:
    """对应规格书 9.1 节 `leg_orders_audit`（存储在独立 Redis List `{ns}:leg_audits:{position_id}`）。"""

    order_id: str
    position_id: str
    action: str                  # "OPEN" | "CLOSE"
    leg: str                     # "SHORT" | "LONG"
    venue: str
    symbol: str
    side: str                    # "buy" | "sell"
    role: str                    # "MAKER_LEG" | "TAKER_HEDGE"
    qty_native: Decimal
    coins: Decimal
    mid_price_coin_at_submit: Decimal
    avg_fill_price_coin: Decimal
    realized_slippage_pct: Decimal
    fee_usd: Decimal
    fill_latency_ms: int
    ts_ms: int

    def to_json(self) -> str:
        return _serialize_decimals(asdict(self))

    @classmethod
    def from_json(cls, raw: str) -> LegOrderAudit:
        d = json.loads(raw)
        for k in (
            "qty_native",
            "coins",
            "mid_price_coin_at_submit",
            "avg_fill_price_coin",
            "realized_slippage_pct",
            "fee_usd",
        ):
            d[k] = Decimal(str(d[k]))
        return cls(**d)


@dataclass(frozen=True)
class FundingCashflow:
    """对应规格书 9.1 节 `funding_cashflows`（存储在独立 Redis List `{ns}:funding_flows:{position_id}`）。"""

    position_id: str
    leg: str                     # "SHORT" | "LONG"
    venue: str
    symbol: str
    settlement_time_ms: int
    recorded_at_ms: int
    funding_rate: Decimal        # 原始费率小数，如 0.0010 表示 +0.10%
    mark_price_coin: Decimal
    coins: Decimal
    notional_usd: Decimal
    cashflow_usd: Decimal        # 正数=入账收租，负数=支出付租
    source: str = "SHADOW_SETTLEMENT"

    def to_json(self) -> str:
        return _serialize_decimals(asdict(self))

    @classmethod
    def from_json(cls, raw: str) -> FundingCashflow:
        d = json.loads(raw)
        for k in ("funding_rate", "mark_price_coin", "coins", "notional_usd", "cashflow_usd"):
            d[k] = Decimal(str(d[k]))
        return cls(**d)


@dataclass(frozen=True)
class AttributionSummary:
    active_count: int
    closed_count: int
    total_funding_usd: Decimal
    total_closed_price_pnl_usd: Decimal
    total_closed_fee_usd: Decimal
    total_closed_net_pnl_usd: Decimal
    active_funding_usd: Decimal
    active_entry_fee_usd: Decimal


class StrategyLedger:
    """策略私有域 Redis 账本管理器：与底座 `arb_scanner:orders` / `arb_scanner:positions` 严格隔离。"""

    SUBKEY_PAIRS = "pairs"
    SUBKEY_ACTIVE_IDS = "active_ids"
    SUBKEY_COOLDOWNS = "cooldowns"
    SUBKEY_SEQ = "seq"
    SUBKEY_SUMMARY = "latest_summary"

    def __init__(self, backend: KeyValueBackend) -> None:
        self.backend = backend

    @property
    def namespace(self) -> str:
        return self.backend.namespace

    def next_position_id(self, canonical_coin: str, now_ms: int) -> str:
        cur = int(self.backend.get(self.SUBKEY_SEQ) or "0") + 1
        self.backend.set(self.SUBKEY_SEQ, str(cur))
        ts_tag = datetime.fromtimestamp(now_ms / 1000.0, tz=timezone.utc).strftime("%Y%m%d-%H%M%S")
        return f"POS-{ts_tag}-{canonical_coin.upper()}-{cur:04d}"

    def save_position(self, pos: PairPosition) -> None:
        self.backend.hset(self.SUBKEY_PAIRS, pos.position_id, pos.to_json())
        if pos.status in ("OPENING", "ACTIVE", "CLOSING"):
            self.backend.sadd(self.SUBKEY_ACTIVE_IDS, pos.position_id)
        else:
            self.backend.srem(self.SUBKEY_ACTIVE_IDS, pos.position_id)

    def get_position(self, position_id: str) -> PairPosition | None:
        raw = self.backend.hget(self.SUBKEY_PAIRS, position_id)
        return PairPosition.from_json(raw) if raw else None

    def list_active_positions(self) -> list[PairPosition]:
        ids = self.backend.smembers(self.SUBKEY_ACTIVE_IDS)
        out: list[PairPosition] = []
        for pid in ids:
            pos = self.get_position(pid)
            if pos is not None and pos.status in ("OPENING", "ACTIVE", "CLOSING"):
                out.append(pos)
            else:
                self.backend.srem(self.SUBKEY_ACTIVE_IDS, pid)
        out.sort(key=lambda p: p.entry_time_ms)
        return out

    def list_all_positions(self) -> list[PairPosition]:
        raw_map = self.backend.hgetall(self.SUBKEY_PAIRS)
        out = [PairPosition.from_json(v) for v in raw_map.values()]
        out.sort(key=lambda p: p.entry_time_ms)
        return out

    def append_leg_audit(self, audit: LegOrderAudit) -> None:
        self.backend.rpush(f"leg_audits:{audit.position_id}", audit.to_json())

    def list_leg_audits(self, position_id: str) -> list[LegOrderAudit]:
        rows = self.backend.lrange(f"leg_audits:{position_id}", 0, -1)
        return [LegOrderAudit.from_json(r) for r in rows]

    def append_funding_flow(self, flow: FundingCashflow) -> None:
        self.backend.rpush(f"funding_flows:{flow.position_id}", flow.to_json())

    def list_funding_flows(self, position_id: str) -> list[FundingCashflow]:
        rows = self.backend.lrange(f"funding_flows:{position_id}", 0, -1)
        return [FundingCashflow.from_json(r) for r in rows]

    def set_cooldown(self, canonical_coin: str, expire_ts_ms: int) -> None:
        self.backend.hset(self.SUBKEY_COOLDOWNS, canonical_coin.upper(), str(expire_ts_ms))

    def active_cooldown_coins(self, now_ms: int) -> set[str]:
        raw = self.backend.hgetall(self.SUBKEY_COOLDOWNS)
        active: set[str] = set()
        for coin, exp_str in raw.items():
            try:
                exp_ms = int(exp_str)
            except ValueError:
                continue
            if exp_ms > now_ms:
                active.add(coin.upper())
            else:
                self.backend.hdel(self.SUBKEY_COOLDOWNS, coin)
        return active

    def save_runtime_summary(self, summary: dict[str, Any]) -> None:
        self.backend.set(self.SUBKEY_SUMMARY, _serialize_decimals(summary))

    def load_runtime_summary(self) -> dict[str, Any] | None:
        raw = self.backend.get(self.SUBKEY_SUMMARY)
        return json.loads(raw) if raw else None

    def compute_attribution(self) -> AttributionSummary:
        all_pos = self.list_all_positions()
        active = [p for p in all_pos if p.status in ("OPENING", "ACTIVE", "CLOSING")]
        closed = [p for p in all_pos if p.status == "CLOSED"]
        zero = Decimal("0")
        return AttributionSummary(
            active_count=len(active),
            closed_count=len(closed),
            total_funding_usd=sum((p.realized_funding_usd for p in all_pos), zero),
            total_closed_price_pnl_usd=sum((p.realized_price_pnl_usd for p in closed), zero),
            total_closed_fee_usd=sum((p.realized_fee_usd for p in closed), zero),
            total_closed_net_pnl_usd=sum((p.net_pnl_usd for p in closed), zero),
            active_funding_usd=sum((p.realized_funding_usd for p in active), zero),
            active_entry_fee_usd=sum((p.entry_fee_usd for p in active), zero),
        )


def format_utc_ts(ts_ms: int) -> str:
    return _utc_iso(ts_ms)
