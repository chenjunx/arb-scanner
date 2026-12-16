from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, ROUND_FLOOR, ROUND_HALF_UP
from typing import Iterable

from .config import normalize_exchange_id

# 按规格书 3.1 节前缀长度降序匹配乘数前缀
_MULTIPLIER_PREFIXES: tuple[tuple[str, Decimal], ...] = (
    ("1000000", Decimal("1000000")),
    ("1M", Decimal("1000000")),
    ("100000", Decimal("100000")),
    ("10000", Decimal("10000")),
    ("1000", Decimal("1000")),
    ("100", Decimal("100")),
    ("10", Decimal("10")),
)


def strip_multiplier_prefix(raw_base: str) -> tuple[str, Decimal]:
    """剥离合约 Base Symbol 中的乘数前缀（不含同所共存检查）。

    例如:
    - `'1000PEPE'` -> `('PEPE', Decimal('1000'))`
    - `'1MBABYDOGE'` -> `('BABYDOGE', Decimal('1000000'))`
    - `'1INCH'` -> `('1INCH', Decimal('1'))`
    """
    upper = raw_base.strip().upper()
    for prefix, mult in _MULTIPLIER_PREFIXES:
        if upper.startswith(prefix):
            core = upper[len(prefix) :]
            if core and not core[0].isdigit():
                return core, mult
    return upper, Decimal("1")


def resolve_canonical_coin(raw_base: str, same_venue_raw_bases: frozenset[str] | set[str]) -> tuple[str, Decimal]:
    """结合同所共存否决规则解析 `(canonical_coin, prefix_multiplier)`。

    规格书 3.1 节：若同一家交易所同时存在 `1000X` 和 `X` 两个独立合约（如 `1000CAT` 与 `CAT`），
    严禁自动剥离合并，必须视为两个独立币种。
    """
    upper = raw_base.strip().upper()
    core, mult = strip_multiplier_prefix(upper)
    if mult > Decimal("1") and core in same_venue_raw_bases:
        return upper, Decimal("1")
    return core, mult


def _clean_dec(d: Decimal) -> Decimal:
    """去除小数末尾多余的 0，但严禁把整数转成 8E+4 科学计数法，确保人眼核对与后续下单字符串 100% 精确。"""
    norm = d.normalize()
    _, _, exp = norm.as_tuple()
    if isinstance(exp, int) and exp > 0:
        return norm.quantize(Decimal("1"))
    return norm


def build_venue_base_set(raw_bases: Iterable[str]) -> frozenset[str]:
    return frozenset(b.strip().upper() for b in raw_bases)


def is_blacklisted_contract(
    canonical_coin: str,
    raw_base: str,
    venue: str,
    blacklist: frozenset[tuple[str, str]],
) -> bool:
    norm_venue = normalize_exchange_id(venue)
    return (canonical_coin.upper(), norm_venue) in blacklist or (raw_base.upper(), norm_venue) in blacklist


def format_native_perp_symbol(venue: str, base: str, quote: str = "USDT") -> str:
    """还原交易所终端显示的原生合约名，方便人工抽检核对。"""
    norm = normalize_exchange_id(venue)
    b = base.upper()
    q = quote.upper()
    if norm == "okx_futures":
        return f"{b}-{q}-SWAP"
    if norm == "gate_futures":
        return f"{b}_{q}"
    return f"{b}{q}"


def native_qty_unit_label(venue: str, raw_base: str) -> str:
    """原生下单数量的单位说明（OKX/Gate 为“张”，Binance/Bitget 为合约 base 单位）。"""
    norm = normalize_exchange_id(venue)
    if norm in ("okx_futures", "gate_futures"):
        return "张"
    return raw_base.upper()


@dataclass(frozen=True)
class NormalizedContract:
    venue: str
    symbol: str                  # 内部标准名，如 "1000PEPE/USDT" 或 "PEPE/USDT"
    native_symbol: str           # 交易所原生名，如 "1000PEPEUSDT" / "PEPE-USDT-SWAP" / "PEPE_USDT"
    raw_base: str
    quote: str
    canonical_coin: str
    prefix_mult: Decimal         # M_E
    contract_size: Decimal       # C_{sz, E} (1 张包含多少合约 base 单位; Binance/Bitget=1, Gate/OKX=面值)
    coins_per_native_unit: Decimal  # U_{coin, E} = C_{sz, E} * M_E (1 原生下单单位对应多少真实底层币)
    mark_price_raw: Decimal
    index_price_raw: Decimal
    mark_price_coin: Decimal     # P_{mark} / M_E
    index_price_coin: Decimal    # P_{index} / M_E
    quote_volume_24h: Decimal
    is_trading: bool
    min_notional_usdt: Decimal
    lot_step: Decimal            # 原生下单最小步进 (张 或 base 单位)
    min_qty: Decimal             # 原生最小下单量 (张 或 base 单位)
    price_tick: Decimal
    maker_bps: Decimal
    taker_bps: Decimal


@dataclass(frozen=True)
class MatchedOrderPlan:
    qty_short_native: Decimal    # 空头所原生下单量（OKX/Gate 为张数，Binance/Bitget 为合约 base 数）
    qty_long_native: Decimal     # 多头所原生下单量
    qty_short_base: Decimal      # 传给 StrategyContext.submit_*_order 的内部 base_qty
    qty_long_base: Decimal       # 传给 StrategyContext.submit_*_order 的内部 base_qty
    coins_short: Decimal         # 空头腿锁定的真实底层币数量
    coins_long: Decimal          # 多头腿锁定的真实底层币数量
    matched_coins: Decimal       # 双腿平均底层币数量
    coin_mismatch_pct: Decimal   # 双腿底层币数偏差百分比 (%)
    notional_short_usd: Decimal  # 空头腿名义市值 (USDT)
    notional_long_usd: Decimal   # 多头腿名义市值 (USDT)


def compute_matched_order_contracts(
    *,
    slot_total_usd: Decimal,
    price_coin_short: Decimal,
    price_coin_long: Decimal,
    lot_step_short: Decimal,
    lot_step_long: Decimal,
    min_qty_short: Decimal,
    min_qty_long: Decimal,
    coins_per_native_short: Decimal,
    coins_per_native_long: Decimal,
    contract_size_short: Decimal = Decimal("1"),
    contract_size_long: Decimal = Decimal("1"),
    min_notional_short: Decimal = Decimal("5"),
    min_notional_long: Decimal = Decimal("5"),
    max_coin_mismatch_pct: Decimal = Decimal("1.0"),
) -> MatchedOrderPlan | None:
    """严格遵循规格书 3.3 节计算双腿等底层币量凑整下单计划（全 `Decimal` 无浮点误差）。"""
    if (
        slot_total_usd <= 0
        or price_coin_short <= 0
        or price_coin_long <= 0
        or lot_step_short <= 0
        or lot_step_long <= 0
        or coins_per_native_short <= 0
        or coins_per_native_long <= 0
    ):
        return None

    unit_coin_short = lot_step_short * coins_per_native_short
    unit_coin_long = lot_step_long * coins_per_native_long

    target_coins = slot_total_usd / (price_coin_short + price_coin_long)

    if unit_coin_short >= unit_coin_long:
        n_steps_s = int((target_coins / unit_coin_short).to_integral_value(rounding=ROUND_FLOOR))
        if n_steps_s <= 0:
            return None
        coins_s = Decimal(n_steps_s) * unit_coin_short
        n_steps_l = max(1, int((coins_s / unit_coin_long).to_integral_value(rounding=ROUND_HALF_UP)))
        coins_l = Decimal(n_steps_l) * unit_coin_long
    else:
        n_steps_l = int((target_coins / unit_coin_long).to_integral_value(rounding=ROUND_FLOOR))
        if n_steps_l <= 0:
            return None
        coins_l = Decimal(n_steps_l) * unit_coin_long
        n_steps_s = max(1, int((coins_l / unit_coin_short).to_integral_value(rounding=ROUND_HALF_UP)))
        coins_s = Decimal(n_steps_s) * unit_coin_short

    min_coins = min(coins_s, coins_l)
    if min_coins <= 0:
        return None
    mismatch_pct = (abs(coins_s - coins_l) / min_coins) * Decimal("100")
    if mismatch_pct > max_coin_mismatch_pct:
        return None

    qty_short_native = _clean_dec(Decimal(n_steps_s) * lot_step_short)
    qty_long_native = _clean_dec(Decimal(n_steps_l) * lot_step_long)
    if qty_short_native < min_qty_short or qty_long_native < min_qty_long:
        return None

    notional_s = coins_s * price_coin_short
    notional_l = coins_l * price_coin_long
    if notional_s < min_notional_short or notional_l < min_notional_long:
        return None

    return MatchedOrderPlan(
        qty_short_native=qty_short_native,
        qty_long_native=qty_long_native,
        qty_short_base=_clean_dec(qty_short_native * contract_size_short),
        qty_long_base=_clean_dec(qty_long_native * contract_size_long),
        coins_short=_clean_dec(coins_s),
        coins_long=_clean_dec(coins_l),
        matched_coins=_clean_dec((coins_s + coins_l) / Decimal("2")),
        coin_mismatch_pct=mismatch_pct,
        notional_short_usd=notional_s,
        notional_long_usd=notional_l,
    )
