from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

from .config import StrategyConfig, display_exchange_name
from .contracts import (
    MatchedOrderPlan,
    NormalizedContract,
    build_venue_base_set,
    compute_matched_order_contracts,
    format_native_perp_symbol,
    is_blacklisted_contract,
    resolve_canonical_coin,
)

HOUR_MS = 3_600_000
HUNDRED = Decimal("100")
ZERO = Decimal("0")


@dataclass(frozen=True)
class FundingPrediction:
    symbol: str
    raw_rate: Decimal            # 单次原始结算费率小数 (如 0.0010 表示 +0.10%)
    next_funding_time_ms: int
    interval_hours: int          # {1, 2, 4, 8}

    @property
    def raw_rate_pct(self) -> Decimal:
        return self.raw_rate * HUNDRED

    def rate_8h_pct(self, interval_override: int | None = None) -> Decimal:
        iv = interval_override if (interval_override and interval_override > 0) else self.interval_hours
        iv = iv if iv > 0 else 8
        return self.raw_rate * (Decimal(8) / Decimal(iv)) * HUNDRED


@dataclass(frozen=True)
class G7WindowResult:
    passed: bool
    hours_to_first_event: Decimal
    first_net_pct: Decimal
    window_cum_net_pct: Decimal
    reason: str = ""


def evaluate_funding_window_g7(
    *,
    now_ms: int,
    short_pred: FundingPrediction,
    long_pred: FundingPrediction,
    max_window_hours: Decimal,
) -> G7WindowResult:
    """规格书 G7（兼容异周期 1h/2h/4h/8h 结算窗口）：
    在 `(now_ms, now_ms + max_window_hours]` 窗口内推演双腿结算事件（按分钟桶聚合吸收毫秒级时钟误差）：
    1. 窗口内必须至少有 1 次结算事件；
    2. 最早到来的第一笔结算净收租必须 `> 0`（严禁先进场替多头腿白付一笔租金）；
    3. 窗口内累计净收租必须 `> 0`。
    """
    horizon_ms = now_ms + int(max_window_hours * Decimal(HOUR_MS))
    if horizon_ms <= now_ms:
        return G7WindowResult(False, Decimal("999"), ZERO, ZERO, "window_hours<=0")

    def _project_events(pred: FundingPrediction, sign: Decimal) -> list[tuple[int, Decimal]]:
        iv_h = pred.interval_hours if pred.interval_hours > 0 else 8
        iv_ms = iv_h * HOUR_MS
        t = pred.next_funding_time_ms
        if t <= 0:
            return []
        if t <= now_ms:
            steps = (now_ms - t) // iv_ms + 1
            t += steps * iv_ms
        events: list[tuple[int, Decimal]] = []
        cash_pct = sign * pred.raw_rate_pct
        while now_ms < t <= horizon_ms:
            # 按整分钟桶对齐，避免两所同一整点结算时间戳相差几毫秒被拆成先后两笔
            minute_bucket = ((t + 30_000) // 60_000) * 60_000
            events.append((minute_bucket, cash_pct))
            t += iv_ms
        return events

    # 空头腿正费率 = 收租 (+raw_S); 多头腿正费率 = 付租 (-raw_L)
    buckets: dict[int, Decimal] = {}
    for ts_b, pct in _project_events(short_pred, Decimal("1")):
        buckets[ts_b] = buckets.get(ts_b, ZERO) + pct
    for ts_b, pct in _project_events(long_pred, Decimal("-1")):
        buckets[ts_b] = buckets.get(ts_b, ZERO) + pct

    if not buckets:
        # 计算距离最近一次结算还要多久以便诊断展示
        next_times = [
            t
            for t in (short_pred.next_funding_time_ms, long_pred.next_funding_time_ms)
            if t > now_ms
        ]
        hrs = (
            Decimal(min(next_times) - now_ms) / Decimal(HOUR_MS)
            if next_times
            else Decimal("999")
        )
        return G7WindowResult(False, hrs, ZERO, ZERO, f"next_settlement={hrs:.2f}h>{max_window_hours}h")

    ordered = sorted(buckets.items(), key=lambda kv: kv[0])
    first_ts, first_net = ordered[0]
    hrs_first = max(ZERO, Decimal(first_ts - now_ms) / Decimal(HOUR_MS))
    cum_net = sum((v for _, v in ordered), ZERO)

    if first_net <= ZERO:
        return G7WindowResult(
            False,
            hrs_first,
            first_net,
            cum_net,
            f"first_event_net={first_net:+.4f}%<=0",
        )
    if cum_net <= ZERO:
        return G7WindowResult(
            False,
            hrs_first,
            first_net,
            cum_net,
            f"window_cum_net={cum_net:+.4f}%<=0",
        )
    return G7WindowResult(True, hrs_first, first_net, cum_net)


def compute_realized_prev_8h_pct(
    records: list[Any],
    *,
    now_ms: int,
    interval_hours: int,
) -> tuple[Decimal | None, int | None]:
    """计算过去 `[t0 - 8h, t0)` 窗口内已结算的资金费率之和（百分比 `%`），并推算历史间隔小时数。"""
    if not records:
        return None, None

    ordered = sorted(records, key=lambda r: int(r.funding_time_ms))
    inferred_iv: int | None = None
    if len(ordered) >= 2:
        diff_h = round((int(ordered[-1].funding_time_ms) - int(ordered[-2].funding_time_ms)) / HOUR_MS)
        if diff_h in (1, 2, 4, 8):
            inferred_iv = int(diff_h)

    eff_iv = interval_hours if interval_hours in (1, 2, 4, 8) else (inferred_iv or 8)
    max_settlements = max(1, 8 // eff_iv)
    # 留 120s 下界缓冲吸收整点时间戳抖动，同时按 max_settlements 截断绝不双计两轮 8h 结算
    lower_ms = now_ms - 8 * HOUR_MS - 120_000
    in_window = [
        Decimal(str(r.rate_str)) * HUNDRED
        for r in ordered
        if lower_ms < int(r.funding_time_ms) <= now_ms
    ]
    if not in_window:
        return None, inferred_iv
    selected = in_window[-max_settlements:]
    return sum(selected, ZERO), inferred_iv


@dataclass(frozen=True)
class ArbitrageCandidate:
    canonical_coin: str
    short_leg: NormalizedContract
    long_leg: NormalizedContract
    short_pred: FundingPrediction
    long_pred: FundingPrediction
    index_diff_pct: Decimal
    short_fr_8h_pct: Decimal
    long_fr_8h_pct: Decimal
    delta_fr_t0_8h_pct: Decimal
    delta_fr_prev_8h_pct: Decimal
    hours_to_next_funding: Decimal
    first_settlement_net_pct: Decimal
    window_cum_net_pct: Decimal
    mid_coin_short: Decimal
    mid_coin_long: Decimal
    spread_open_pct: Decimal
    top10_bid_short_usd: Decimal
    top10_ask_long_usd: Decimal
    vwap_coin_bid_short: Decimal
    vwap_coin_ask_long: Decimal
    slip_taker_short_pct: Decimal
    slip_taker_long_pct: Decimal
    thin_leg: str                # "short" | "long"
    cost_4leg_maker_taker_pct: Decimal
    cost_4leg_double_taker_pct: Decimal
    active_cost_4leg_pct: Decimal
    gross_edge_pct: Decimal
    net_edge_score_pct: Decimal
    order_plan: MatchedOrderPlan


@dataclass(frozen=True)
class NearMissRecord:
    canonical_coin: str
    short_venue: str
    short_native_symbol: str
    long_venue: str
    long_native_symbol: str
    delta_fr_t0_8h_pct: Decimal
    failed_gate: str
    detail: str


@dataclass
class FunnelStats:
    venue_contract_counts: dict[str, int] = field(default_factory=dict)
    venue_trading_counts: dict[str, int] = field(default_factory=dict)
    venue_funding_counts: dict[str, int] = field(default_factory=dict)
    venue_errors: dict[str, str] = field(default_factory=dict)
    cross_venue_coins: int = 0
    total_directed_pairs: int = 0
    rejected_g1_blacklist_or_status: int = 0
    rejected_g1_index_price: int = 0
    rejected_g2_macro_qvol: int = 0
    rejected_g3_active_or_cooldown: int = 0
    rejected_g4_t0_fr: int = 0
    rejected_g7_window: int = 0
    passed_coarse_stage: int = 0
    rejected_g4_prev_confirm: int = 0
    rejected_orderbook_error: int = 0
    rejected_g2_micro_depth: int = 0
    rejected_g5_spread: int = 0
    rejected_lot_matching: int = 0
    rejected_g6_cost_coverage: int = 0
    passed_all_gates_pairs: int = 0
    passed_unique_coins: int = 0
    selected_slots: int = 0


@dataclass(frozen=True)
class ScanReport:
    scan_ts_ms: int
    elapsed_ms: int
    stats: FunnelStats
    selected_candidates: list[ArbitrageCandidate]
    overflow_candidates: list[ArbitrageCandidate]
    near_misses: list[NearMissRecord]


def normalize_venue_snapshots(
    venue: str,
    raw_snapshots: list[Any],
    config: StrategyConfig,
) -> dict[str, list[NormalizedContract]]:
    """标准化单个交易所的全部合约快照（含同所 `1000X`/`X` 共存否决与自定义费率覆盖）。"""
    quote_filter = config.quote_currency.upper()
    filtered = [s for s in raw_snapshots if str(s.quote).upper() == quote_filter]
    base_set = build_venue_base_set(str(s.base) for s in filtered)
    fee_override = config.execution.fee_overrides_bps.get(venue)

    by_coin: dict[str, list[NormalizedContract]] = {}
    for s in filtered:
        raw_base = str(s.base).upper()
        quote = str(s.quote).upper()
        canonical_coin, prefix_mult = resolve_canonical_coin(raw_base, base_set)
        c_sz = Decimal(str(s.spec.contract_size))
        coins_per_native = c_sz * prefix_mult
        mark_raw = Decimal(str(s.mark_price_str))
        idx_raw = Decimal(str(s.index_price_str))
        if mark_raw <= ZERO or idx_raw <= ZERO or c_sz <= ZERO:
            continue

        if fee_override is not None:
            maker_bps, taker_bps = fee_override
        else:
            maker_bps = Decimal(str(s.fee.maker_bps_str))
            taker_bps = Decimal(str(s.fee.taker_bps_str))

        norm = NormalizedContract(
            venue=venue,
            symbol=str(s.symbol),
            native_symbol=format_native_perp_symbol(venue, raw_base, quote),
            raw_base=raw_base,
            quote=quote,
            canonical_coin=canonical_coin,
            prefix_mult=prefix_mult,
            contract_size=c_sz,
            coins_per_native_unit=coins_per_native,
            mark_price_raw=mark_raw,
            index_price_raw=idx_raw,
            mark_price_coin=mark_raw / prefix_mult,
            index_price_coin=idx_raw / prefix_mult,
            quote_volume_24h=Decimal(str(s.quote_volume_24h_str)),
            is_trading=bool(s.is_trading),
            min_notional_usdt=Decimal(str(s.min_notional_usdt_str)),
            lot_step=Decimal(str(s.qty_step_str)),
            min_qty=Decimal(str(s.min_qty_str)),
            price_tick=Decimal(str(s.price_tick_str)),
            maker_bps=maker_bps,
            taker_bps=taker_bps,
        )
        by_coin.setdefault(canonical_coin, []).append(norm)
    return by_coin


def run_full_market_scan(
    ctx: Any,
    config: StrategyConfig,
    *,
    active_coins: set[str] | frozenset[str] = frozenset(),
    cooldown_coins: set[str] | frozenset[str] = frozenset(),
    occupied_slots: int = 0,
) -> ScanReport:
    """执行一轮完整的四所公开行情全市场 G1~G7 套利信号扫描（纯只读，绝不发单）。"""
    start_ms = int(ctx.now_ms())
    stats = FunnelStats()

    # 1. 并发拉取四所全量市场快照 + 下一期预测资金费率（GIL 在 Rust HTTP 等待期间已释放）
    contracts_by_coin: dict[str, list[NormalizedContract]] = {}
    pred_by_venue_sym: dict[tuple[str, str], FundingPrediction] = {}

    def _call_with_retry(fn: Any, *args: Any, retries: int = 1) -> Any:
        last_err: Exception | None = None
        for _ in range(retries + 1):
            try:
                return fn(*args)
            except Exception as exc:
                last_err = exc
                # 地区限制等确定性业务错误不无意义重试
                if "restricted location" in str(exc).lower():
                    break
        assert last_err is not None
        raise last_err

    def _fetch_one_venue(venue: str) -> tuple[str, list[Any] | None, list[Any] | None, str | None]:
        try:
            snaps = _call_with_retry(ctx.perpetual_market_snapshots, venue)
            preds = _call_with_retry(ctx.predicted_funding_rates, venue)
            return venue, snaps, preds, None
        except Exception as exc:
            return venue, None, None, str(exc)

    with ThreadPoolExecutor(max_workers=max(1, len(config.enabled_venues))) as pool:
        fetched = list(pool.map(_fetch_one_venue, config.enabled_venues))

    for venue, snaps, preds, err in fetched:
        if err is not None or snaps is None or preds is None:
            stats.venue_contract_counts[venue] = 0
            stats.venue_trading_counts[venue] = 0
            stats.venue_funding_counts[venue] = 0
            stats.venue_errors[venue] = err or "unknown_error"
            continue

        stats.venue_contract_counts[venue] = len(snaps)
        stats.venue_trading_counts[venue] = sum(1 for s in snaps if s.is_trading)
        stats.venue_funding_counts[venue] = len(preds)

        for p in preds:
            pred_by_venue_sym[(venue, str(p.symbol))] = FundingPrediction(
                symbol=str(p.symbol),
                raw_rate=Decimal(str(p.rate_str)),
                next_funding_time_ms=int(p.next_funding_time_ms),
                interval_hours=int(p.funding_interval_hours),
            )

        venue_by_coin = normalize_venue_snapshots(venue, snaps, config)
        for coin, items in venue_by_coin.items():
            contracts_by_coin.setdefault(coin, []).extend(items)

    now_ms = int(ctx.now_ms())
    single_leg_usd = config.capital.single_leg_usd
    slot_total_usd = config.capital.slot_total_usd
    min_top10_usd = config.liquidity.min_top10_depth_mult * single_leg_usd

    # 记录未通过后续门卫但高费率的活跃流动性币对，方便无信号时段诊断观察
    near_miss_pool: list[NearMissRecord] = []

    def _record_near_miss(
        coin: str,
        s_leg: NormalizedContract,
        l_leg: NormalizedContract,
        d_fr_t0: Decimal,
        gate: str,
        detail: str,
    ) -> None:
        if d_fr_t0 <= ZERO:
            return
        near_miss_pool.append(
            NearMissRecord(
                canonical_coin=coin,
                short_venue=display_exchange_name(s_leg.venue),
                short_native_symbol=s_leg.native_symbol,
                long_venue=display_exchange_name(l_leg.venue),
                long_native_symbol=l_leg.native_symbol,
                delta_fr_t0_8h_pct=d_fr_t0,
                failed_gate=gate,
                detail=detail,
            )
        )

    # 2. 阶段 A：全内存毫秒级粗筛 (G1 -> G2-宏观 -> G4-t0 -> G7)
    coarse_survivors: list[
        tuple[
            str,
            NormalizedContract,
            NormalizedContract,
            FundingPrediction,
            FundingPrediction,
            Decimal,
            Decimal,
            Decimal,
            Decimal,
            G7WindowResult,
        ]
    ] = []

    for coin, legs in contracts_by_coin.items():
        venues_present = {leg.venue for leg in legs}
        if len(venues_present) < 2:
            continue
        stats.cross_venue_coins += 1

        # 同一币种枚举所有跨所配对，按 t0 8h 等效费率确定空头所 S 与多头所 L
        n = len(legs)
        for i in range(n):
            for j in range(i + 1, n):
                a = legs[i]
                b = legs[j]
                if a.venue == b.venue:
                    continue
                pred_a = pred_by_venue_sym.get((a.venue, a.symbol))
                pred_b = pred_by_venue_sym.get((b.venue, b.symbol))
                if pred_a is None or pred_b is None:
                    continue

                stats.total_directed_pairs += 1
                fr_a = pred_a.rate_8h_pct()
                fr_b = pred_b.rate_8h_pct()
                if fr_a >= fr_b:
                    s_leg, l_leg = a, b
                    s_pred, l_pred = pred_a, pred_b
                    s_fr_8h, l_fr_8h = fr_a, fr_b
                else:
                    s_leg, l_leg = b, a
                    s_pred, l_pred = pred_b, pred_a
                    s_fr_8h, l_fr_8h = fr_b, fr_a
                delta_fr_t0 = s_fr_8h - l_fr_8h

                # G1-a: 静态黑名单与 TRADING 状态
                if (
                    not s_leg.is_trading
                    or not l_leg.is_trading
                    or is_blacklisted_contract(
                        coin, s_leg.raw_base, s_leg.venue, config.liquidity.static_blacklist_pairs
                    )
                    or is_blacklisted_contract(
                        coin, l_leg.raw_base, l_leg.venue, config.liquidity.static_blacklist_pairs
                    )
                ):
                    stats.rejected_g1_blacklist_or_status += 1
                    continue

                # G1-b: 实时现货指数价一致性硬校验 (防同名异币 / 异源指数)
                min_idx = min(s_leg.index_price_coin, l_leg.index_price_coin)
                if min_idx <= ZERO:
                    stats.rejected_g1_index_price += 1
                    continue
                idx_diff_pct = (abs(s_leg.index_price_coin - l_leg.index_price_coin) / min_idx) * HUNDRED
                if idx_diff_pct > config.liquidity.max_index_price_diff_pct:
                    stats.rejected_g1_index_price += 1
                    continue

                # G2-宏观: 双所 24h USDT 成交额门槛
                min_qvol = min(s_leg.quote_volume_24h, l_leg.quote_volume_24h)
                if min_qvol < config.liquidity.min_24h_qvol_usd:
                    stats.rejected_g2_macro_qvol += 1
                    continue

                # G3-币种去重与冷却拦截: 已持仓或处于防爆/止损冷却期的币种禁止重复开仓
                if coin in active_coins or coin in cooldown_coins:
                    stats.rejected_g3_active_or_cooldown += 1
                    continue

                # G4-t0: 当期 8h 等效费率差门槛
                if delta_fr_t0 < config.gates.enter_fr_8h_pct:
                    stats.rejected_g4_t0_fr += 1
                    _record_near_miss(
                        coin,
                        s_leg,
                        l_leg,
                        delta_fr_t0,
                        "G4_t0",
                        f"ΔFR_t0={delta_fr_t0:+.3f}% < {config.gates.enter_fr_8h_pct:.2f}%",
                    )
                    continue

                # G7: 距离下次净正向收租结算窗口 <= 2.5h
                g7 = evaluate_funding_window_g7(
                    now_ms=now_ms,
                    short_pred=s_pred,
                    long_pred=l_pred,
                    max_window_hours=config.gates.max_hours_to_next_funding,
                )
                if not g7.passed:
                    stats.rejected_g7_window += 1
                    _record_near_miss(coin, s_leg, l_leg, delta_fr_t0, "G7_window", g7.reason)
                    continue

                coarse_survivors.append(
                    (
                        coin,
                        s_leg,
                        l_leg,
                        s_pred,
                        l_pred,
                        idx_diff_pct,
                        s_fr_8h,
                        l_fr_8h,
                        delta_fr_t0,
                        g7,
                    )
                )

    stats.passed_coarse_stage = len(coarse_survivors)

    # 3. 阶段 B：仅对粗筛幸存的少量候选按需查 t-1 历史费率与 Top 20 盘口（带单轮缓存）
    recent_fr_cache: dict[tuple[str, str], tuple[Decimal | None, int | None]] = {}
    book_cache: dict[tuple[str, str], Any] = {}

    def _get_prev_8h_fr(leg: NormalizedContract, pred: FundingPrediction) -> tuple[Decimal | None, int | None]:
        key = (leg.venue, leg.symbol)
        if key not in recent_fr_cache:
            try:
                recs = ctx.recent_funding_rates(leg.venue, leg.symbol, 12)
                recent_fr_cache[key] = compute_realized_prev_8h_pct(
                    recs,
                    now_ms=now_ms,
                    interval_hours=pred.interval_hours,
                )
            except Exception:
                recent_fr_cache[key] = (None, None)
        return recent_fr_cache[key]

    def _get_order_book(leg: NormalizedContract) -> Any | None:
        key = (leg.venue, leg.symbol)
        if key not in book_cache:
            try:
                book_cache[key] = ctx.fetch_order_book(leg.venue, leg.symbol, 20)
            except Exception:
                book_cache[key] = None
        return book_cache[key]

    passed_pairs: list[ArbitrageCandidate] = []

    for (
        coin,
        s_leg,
        l_leg,
        s_pred,
        l_pred,
        idx_diff_pct,
        s_fr_8h,
        l_fr_8h,
        delta_fr_t0,
        g7,
    ) in coarse_survivors:
        # G4-t-1: 前 8h 同向已实现费率差持续确认
        if config.gates.require_confirm_2p:
            prev_s, _ = _get_prev_8h_fr(s_leg, s_pred)
            prev_l, _ = _get_prev_8h_fr(l_leg, l_pred)
            if prev_s is None or prev_l is None:
                stats.rejected_g4_prev_confirm += 1
                _record_near_miss(coin, s_leg, l_leg, delta_fr_t0, "G4_prev", "missing_funding_history")
                continue
            delta_fr_prev = prev_s - prev_l
            if delta_fr_prev < config.gates.prev_confirm_fr_8h_pct:
                stats.rejected_g4_prev_confirm += 1
                _record_near_miss(
                    coin,
                    s_leg,
                    l_leg,
                    delta_fr_t0,
                    "G4_prev",
                    f"ΔFR_t-1={delta_fr_prev:+.3f}% < {config.gates.prev_confirm_fr_8h_pct:.2f}%",
                )
                continue
        else:
            delta_fr_prev = ZERO

        # 按需拉取两所 REST Top 20 盘口
        s_book = _get_order_book(s_leg)
        l_book = _get_order_book(l_leg)
        if s_book is None or l_book is None:
            stats.rejected_orderbook_error += 1
            _record_near_miss(coin, s_leg, l_leg, delta_fr_t0, "Orderbook", "fetch_order_book_failed")
            continue

        s_bb = s_book.best_bid_str
        s_ba = s_book.best_ask_str
        l_bb = l_book.best_bid_str
        l_ba = l_book.best_ask_str
        if s_bb is None or s_ba is None or l_bb is None or l_ba is None:
            stats.rejected_orderbook_error += 1
            _record_near_miss(coin, s_leg, l_leg, delta_fr_t0, "Orderbook", "empty_bbo")
            continue

        # G2-微观: 前 10 档累计挂单金额 >= 5 * S_leg
        top10_bid_s = Decimal(s_book.top_notional_usdt("bids", 10, str(s_leg.contract_size)))
        top10_ask_l = Decimal(l_book.top_notional_usdt("asks", 10, str(l_leg.contract_size)))
        if top10_bid_s < min_top10_usd or top10_ask_l < min_top10_usd:
            stats.rejected_g2_micro_depth += 1
            _record_near_miss(
                coin,
                s_leg,
                l_leg,
                delta_fr_t0,
                "G2_micro",
                f"top10 S=${top10_bid_s:.0f}/L=${top10_ask_l:.0f} < ${min_top10_usd:.0f}",
            )
            continue

        # G5: 顺风进场基差区间保护 (+0.05% ~ +5.00%)
        mid_coin_s = ((Decimal(s_bb[0]) + Decimal(s_ba[0])) / Decimal("2")) / s_leg.prefix_mult
        mid_coin_l = ((Decimal(l_bb[0]) + Decimal(l_ba[0])) / Decimal("2")) / l_leg.prefix_mult
        if mid_coin_s <= ZERO or mid_coin_l <= ZERO:
            stats.rejected_orderbook_error += 1
            continue
        spread_open_pct = ((mid_coin_s - mid_coin_l) / mid_coin_l) * HUNDRED
        if spread_open_pct < config.gates.min_entry_spread_pct or spread_open_pct > config.gates.max_entry_spread_pct:
            stats.rejected_g5_spread += 1
            _record_near_miss(
                coin,
                s_leg,
                l_leg,
                delta_fr_t0,
                "G5_spread",
                f"spread={spread_open_pct:+.3f}% not in [{config.gates.min_entry_spread_pct:+.2f}%, {config.gates.max_entry_spread_pct:+.2f}%]",
            )
            continue

        # 严格等币量张数凑整校验 (误差 <= 1.0% + 最小下单量 + 最小名义金额)
        order_plan = compute_matched_order_contracts(
            slot_total_usd=slot_total_usd,
            price_coin_short=mid_coin_s,
            price_coin_long=mid_coin_l,
            lot_step_short=s_leg.lot_step,
            lot_step_long=l_leg.lot_step,
            min_qty_short=s_leg.min_qty,
            min_qty_long=l_leg.min_qty,
            coins_per_native_short=s_leg.coins_per_native_unit,
            coins_per_native_long=l_leg.coins_per_native_unit,
            contract_size_short=s_leg.contract_size,
            contract_size_long=l_leg.contract_size,
            min_notional_short=s_leg.min_notional_usdt,
            min_notional_long=l_leg.min_notional_usdt,
            max_coin_mismatch_pct=config.liquidity.max_coin_lot_mismatch_pct,
        )
        if order_plan is None:
            stats.rejected_lot_matching += 1
            _record_near_miss(coin, s_leg, l_leg, delta_fr_t0, "LotMatch", "coin_lot_mismatch_or_below_min")
            continue

        # G6: 穿透 Top 20 盘口计算真实吃单滑点与四笔来回总摩擦 1.25x 覆盖
        vwap_bid_s_raw_str = s_book.vwap_sell_notional(str(single_leg_usd), str(s_leg.contract_size))
        vwap_ask_l_raw_str = l_book.vwap_buy_notional(str(single_leg_usd), str(l_leg.contract_size))
        if vwap_bid_s_raw_str is None or vwap_ask_l_raw_str is None:
            stats.rejected_g2_micro_depth += 1
            _record_near_miss(coin, s_leg, l_leg, delta_fr_t0, "G2_sweep", "top20_insufficient_for_single_leg")
            continue

        vwap_coin_s = Decimal(vwap_bid_s_raw_str) / s_leg.prefix_mult
        vwap_coin_l = Decimal(vwap_ask_l_raw_str) / l_leg.prefix_mult
        slip_s_pct = max(ZERO, ((mid_coin_s - vwap_coin_s) / mid_coin_s) * HUNDRED)
        slip_l_pct = max(ZERO, ((vwap_coin_l - mid_coin_l) / mid_coin_l) * HUNDRED)

        fee_maker_s_pct = s_leg.maker_bps / HUNDRED
        fee_taker_s_pct = s_leg.taker_bps / HUNDRED
        fee_maker_l_pct = l_leg.maker_bps / HUNDRED
        fee_taker_l_pct = l_leg.taker_bps / HUNDRED

        cost_double_taker_pct = Decimal("2") * (fee_taker_s_pct + fee_taker_l_pct + slip_s_pct + slip_l_pct)
        if slip_s_pct >= slip_l_pct:
            thin_leg = "short"
            cost_maker_taker_pct = Decimal("2") * (
                fee_maker_s_pct + fee_taker_l_pct + slip_l_pct + Decimal("0.01")
            )
        else:
            thin_leg = "long"
            cost_maker_taker_pct = Decimal("2") * (
                fee_maker_l_pct + fee_taker_s_pct + slip_s_pct + Decimal("0.01")
            )

        active_cost_pct = (
            cost_maker_taker_pct
            if config.execution.execution_style == "maker_taker"
            else cost_double_taker_pct
        )
        gross_edge_pct = Decimal("1.8") * delta_fr_t0 + Decimal("0.6") * max(ZERO, spread_open_pct)
        required_edge_pct = config.gates.cost_coverage_mult * active_cost_pct
        if gross_edge_pct < required_edge_pct:
            stats.rejected_g6_cost_coverage += 1
            _record_near_miss(
                coin,
                s_leg,
                l_leg,
                delta_fr_t0,
                "G6_cost",
                f"edge={gross_edge_pct:.3f}% < {config.gates.cost_coverage_mult}x*cost={required_edge_pct:.3f}%",
            )
            continue

        net_edge_score = gross_edge_pct - required_edge_pct
        passed_pairs.append(
            ArbitrageCandidate(
                canonical_coin=coin,
                short_leg=s_leg,
                long_leg=l_leg,
                short_pred=s_pred,
                long_pred=l_pred,
                index_diff_pct=idx_diff_pct,
                short_fr_8h_pct=s_fr_8h,
                long_fr_8h_pct=l_fr_8h,
                delta_fr_t0_8h_pct=delta_fr_t0,
                delta_fr_prev_8h_pct=delta_fr_prev,
                hours_to_next_funding=g7.hours_to_first_event,
                first_settlement_net_pct=g7.first_net_pct,
                window_cum_net_pct=g7.window_cum_net_pct,
                mid_coin_short=mid_coin_s,
                mid_coin_long=mid_coin_l,
                spread_open_pct=spread_open_pct,
                top10_bid_short_usd=top10_bid_s,
                top10_ask_long_usd=top10_ask_l,
                vwap_coin_bid_short=vwap_coin_s,
                vwap_coin_ask_long=vwap_coin_l,
                slip_taker_short_pct=slip_s_pct,
                slip_taker_long_pct=slip_l_pct,
                thin_leg=thin_leg,
                cost_4leg_maker_taker_pct=cost_maker_taker_pct,
                cost_4leg_double_taker_pct=cost_double_taker_pct,
                active_cost_4leg_pct=active_cost_pct,
                gross_edge_pct=gross_edge_pct,
                net_edge_score_pct=net_edge_score,
                order_plan=order_plan,
            )
        )

    stats.passed_all_gates_pairs = len(passed_pairs)

    # 4. G3 槽位择优：同一 canonical_coin 只保留最高分组合，再按 Net_Edge_Score 从高到低录取 Top max_positions
    best_by_coin: dict[str, ArbitrageCandidate] = {}
    for cand in passed_pairs:
        prev = best_by_coin.get(cand.canonical_coin)
        if prev is None or cand.net_edge_score_pct > prev.net_edge_score_pct:
            best_by_coin[cand.canonical_coin] = cand

    ranked = sorted(best_by_coin.values(), key=lambda c: c.net_edge_score_pct, reverse=True)
    stats.passed_unique_coins = len(ranked)
    free_slots = max(0, config.capital.max_positions - max(0, occupied_slots))
    selected = ranked[:free_slots]
    overflow = ranked[free_slots:]
    stats.selected_slots = len(selected)

    near_miss_pool.sort(key=lambda r: r.delta_fr_t0_8h_pct, reverse=True)
    seen_nm_coins: set[str] = {c.canonical_coin for c in ranked}
    dedup_near_misses: list[NearMissRecord] = []
    for nm in near_miss_pool:
        if nm.canonical_coin in seen_nm_coins:
            continue
        seen_nm_coins.add(nm.canonical_coin)
        dedup_near_misses.append(nm)
        if len(dedup_near_misses) >= 5:
            break

    elapsed_ms = max(0, int(ctx.now_ms()) - start_ms)
    return ScanReport(
        scan_ts_ms=now_ms,
        elapsed_ms=elapsed_ms,
        stats=stats,
        selected_candidates=selected,
        overflow_candidates=overflow,
        near_misses=dedup_near_misses,
    )
