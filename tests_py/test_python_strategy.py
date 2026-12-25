from decimal import Decimal
import pytest

import arb_scanner as arb


def test_venue_and_symbol_helpers() -> None:
    assert arb.normalize_perp_venue("binance") == "binance_futures"
    assert arb.normalize_perp_venue("OKX_FUTURES") == "okx_futures"
    assert arb.normalize_perp_venue("gate") == "gate_futures"
    assert arb.normalize_perp_venue("bitget") == "bitget_futures"

    assert arb.parse_perp_symbol("binance", "1000PEPEUSDT") == "1000PEPE/USDT"
    assert arb.parse_perp_symbol("gate", "PEPE_USDT") == "PEPE/USDT"
    assert arb.parse_perp_symbol("okx", "PEPE-USDT-SWAP") == "PEPE/USDT"
    assert arb.parse_perp_symbol("bitget", "BTC/USDT") == "BTC/USDT"

    with pytest.raises(ValueError):
        arb.normalize_perp_venue("unknown_dex")


def test_venue_config_rejects_float_limits() -> None:
    cfg = arb.VenueConfig(
        "binance",
        symbols=["1000PEPEUSDT", "1000PEPE/USDT"],
        max_order_amount=Decimal("1000"),
        max_position="5000",
    )
    assert cfg.venue == "binance_futures"
    assert cfg.symbols == ["1000PEPE/USDT"]

    with pytest.raises(TypeError, match="float is rejected"):
        arb.VenueConfig("binance", symbols=["BTC/USDT"], max_order_amount=12.34)  # type: ignore[arg-type]


def test_market_order_roundtrip_and_contract_spec() -> None:
    events_seen: list[tuple[str, str | None, str | None]] = []
    checks: dict[str, object] = {}

    class TwoLegTestStrategy:
        name = "pytest_two_leg"

        def init(self, ctx: arb.StrategyContext) -> None:
            spec = ctx.perp_contract_spec("binance", "1000PEPEUSDT")
            checks["price_unit"] = spec.price_unit
            checks["base_qty"] = spec.coins_to_base(Decimal("5000"))  # 5000 coins / 1000 = 5
            checks["rounded_qty"] = ctx.round_qty("binance", "1000PEPE/USDT", "5.9", "market")
            checks["rounded_price"] = ctx.round_price("binance", "1000PEPE/USDT", "0.012349")
            checks["klines_len"] = len(ctx.klines("binance", "1000PEPE/USDT", "1h", 5))
            ctx.subscribe_order_book("binance", "1000PEPE/USDT")

        def on_order_book(self, ctx: arb.StrategyContext, venue: str, symbol: str, book: arb.PyOrderBook) -> None:
            if "submitted_cid" in checks:
                return
            assert venue == "binance_futures"
            assert symbol == "1000PEPE/USDT"
            checks["vwap_buy"] = book.vwap_buy_str(Decimal("5"))

            # float 下单量必须被拒绝，防止浮点毛刺进入真实订单
            with pytest.raises(TypeError, match="float is rejected"):
                ctx.submit_market_order(venue, symbol, "buy", base_qty=5.0)  # type: ignore[arg-type]

            # 运行期可随时动态增删订阅；未配置 venue 则立即拒绝
            ctx.subscribe_quote(venue, symbol)
            checks["runtime_sub_books"] = ctx.subscribed_order_books(venue)
            with pytest.raises(ValueError, match="not configured in Runner"):
                ctx.subscribe_order_book("gate", "PEPE/USDT")

            cid = ctx.submit_market_order(venue, symbol, "buy", base_qty=Decimal("5"), group_id="g1")
            checks["submitted_cid"] = cid

        def on_order_event(self, ctx: arb.StrategyContext, event: arb.PyOrderEvent) -> None:
            events_seen.append((event.kind, event.client_order_id, event.filled_qty))
            if event.kind == "filled":
                order = ctx.find_order_by_client_id(event.client_order_id or "")
                assert order is not None
                checks["order_strategy_id"] = order.strategy_id
                checks["order_status"] = order.status
                checks["local_pos"] = ctx.local_position("binance", "1000PEPE/USDT")
                checks["perp_pos"] = ctx.perp_position("binance", "1000PEPE/USDT")
                ctx.request_stop()

        def on_stop(self, ctx: arb.StrategyContext) -> None:
            checks["stopped"] = True

    runner = arb.MockRunner(
        venues=[
            arb.MockVenueConfig(
                "binance",
                ["1000PEPE/USDT"],
                initial_mid="0.0120",
                volatility=0.0,
                price_unit="1000",
                qty_unit="1000",
                qty_step="1",
                min_qty="1",
                price_tick="0.0001",
            )
        ],
        max_runtime_ms=3000,
    )
    runner.run(TwoLegTestStrategy())

    assert checks["price_unit"] == "1000"
    assert checks["base_qty"] == "5"
    assert checks["rounded_qty"] == "5"
    assert checks["rounded_price"] == "0.0123"
    assert checks["klines_len"] == 5
    assert checks["vwap_buy"] is not None
    assert checks["runtime_sub_books"] == [("binance_futures", "1000PEPE/USDT")]
    assert checks["order_strategy_id"] == "pytest_two_leg"
    assert checks["order_status"] == "filled"
    assert checks["local_pos"] == "5"
    assert checks["perp_pos"] == "5"
    assert checks["stopped"] is True
    assert [e[0] for e in events_seen] == ["accepted", "filled"]


def test_gtc_limit_cancel_and_risk_rejection() -> None:
    terminal_events: dict[str, tuple[str, str | None]] = {}

    class LimitAndRiskStrategy:
        name = "pytest_limit_risk"

        def __init__(self) -> None:
            self.step = 0
            self.resting_cid: str | None = None

        def init(self, ctx: arb.StrategyContext) -> None:
            ctx.subscribe_quote("okx", "BTC-USDT-SWAP")

        def on_timer(self, ctx: arb.StrategyContext, _now_ms: int) -> None:
            if self.step == 0:
                self.step = 1
                ctx.publish_mock_quote("okx", "BTC/USDT", bid="50000", ask="50010")
                # 1) 超出 max_order_amount=1 的市价单，应收到 rejected_by_risk
                ctx.submit_market_order("okx", "BTC/USDT", "buy", base_qty="2", client_order_id="cid-risk-reject")
                # 2) 远离盘口的 post_only GTC 限价买单，挂单成功后再主动撤单
                self.resting_cid = ctx.submit_limit_order(
                    "okx",
                    "BTC/USDT",
                    "buy",
                    base_qty="0.5",
                    price="49000",
                    post_only=True,
                    client_order_id="cid-gtc-cancel",
                )
            elif self.step == 1 and self.resting_cid is not None:
                order = ctx.find_order_by_client_id(self.resting_cid)
                if order is not None and order.exchange_order_id is not None:
                    self.step = 2
                    ctx.cancel_order("okx", self.resting_cid)

        def on_quote(self, _ctx: arb.StrategyContext, _venue: str, _symbol: str, _quote: arb.PyQuote) -> None:
            pass

        def on_order_event(self, ctx: arb.StrategyContext, event: arb.PyOrderEvent) -> None:
            if event.is_terminal and event.client_order_id is not None:
                terminal_events[event.client_order_id] = (event.kind, event.reason)
                if len(terminal_events) >= 2:
                    ctx.request_stop()

    runner = arb.MockRunner(
        venues=[
            arb.MockVenueConfig(
                "okx",
                ["BTC/USDT"],
                tick_interval_ms=0,
                max_order_amount="1",
            )
        ],
        timer_interval_ms=25,
        max_runtime_ms=3000,
    )
    runner.run(LimitAndRiskStrategy())

    assert terminal_events["cid-risk-reject"][0] == "rejected_by_risk"
    assert "exceeds max_order_amount" in (terminal_events["cid-risk-reject"][1] or "")
    assert terminal_events["cid-gtc-cancel"][0] == "cancelled"


def test_init_exception_aborts_engine_startup() -> None:
    class BrokenInitStrategy:
        name = "broken_init"

        def init(self, _ctx: arb.StrategyContext) -> None:
            raise ValueError("bad config in python init")

    runner = arb.MockRunner(venues=[arb.MockVenueConfig("binance", ["BTC/USDT"], tick_interval_ms=0)])
    with pytest.raises(RuntimeError, match="bad config in python init"):
        runner.run(BrokenInitStrategy())


def test_reduce_only_validation_limit_ioc_and_fee_exposure() -> None:
    terminal_events: dict[str, arb.PyOrderEvent] = {}
    results: dict[str, object] = {}

    class Step3OrderGatewayStrategy:
        name = "pytest_step3_gateway"

        def __init__(self) -> None:
            self.phase = 0

        def init(self, ctx: arb.StrategyContext) -> None:
            ctx.subscribe_quote("gate", "ETH_USDT")

        def on_quote(self, _ctx: arb.StrategyContext, _venue: str, _symbol: str, _quote: arb.PyQuote) -> None:
            pass

        def on_timer(self, ctx: arb.StrategyContext, _now_ms: int) -> None:
            if self.phase == 0:
                self.phase = 1
                ctx.publish_mock_quote("gate", "ETH/USDT", bid="99.5", ask="100")
                # 1) 空仓发 reduce_only=True 卖单 -> 必须被模拟交易所直接拒绝
                ctx.submit_market_order(
                    "gate",
                    "ETH/USDT",
                    "sell",
                    base_qty="1",
                    reduce_only=True,
                    client_order_id="cid-ro-flat",
                )
                # 2) 未穿盘口的 LimitIoc 买单 (99 < ask 100) -> 自动过期 (expired)
                ctx.submit_limit_ioc_order(
                    "gate",
                    "ETH/USDT",
                    "buy",
                    base_qty="1.5",
                    price="99",
                    client_order_id="cid-ioc-expire",
                )
                # 3) 可成交的 LimitIoc 买单 (100.5 >= ask 100) -> 以 ask=100 成交 1.5，taker 5bps 手续费 = 0.075 USDT
                ctx.submit_limit_ioc_order(
                    "gate",
                    "ETH/USDT",
                    "buy",
                    base_qty="1.5",
                    price="100.5",
                    client_order_id="cid-ioc-fill",
                )
            elif self.phase == 1 and "cid-ioc-fill" in terminal_events:
                self.phase = 2
                # 4) 持有多头 1.5 时发超额 reduce_only 卖单 (2.0 > 1.5) -> 严格整单拒绝
                ctx.submit_market_order(
                    "gate",
                    "ETH/USDT",
                    "sell",
                    base_qty="2.0",
                    reduce_only=True,
                    client_order_id="cid-ro-oversize",
                )
                # 5) 持有多头 1.5 时发等量 reduce_only LimitIoc 卖单 (99 <= bid 99.5) -> 正常平仓归零
                ctx.submit_limit_ioc_order(
                    "gate",
                    "ETH/USDT",
                    "sell",
                    base_qty="1.5",
                    price="99",
                    reduce_only=True,
                    client_order_id="cid-ro-close",
                )

        def on_order_event(self, ctx: arb.StrategyContext, event: arb.PyOrderEvent) -> None:
            if event.is_terminal and event.client_order_id is not None:
                terminal_events[event.client_order_id] = event
                if len(terminal_events) >= 5:
                    results["final_pos"] = ctx.local_position("gate", "ETH/USDT")
                    results["fill_order"] = ctx.find_order_by_client_id("cid-ioc-fill")
                    results["close_order"] = ctx.find_order_by_client_id("cid-ro-close")
                    results["expire_order"] = ctx.find_order_by_client_id("cid-ioc-expire")
                    results["ro_flat_order"] = ctx.find_order_by_client_id("cid-ro-flat")
                    ctx.request_stop()

    cfg = arb.MockVenueConfig("gate", ["ETH/USDT"], initial_mid="100", tick_interval_ms=0)
    cfg.add_snapshot("ETH/USDT", mark_price="100", index_price="100", maker_bps="2", taker_bps="5")
    runner = arb.MockRunner(venues=[cfg], timer_interval_ms=25, max_runtime_ms=3000)
    runner.run(Step3OrderGatewayStrategy())

    assert terminal_events["cid-ro-flat"].kind == "rejected_by_exchange"
    assert "no long position to reduce" in (terminal_events["cid-ro-flat"].reason or "")
    ro_flat_order = results["ro_flat_order"]
    assert isinstance(ro_flat_order, arb.PyOrder)
    assert ro_flat_order.reduce_only is True
    assert ro_flat_order.status == "rejected"

    expire_order = results["expire_order"]
    assert isinstance(expire_order, arb.PyOrder)
    assert expire_order.status == "expired"
    assert expire_order.filled_qty == "0"
    assert expire_order.fee is None

    fill_ev = terminal_events["cid-ioc-fill"]
    assert fill_ev.kind == "filled"
    assert fill_ev.filled_qty == "1.5"
    assert fill_ev.avg_price == "100"
    assert fill_ev.fee == "0.075"
    assert fill_ev.fee_asset == "USDT"
    fill_order = results["fill_order"]
    assert isinstance(fill_order, arb.PyOrder)
    assert fill_order.reduce_only is False
    assert fill_order.fee == "0.075"
    assert fill_order.fee_asset == "USDT"

    assert terminal_events["cid-ro-oversize"].kind == "rejected_by_exchange"
    assert "exceeds long position" in (terminal_events["cid-ro-oversize"].reason or "")

    close_ev = terminal_events["cid-ro-close"]
    assert close_ev.kind == "filled"
    close_order = results["close_order"]
    assert isinstance(close_order, arb.PyOrder)
    assert close_order.reduce_only is True
    assert close_order.fee == "0.074625"  # 1.5 * 99.5 * 5 / 10000
    assert results["final_pos"] == "0"


def test_reconcile_order_recovers_dropped_ws_fill_and_fee_idempotently() -> None:
    events_by_kind: list[str] = []
    checks: dict[str, object] = {}

    class ReconcileTestStrategy:
        name = "pytest_reconcile"

        def __init__(self) -> None:
            self.submitted = False
            self.reconciled = False

        def init(self, ctx: arb.StrategyContext) -> None:
            ctx.subscribe_quote("bitget", "BTCUSDT")

        def on_quote(self, _ctx: arb.StrategyContext, _venue: str, _symbol: str, _quote: arb.PyQuote) -> None:
            pass

        def on_timer(self, ctx: arb.StrategyContext, _now_ms: int) -> None:
            if not self.submitted:
                self.submitted = True
                ctx.publish_mock_quote("bitget", "BTC/USDT", bid="49990", ask="50000")
                ctx.submit_market_order("bitget", "BTC/USDT", "buy", base_qty="0.2", client_order_id="cid-ws-dropped")
                return

            if not self.reconciled:
                order = ctx.find_order_by_client_id("cid-ws-dropped")
                if order is not None and order.exchange_order_id is not None:
                    self.reconciled = True
                    # 模拟 WS 丢包期间，本地订单仍卡在 new、本地持仓仍为 0
                    checks["status_before"] = order.status
                    checks["pos_before"] = ctx.local_position("bitget", "BTC/USDT")

                    rec1 = ctx.reconcile_order("cid-ws-dropped")
                    assert rec1 is not None
                    checks["status_after_1"] = rec1.status
                    checks["filled_after_1"] = rec1.filled_qty
                    checks["avg_px_after_1"] = rec1.avg_price
                    checks["fee_after_1"] = rec1.fee
                    checks["fee_asset_after_1"] = rec1.fee_asset
                    checks["pos_after_1"] = ctx.local_position("bitget", "BTC/USDT")

                    # 重复调用 reconcile_order 必须完全幂等：不重发事件、不双倍记仓位和手续费
                    rec2 = ctx.reconcile_order("cid-ws-dropped")
                    assert rec2 is not None
                    checks["fee_after_2"] = rec2.fee
                    checks["pos_after_2"] = ctx.local_position("bitget", "BTC/USDT")
                    checks["unknown_cid"] = ctx.reconcile_order("cid-does-not-exist")
                    ctx.request_stop()

        def on_order_event(self, _ctx: arb.StrategyContext, event: arb.PyOrderEvent) -> None:
            events_by_kind.append(event.kind)

    cfg = arb.MockVenueConfig("bitget", ["BTC/USDT"], initial_mid="50000", tick_interval_ms=0)
    cfg.add_snapshot("BTC/USDT", mark_price="50000", index_price="50000", maker_bps="2", taker_bps="5")
    cfg.set_drop_ws_updates(True)
    runner = arb.MockRunner(venues=[cfg], timer_interval_ms=25, max_runtime_ms=3000)
    runner.run(ReconcileTestStrategy())

    assert checks["status_before"] == "new"
    assert checks["pos_before"] == "0"
    assert checks["status_after_1"] == "filled"
    assert checks["filled_after_1"] == "0.2"
    assert checks["avg_px_after_1"] == "50000"
    assert checks["fee_after_1"] == "5"  # 0.2 * 50000 * 5 / 10000 = 5 USDT
    assert checks["fee_asset_after_1"] == "USDT"
    assert checks["pos_after_1"] == "0.2"
    assert checks["fee_after_2"] == "5"
    assert checks["pos_after_2"] == "0.2"
    assert checks["unknown_cid"] is None
    assert events_by_kind == ["accepted", "filled"]


def test_perp_account_isolated_2x_to_1x_margin_and_funding_income() -> None:
    checks: dict[str, object] = {}

    class Step4AccountStrategy:
        name = "pytest_step4_account"

        def __init__(self) -> None:
            self.phase = 0

        def init(self, ctx: arb.StrategyContext) -> None:
            ctx.verify_one_way_mode("binance")
            with pytest.raises(RuntimeError, match="hedge/dual-side mode"):
                ctx.verify_one_way_mode("okx")

            bal0 = ctx.perp_account_balance("binance")
            checks["init_equity"] = bal0.total_equity_usdt_str
            checks["init_avail"] = bal0.available_usdt_str

            all_inc = ctx.funding_income("binance", "BTC/USDT")
            filtered_inc = ctx.funding_income("binance", "BTC/USDT", start_ms=1700010000000)
            checks["all_inc"] = [(r.income_str, r.time_ms, r.tran_id) for r in all_inc]
            checks["filtered_inc"] = [(r.income_str, r.time_ms, r.tran_id) for r in filtered_inc]

            ctx.prepare_isolated_symbol("binance", "BTCUSDT", leverage=2)
            ctx.subscribe_quote("binance", "BTC/USDT")

        def on_quote(self, _ctx: arb.StrategyContext, _venue: str, _symbol: str, _quote: arb.PyQuote) -> None:
            pass

        def on_timer(self, ctx: arb.StrategyContext, _now_ms: int) -> None:
            if self.phase == 0:
                self.phase = 1
                ctx.publish_mock_quote("binance", "BTC/USDT", bid="50000", ask="50000")
                ctx.submit_market_order(
                    "binance",
                    "BTC/USDT",
                    "buy",
                    base_qty="0.02",
                    client_order_id="cid-open-iso",
                )

        def on_order_event(self, ctx: arb.StrategyContext, event: arb.PyOrderEvent) -> None:
            if event.kind != "filled":
                return
            if event.client_order_id == "cid-open-iso":
                pos_2x = ctx.perp_positions("binance")
                assert len(pos_2x) == 1
                p2 = pos_2x[0]
                checks["p2_symbol"] = p2.symbol
                checks["p2_qty"] = p2.net_qty_str
                checks["p2_mode"] = p2.margin_mode
                checks["p2_lev"] = p2.leverage_str
                checks["p2_iso_margin"] = p2.isolated_margin_usdt_str
                checks["p2_liq"] = p2.liquidation_price_str
                checks["p2_margin_ratio"] = p2.margin_ratio_str

                with pytest.raises(TypeError, match="float is rejected"):
                    ctx.adjust_isolated_margin("binance", "BTC/USDT", 500.0)  # type: ignore[arg-type]

                # 2x 开仓后追加另外 50% 本金（500 USDT），实现有效 1x 逐仓去强平化
                ctx.adjust_isolated_margin("binance", "BTC/USDT", Decimal("500"))

                pos_1x = ctx.perp_positions("binance")
                assert len(pos_1x) == 1
                p1 = pos_1x[0]
                checks["p1_iso_margin"] = p1.isolated_margin_usdt_str
                checks["p1_liq"] = p1.liquidation_price_str
                checks["p1_margin_ratio"] = p1.margin_ratio_str

                bal1 = ctx.perp_account_balance("binance")
                checks["mid_wallet"] = bal1.wallet_balance_usdt_str
                checks["mid_avail"] = bal1.available_usdt_str

                ctx.submit_market_order(
                    "binance",
                    "BTC/USDT",
                    "sell",
                    base_qty="0.02",
                    reduce_only=True,
                    client_order_id="cid-close-iso",
                )
            elif event.client_order_id == "cid-close-iso":
                checks["final_positions_len"] = len(ctx.perp_positions("binance"))
                bal2 = ctx.perp_account_balance("binance")
                checks["final_wallet"] = bal2.wallet_balance_usdt_str
                checks["final_avail"] = bal2.available_usdt_str
                ctx.request_stop()

    b_cfg = arb.MockVenueConfig("binance", ["BTC/USDT"], initial_mid="50000", tick_interval_ms=0)
    b_cfg.add_snapshot("BTC/USDT", mark_price="50000", index_price="50000", maker_bps="2", taker_bps="5")
    b_cfg.set_account_balance(Decimal("5000"))
    b_cfg.set_funding_income(
        "BTC/USDT",
        [
            (Decimal("2.50"), 1700028800000, 102),
            (Decimal("-1.25"), 1700000000000, 101),
        ],
    )

    o_cfg = arb.MockVenueConfig("okx", ["BTC/USDT"], initial_mid="50000", tick_interval_ms=0)
    o_cfg.set_one_way_mode(False)

    runner = arb.MockRunner(venues=[b_cfg, o_cfg], timer_interval_ms=25, max_runtime_ms=3000)
    runner.run(Step4AccountStrategy())

    assert checks["init_equity"] == "5000"
    assert checks["init_avail"] == "5000"
    assert checks["all_inc"] == [
        ("-1.25", 1700000000000, 101),
        ("2.5", 1700028800000, 102),
    ]
    assert checks["filtered_inc"] == [("2.5", 1700028800000, 102)]

    assert checks["p2_symbol"] == "BTC/USDT"
    assert checks["p2_qty"] == "0.02"
    assert checks["p2_mode"] == "isolated"
    assert checks["p2_lev"] == "2"
    assert checks["p2_iso_margin"] == "500"
    assert checks["p2_liq"] == "25250"
    assert checks["p2_margin_ratio"] == "0.01"

    assert checks["p1_iso_margin"] == "1000"
    assert checks["p1_liq"] == "250"
    assert checks["p1_margin_ratio"] == "0.005"
    assert checks["mid_wallet"] == "4999.5"
    assert checks["mid_avail"] == "3999.5"

    assert checks["final_positions_len"] == 0
    assert checks["final_wallet"] == "4999"
    assert checks["final_avail"] == "4999"


def test_engine_runner_live_false_blocks_isolated_margin_write_ops() -> None:
    checks: dict[str, object] = {}

    class PaperSafetyLockStrategy:
        name = "pytest_paper_safety_lock"

        def init(self, ctx: arb.StrategyContext) -> None:
            checks["is_live"] = ctx.is_live
            with pytest.raises(RuntimeError, match=r"prepare_isolated_symbol is disabled when EngineRunner\(live=False\)"):
                ctx.prepare_isolated_symbol("binance", "BTC/USDT", 2)
            with pytest.raises(RuntimeError, match=r"adjust_isolated_margin is disabled when EngineRunner\(live=False\)"):
                ctx.adjust_isolated_margin("binance", "BTC/USDT", "100")
            checks["blocked"] = True
            ctx.request_stop()

    runner = arb.EngineRunner(
        venues=[arb.VenueConfig("binance", symbols=[])],
        live=False,
        report_interval_secs=0,
        funding_interval_secs=0,
        timer_interval_ms=None,
    )
    runner.run(PaperSafetyLockStrategy())

    assert checks["is_live"] is False
    assert checks["blocked"] is True


def test_status_live_perp_accounts_report_formats_balances_and_modes() -> None:
    from strategies.funding_arb_v2c.config import StrategyConfig
    from strategies.run_funding_arb_v2c import format_live_perp_accounts_report

    b_cfg = arb.MockVenueConfig("binanceusdm", ["BTC/USDT"], tick_interval_ms=0)
    b_cfg.set_account_balance(Decimal("320.5"), available_usdt=Decimal("300.25"), unrealized_pnl_usdt=Decimal("1.5"))
    b_cfg.set_funding_income("BTC/USDT", [(Decimal("0.42"), arb.now_ms() - 3600_000, 1)])

    o_cfg = arb.MockVenueConfig("okx", ["BTC/USDT"], tick_interval_ms=0)
    o_cfg.set_account_balance(Decimal("280.0"))

    g_cfg = arb.MockVenueConfig("gate", ["BTC/USDT"], tick_interval_ms=0)
    g_cfg.set_account_balance(Decimal("200.0"))
    g_cfg.set_one_way_mode(False)

    bg_cfg = arb.MockVenueConfig("bitget", ["BTC/USDT"], tick_interval_ms=0)
    bg_cfg.set_account_balance(Decimal("199.5"))

    mock_runner = arb.MockRunner([b_cfg, o_cfg, g_cfg, bg_cfg], timer_interval_ms=None, max_runtime_ms=2000)
    report = format_live_perp_accounts_report(StrategyConfig(), runner_override=mock_runner)

    assert "[PASS] binanceusdm" in report
    assert "总净值=$322.0000" in report
    assert "[FAIL] gate" in report
    assert "模式需调整" in report
    assert "四所实盘账户合计 (4/4 所已接入): 总净值 = $1001.5000 USDT" in report
    assert "3 通过 | 0 未配Key跳过 | 1 需关注" in report

    # 无环境变量时应优雅跳过而不报错
    skip_report = format_live_perp_accounts_report(StrategyConfig(), environ={})
    assert "0 通过 | 4 未配Key跳过 | 0 需关注" in skip_report


def test_step5_dynamic_order_book_subscriptions_cache_and_stale_rest_fallback() -> None:
    checks: dict[str, object] = {}
    seen_after_unsub: list[str] = []

    class Step5DynamicWsStrategy:
        name = "pytest_step5_dynamic_ws"

        def __init__(self) -> None:
            self.phase = 0
            self.seen_symbols: set[str] = set()
            self.pepe_unsubscribed = False
            self.doge_after_pepe_unsub = 0

        def init(self, ctx: arb.StrategyContext) -> None:
            # 启动零订阅（模拟全市场扫描器启动态）
            checks["init_subs"] = ctx.subscribed_order_books()

        def on_order_book(self, _ctx: arb.StrategyContext, venue: str, symbol: str, _book: arb.PyOrderBook) -> None:
            if venue == "binance_futures":
                self.seen_symbols.add(symbol)
                if self.pepe_unsubscribed:
                    if symbol == "1000PEPE/USDT":
                        seen_after_unsub.append(symbol)
                    elif symbol == "DOGE/USDT":
                        self.doge_after_pepe_unsub += 1

        def on_timer(self, ctx: arb.StrategyContext, _now_ms: int) -> None:
            if self.phase == 0:
                self.phase = 1
                ctx.subscribe_order_books("binance", ["1000PEPEUSDT", "DOGEUSDT"])
                checks["active_subs_after_add"] = ctx.subscribed_order_books("binance")
            elif self.phase == 1 and {"1000PEPE/USDT", "DOGE/USDT"}.issubset(self.seen_symbols):
                pepe_book = ctx.latest_order_book("binance", "1000PEPE/USDT")
                pepe_age = ctx.order_book_age_ms("binance", "1000PEPE/USDT")
                assert pepe_book is not None
                assert pepe_age is not None and pepe_age <= 5000
                checks["live_ws_pepe_levels"] = pepe_book.bid_depth

                # 在线退订 1000PEPE/USDT：缓存与鲜活度应立即清空，且后续不再收到该币回调
                self.pepe_unsubscribed = True
                ctx.unsubscribe_order_book("binance", "1000PEPE/USDT")
                checks["pepe_book_after_unsub"] = ctx.latest_order_book("binance", "1000PEPE/USDT")
                checks["pepe_age_after_unsub"] = ctx.order_book_age_ms("binance", "1000PEPE/USDT")
                checks["subs_after_pepe_unsub"] = ctx.subscribed_order_books("binance")
                ctx.subscribe_order_book("okx", "PEPE-USDT-SWAP")
                self.phase = 2
            elif self.phase == 2 and self.doge_after_pepe_unsub >= 2:
                # 注入鲜活 WS 盘口帧，下一拍 on_timer 验证“WS 鲜活优先”
                self.phase = 3
                ctx.publish_mock_order_book(
                    "okx",
                    "PEPE/USDT",
                    bids=[(Decimal("0.0121"), Decimal("100"))],
                    asks=[(Decimal("0.0122"), Decimal("100"))],
                    ts_ms=ctx.now_ms(),
                )
            elif self.phase == 3:
                fresh_age = ctx.order_book_age_ms("okx", "PEPE/USDT")
                fresh_book = (
                    ctx.latest_order_book("okx", "PEPE/USDT")
                    if (fresh_age is not None and fresh_age <= 5000)
                    else None
                )
                if fresh_book is None:
                    return
                checks["fresh_pick_bid"] = fresh_book.best_bid_str

                # 注入 6 秒前的陈旧帧模拟单合约 WS 断流 > 5s，下一拍验证无感回退 REST 快照(0.0199)
                self.phase = 4
                ctx.publish_mock_order_book(
                    "okx",
                    "PEPE/USDT",
                    bids=[(Decimal("0.0111"), Decimal("100"))],
                    asks=[(Decimal("0.0122"), Decimal("100"))],
                    ts_ms=ctx.now_ms() - 6000,
                )
            elif self.phase == 4:
                stale_age = ctx.order_book_age_ms("okx", "PEPE/USDT")
                if stale_age is None or stale_age <= 5000:
                    return
                checks["stale_age_ms"] = stale_age
                selected_book = (
                    ctx.latest_order_book("okx", "PEPE/USDT")
                    if (stale_age is not None and stale_age <= 5000)
                    else None
                )
                if selected_book is None:
                    selected_book = ctx.fetch_order_book("okx", "PEPE/USDT", limit=20)
                checks["fallback_pick_bid"] = selected_book.best_bid_str

                ctx.unsubscribe_order_books("binance", ["DOGE/USDT"])
                ctx.unsubscribe_order_book("okx", "PEPE/USDT")
                checks["final_subs"] = ctx.subscribed_order_books()
                self.phase = 5
                ctx.request_stop()

    b_cfg = arb.MockVenueConfig("binance", symbols=[], initial_mid="0.0150", volatility=0.0, tick_interval_ms=20)
    o_cfg = arb.MockVenueConfig("okx", symbols=[], initial_mid="0.0150", tick_interval_ms=0)
    o_cfg.set_order_book(
        "PEPE/USDT",
        bids=[(Decimal("0.0199"), Decimal("500"))],
        asks=[(Decimal("0.0201"), Decimal("500"))],
    )

    runner = arb.MockRunner(venues=[b_cfg, o_cfg], timer_interval_ms=25, max_runtime_ms=3000)
    runner.run(Step5DynamicWsStrategy())

    assert checks["init_subs"] == []
    assert checks["active_subs_after_add"] == [
        ("binance_futures", "1000PEPE/USDT"),
        ("binance_futures", "DOGE/USDT"),
    ]
    assert checks["live_ws_pepe_levels"] == 3
    assert checks["pepe_book_after_unsub"] is None
    assert checks["pepe_age_after_unsub"] is None
    assert checks["subs_after_pepe_unsub"] == [("binance_futures", "DOGE/USDT")]
    assert seen_after_unsub == []
    assert checks["fresh_pick_bid"] == ("0.0121", "100")
    assert isinstance(checks["stale_age_ms"], int) and checks["stale_age_ms"] >= 5900
    assert checks["fallback_pick_bid"] == ("0.0199", "500")
    assert checks["final_subs"] == []



