# `Production_v2C` 跨所永续资金费率套利策略 — 分步实施进度计划表（基建先行版）

> **关联需求规格书**：[02_live_strategy_dev_spec.md](02_live_strategy_dev_spec.md)  
> **当前推进原则（2026-12-18 更新）**：严格按原规格书计划推进，线上继续常驻运行 **Step 2 Shadow 模拟盘**，**期间所有由短期模拟盘报告衍生的策略改动建议（如 `OPT-01` / `OPT-02`）全部暂时搁置，防小样本过拟合，不做任何策略参数与规则修改**；开发侧按原计划依次完成底层基建（Step 3 ~ Step 5）与实盘执行闭环（Step 6 ~ Step 7）。  
> **维护约定**：每完成并通过验证一个里程碑（Step），立即在本文件中将对应阶段与子任务标记为 `[x] 已完成`。  
> **Git 提交约定（2026-12-21 记录）**：`docs/` 目录下的阶段设计评审文档（如 `04_step3_order_gateway_design.md`、`05_step4_perp_account_design.md` 及后续阶段 `*_design.md`）仅保留在本地工程目录供查阅评审，**暂不纳入 Git 提交**。

---

## 一、全局里程碑进度总览

| 阶段 | 类别 | 里程碑名称 | 当前状态 | 核心产出与验收边界 |
| :---: | :---: | :--- | :---: | :--- |
| **Step 1** | 策略扫描 | **全市场只读套利信号扫描器** | ✅ **已完成** | 纯公开接口并发扫四所 3,000+ 配对、`G1~G7` 漏斗、乘数剥离与等币量凑整输出（零下单） |
| **Step 2** | 模拟闭环 | **独立策略 Redis 账本 + Shadow 影子模拟盘** | ✅ **已完成（线上观察中）** | 独立命名空间 `arb_scanner:strategy:...`、盘口 VWAP 模拟开平仓、真实结算计租、`P2/P3/P4` 退出归因 |
| **Step 3** | **纯基建 1** | **Rust 合约订单网关基建补齐** | ✅ **已完成** | 四所 `reduce_only` 透传、四所 `LimitIoc`、Binance 动态成交流解析、REST 查单回补与真实手续费暴露（**零改动策略逻辑**） |
| **Step 4** | **纯基建 2** | **四所合约账户、逐仓保证金与账单基建** | ✅ **已完成** | `PerpAccountProvider`（余额、逐仓保证金/强平价/风险度、单向模式核验、设逐仓 `2x` & 补保证金、签名资金费流水）+ `--status` 实盘账户只读面板 |
| **Step 5** | **纯基建 3** | **运行时动态 WS 盘口引擎 + 行情鲜活度与通知基建** | ✅ **已完成** | 多策略 `SubscriptionManager`、`ArbitrageEngine` `StreamMap`、四所 `FuturesSource` 动态订阅/退订、`MarketDataCache` 多档盘口与鲜活度暴露、Rust `report::TelegramChannel` 即时与定期推送（已接入 Shadow 监控） |
| **Step 6** | 实盘闭环 | **`double_taker` 实盘执行与 `P0/P1` 风控闭环** | ⏳ **待开始（下一步）** | 按原规格书串联 Step 3~5 基建上线 `DoubleTakerDriver`、24h K 线异源黑名单巡检、`P0/P1` 实盘防爆、1s 回滚与 3% 回撤断路器 |
| **Step 7** | 旗舰执行 | **`maker_taker` 一挂一吃实盘执行状态机** | ⏳ 待观察后推进 | 薄腿 `Post-Only` 挂单 + 满 `$15` 增量对冲 + `500ms` 基差 `< 0%` / `20s` 超时撤单残差清洗 + 大单拆分 |

---

## 二、各阶段细粒度任务清单

### ✅ Step 1：全市场只读套利信号扫描器（已完成）
- [x] **Rust 四所公开批量市场快照**：新增独立的 `PerpMarketProvider::perpetual_market_snapshots`（Binance / OKX / Gate / Bitget 标记价、现货指数价、24h 成交额、最小下单额、精度、面值与默认费率）及 `flate2` `gzip` 透明解压（`src/exchange_info/`）
- [x] **Rust 按需 REST Top 20 盘口**：在 `src/market_data/` 将 REST 行情 Trait 统一为 `MarketDataProvider`（含 K 线、24h 成交额与 `fetch_order_book`），由四所 `*FuturesMarketClient` 统一实现（兼容 Bitget 浮点/字符串档位与各所深度档位参数）
- [x] **PyO3 只读绑定与沙箱扩展**：暴露 `perpetual_market_snapshots`、`fetch_order_book`、带 `contract_size` 缩放的 `PyOrderBook` 深度/VWAP 计算及 `MockVenueConfig` 注入（`src/py/`、`arb_scanner.pyi`）
- [x] **合约标准化与严格等币量凑整**：实现乘数前缀剥离（`1000000`/`1M` ~ `10`）、同所 `1000X`/`X` 共存否决、静态黑名单及全 `Decimal` 版 `compute_matched_order_contracts`（双腿币数误差 `<= 1.0%`，`strategies/funding_arb_v2c/contracts.py`）
- [x] **`G1 ~ G7` 准入漏斗与排序**：实现两阶段粗筛/精筛（含异周期 `1h/2h/4h/8h` 结算窗口首笔净收租 `> 0` 推演）、`Net_Edge_Score` 排序与高费率未进场诊断观察表（`strategies/funding_arb_v2c/gates.py`、`scanner.py`）
- [x] **`1k U` 迷你实盘预设与服务器联调**：完成 `1,000 U` 档位配置（[config_production_v2c.yaml](../configs/config_production_v2c.yaml)）并在 AWS EC2 实测 2.08 秒扫完四所全市场

---

### ✅ Step 2：独立策略 Redis 账本 + Shadow 影子模拟持仓闭环（已完成，线上常驻观察中）
- [x] **Rust 层物理隔离的策略 Redis 客户端**：新增 `StrategyRedisStore`（强制限定 `arb_scanner:strategy:*` 前缀，物理隔离底座 `arb_scanner:orders` / `arb_scanner:positions`，支持空闲断线自动重连，`src/py/redis_store.rs`）
- [x] **策略私有账本与重启恢复**：实现 `StrategyLedger`（管理 `pairs`、`active_ids`、`leg_audits:*`、`funding_flows:*`、`cooldowns`）及离线同构 `InMemoryStrategyStore`（`strategies/funding_arb_v2c/ledger.py`）
- [x] **`ShadowDriver` 真实盘口模拟执行与三维归因**：按 `maker_taker`（含 `0.01%` 对冲延迟缓冲）或 `double_taker` 口径模拟建平仓，精确核算 `租金账 + 价差账 - 四笔手续费 = 净盈亏`（`strategies/funding_arb_v2c/execution.py`）
- [x] **真实历史结算资金费幂等记账**：持仓期间定时拉取两所已结算历史资金费率逐笔入账，跨重启不漏记、不重记（`strategies/funding_arb_v2c/guardian.py`）
- [x] **`P2 / P3 / P4` 持仓退出守护与 Kill-Switch**：实现 `P2`（`-3.50%` 跨所脱锚紧急止损 + 24h 冷却）、`P3`（满 8h 顺风基差闭合 `<= +0.02%` 且净赚 `>= +0.10%` 提前止盈）、`P4`（72h 到期 / 8h 净租金 `< 0` / 结算前 15m 预测费率倒挂 `<= -0.05%` 抢跑平仓）及本地 Kill-Switch 文件暂停开新仓
- [x] **账单看板与服务器常驻脚本**：支持 `--shadow`、`--status`、`--reset-shadow` 及 Linux 后台守护脚本 [restart_funding_arb_v2c.sh](../scripts/restart_funding_arb_v2c.sh)（`pytest` 14 项测试全绿）

---

### ✅ Step 3（纯基建 1）：Rust 合约订单网关基建补齐（已完成，零触碰 Shadow 策略逻辑）
- [x] **四所下单请求与网关透传 `reduce_only: bool`**：在 `MarketOrderRequest` / `LimitIocOrderRequest` / `LimitOrderRequest` / `OrderRequest`（带 `#[serde(default)]` 兼容旧 Redis 记录）及 `Strategy` trait 新增 `reduce_only` 参数支持（遵循 `CLAUDE.md`），透传 Binance (`reduceOnly`)、OKX (`reduceOnly`)、Gate (`reduce_only`)、Bitget (`reduceOnly: "YES"`)，现货网关对 `reduce_only=true` 报错防误用，`RiskService` 对 `reduce_only=true` 豁免链路/仓位/失衡限额
- [x] **补齐 OKX / Gate / Bitget 永续 `LimitIoc`（限价 IOC）下单实现**：对齐 Binance 已有能力，支持带滑点保护上限的 IOC 吃单
- [x] **修复 `BinanceFuturesUserDataStream` 动态合约成交解析**：当收到未在启动静态列表预注册的 USDT 永续合约私有 WS 成交回报时，自动还原为 `Symbol::new(base, "USDT")`
- [x] **主动 REST 查单对账与订单真实手续费暴露**：补齐 OKX / Gate（`my_trades` 汇总） / Bitget 的 REST `query_order` 累计真实手续费解析，在 `OrderManager` / `StrategyContext` 暴露具备防双倍扣费保护的主动查单回补接口（`reconcile_order`），扩展 CLI `reconcile-order` 支持四所合约，并将订单累计真实手续费 `fee` / `fee_asset` 暴露到 `PyOrder` / `PyOrderEvent`
- [x] **PyO3 与 `MockRunner` 订单基建同步更新**：`StrategyContext` 下单方法支持 `reduce_only: bool = False`，`MockRunner` 模拟单向持仓严格校验 `reduce_only`、模拟成交手续费与 WS 丢包 REST 查单回补（Rust 631 项 + `pytest` 16 项单测全绿）

---

### ✅ Step 4（纯基建 2 — 已完成）：四所合约账户、逐仓保证金与资金费账单基建（不触碰当前 Shadow 策略逻辑）
- [x] **新增独立的 `accounting::PerpAccountProvider` trait**：不污染现货共用的 `OrderProvider`，统一封装四所永续合约账户管理接口
- [x] **四所合约账户余额与逐仓持仓详情查询**：实现 `perp_account_balance()`（总净值、可用 USDT、未实现盈亏）与 `perp_positions()`（批量返回持仓数量、均价、标记价、逐仓保证金 `isolated_margin`、强平价 `liquidation_price`、归一化维持保证金风险度 `margin_ratio`、保证金模式；含 Binance `isolatedWallet` 口径与 OKX `1/mgnRatio` 反转对齐）
- [x] **四所 Pre-Flight 账户模式核验与逐仓保证金调节 API**：实现单向持仓与联合保证金核验 `verify_one_way_mode()`、单合约设逐仓 + 表观杠杆 `prepare_isolated_symbol(symbol, leverage)`、以及逐仓保证金追补 `adjust_isolated_margin(symbol, amount)`，并在 `EngineRunner(live=False)` 下内置写操作安全锁
- [x] **暴露四所签名资金费真实账单流水至 PyO3**：在 `StrategyContext` 暴露 `funding_income(venue, symbol, start_ms)`，复用既有 `FundingFeeProvider`，并在 `MockRunner` 完整支持离线沙箱测试
- [x] **集成账户只读巡检至既有 `--status` 面板与 CLI**：直接在 `./scripts/restart_funding_arb_v2c.sh --status`（及 Rust 子命令 `arb-scanner check-perp-accounts`）中只读输出四所账户金额、单向持仓/保证金模式、活跃持仓详情与真实资金费账单连通性，不额外增加冗余脚本（Rust 641 项 + `pytest` 19 项单测全绿）

---

### ✅ Step 5（纯基建 3 — 已完成）：运行时动态 WebSocket 盘口订阅引擎 + 行情鲜活度与 Telegram 通知基建
- [x] **策略模块多策略订阅总管与运行时动态增删 WS 盘口订阅**：在 `src/strategy/subscription.rs` 新增多策略记名总管 `SubscriptionManager`（按 `(strategy_id, Quote|OrderBook)` + 启动静态 `pinned` 保底集合并需求，单向通过 `Topic::VenueSubscription { venue }` 广播目标集合，保持 `TopicBus` 纯粹发布/订阅），升级 `ArbitrageEngine` 为 `StreamMap` 动态增删流，并改造四所 `FuturesSource`（Binance / OKX / Gate 含异步快照代数 `sub_gen` 防竞态 / Bitget）与 `MockRunner` 支持运行期在线 `subscribe` / `unsubscribe`、退订本地增量簿清理及空订阅集静默挂起（`IdleParked`）
- [x] **独立行情缓存（`MarketDataCache`）多档盘口快照与单合约鲜活度暴露**：`MarketDataCache` 作为总线消费者订阅 `Topic::VenueSubscription` 自动跟进活跃合约并清理退订快照，向 Python `StrategyContext` 暴露 `latest_order_book`、`order_book_age_ms`、`quote_age_ms` 与 `subscribed_order_books`，支撑“WS 断流 `> 5s` 自动无感回退 REST `fetch_order_book`”（Rust 652 项 + `pytest` 20 项单测全绿）
- [x] **Rust `report` 即时通知总线与 `TelegramChannel` 渠道 + Shadow 监控接入**：在 `src/report/` 扩展 `ReportEvent::Notification` 即时事件、`ReportTracker::spawn_with_shutdown` 退出优雅排空与 `TelegramChannel`（复用 `reqwest` 代理、UTF-8 安全分片、429/5xx 退避重试与 Token 脱敏，全项目 Rust/Python 策略共用），通过 `Strategy::publish_report_notification` / `ctx.publish_notification` 接入 Shadow 模拟盘启停、开平仓三维归因、每 4h 状态汇总及 `--test-notify` 自检（零改动交易规则）

---

### ⏳ Step 6：`double_taker` 实盘执行与 `P0/P1` 风控闭环（严格按原规格书推进）
- [ ] **动态 24h 1h-K 线异源/脱锚黑名单定时巡检**：按原规格书第 3.2 节，定时校验跨所 24h 收盘价中位比值 `> 1.03` 的异源品种并纳入运行时黑名单
- [ ] **组装 `DoubleTakerDriver` 与防跛脚 `1s` 回滚状态机**：调用 Step 3 基建并发提交双腿市价/保护限价 IOC 单；单腿失败重试 2 次（间隔 `200ms`），仍失败则在 `1s` 内用 `reduce_only=True` 市价平掉已成交腿恢复零敞口
- [ ] **串联实盘风控闭环（Pre-Flight + `G3` 真实余额 + `P0` + `P1` + 真实账单对账 + 断路器）**：直接调用 Step 4/5 已就绪的账户/保证金/告警基建，激活启动 Pre-Flight、开仓补 `1x` 保证金、`P0`（55% 保证金浮亏双平 + 24h 冷却）、`P1`（每 3s ADL 币量对齐）、真实资金费/手续费回填对账及单日 `3%` 回撤断路器

---

### ⏳ Step 7（最终旗舰）：`maker_taker` 一挂一吃实盘执行状态机
- [ ] **`MakerTakerDriver` 状态机与大单自动拆分**：基于 Step 3 的 `Post-Only` / `LimitIoc` 与 Step 5 的动态实时 WS 盘口，实现薄腿 `GTX / Post-Only` 盘口一档挂单（拒单重挂 `<= 2` 次）+ 部分成交满 `$15`（可按小资金档位配置）立即触发厚腿 Taker 增量对冲 + 等待期每 `500ms` 检查顺风基差 `< 0.00%` 或满 `20s` 超时撤单与残余零头清洗（大资金单腿 `> $2,500` 自动拆单）

---

## 三、已搁置的模拟盘观察备忘（⏸️ 全部暂不实施，防小样本过拟合，保持原规格书口径）

> **说明（2026-12-18 拍板）**：以下根据短期模拟盘单笔/首晚报告生成的措施均**暂时搁置、不纳入当前开发计划、不修改任何策略规则或参数**，后续所有阶段仍严格遵循原规格书 [02_live_strategy_dev_spec.md](02_live_strategy_dev_spec.md) 推进。

- ⏸️ **【已搁置】OPT-01：短结算周期（`1h / 2h / 4h`）合约的 `P4` 费率倒挂提前解锁退出**（2026-12-17 记录，暂不改动）：
  - **现象**：首晚 15h 模拟盘中，`ARK-0004` 与 `BARD-0003`（`1h` 结算合约）开仓 1~2h 后费率反转倒挂，受 `min_hold_hours: 8` 约束满 `8.00h` 才退出。
  - **搁置原因**：单晚 2 笔样本极易导致过拟合，暂保持原规格书 `P4` 规则不变。

- ⏸️ **【已搁置】OPT-02：异周期（如 `1h vs 4h/8h`）双边极端费率下的“长周期大额付款 vs 短周期快速衰减”错配拦截**（2026-12-17 `NOT-0011` 记录，暂不改动）：
  - **现象**：`2026-12-17 06:30 UTC` `NOT` 负费率行情中，OKX (`1h`) 费率快速衰减而 Binance (`4h`) 结算点扣费较高导致单笔净亏 `-$1.0111`。
  - **搁置原因**：同上，属短期模拟盘个案观察，暂保持原规格书 `G4/G7` 口径不变。
