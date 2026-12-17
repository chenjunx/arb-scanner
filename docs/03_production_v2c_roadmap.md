# `Production_v2C` 跨所永续资金费率套利策略 — 分步实施进度计划表

> **关联需求规格书**：[02_live_strategy_dev_spec.md](02_live_strategy_dev_spec.md)  
> **维护约定**：每完成并通过验证一个里程碑（Step），立即在本文件中将对应阶段与子任务标记为 `[x] 已完成`，确保随时可查当前进度与剩余待办。

---

## 一、全局里程碑进度总览

| 阶段 | 里程碑名称 | 当前状态 | 核心产出与验收边界 |
| :---: | :--- | :---: | :--- |
| **Step 1** | **全市场只读套利信号扫描器** | ✅ **已完成** | 纯公开接口并发扫四所 3,000+ 配对、`G1~G7` 漏斗、乘数剥离与等币量凑整输出（零下单、零私钥） |
| **Step 2** | **独立策略 Redis 账本 + Shadow 影子模拟盘** | ✅ **已完成** | 独立命名空间 `arb_scanner:strategy:...`、盘口 VWAP 模拟开平仓、真实结算点计租、`P2/P3/P4` 退出与三维归因面板 |
| **Step 3** | **`double_taker` 双市价最小实盘闭环** | ⏳ **待开始（下一步）** | 四所 `reduce_only` 透传、真实合约可用余额接入 `G3`、双市价并发真实开平仓、单腿失败 `1s` 内自动回滚零敞口 |
| **Step 4** | **实盘前置配置与 `P0/P1` 防爆风控加固** | ⏳ 待开始 | Pre-Flight 自动核验逐仓 `2x` & 补 `1x` 保证金、`P0` 单腿亏 `55%` 双边强平 + 24h 冷却、`P1` 每 3s ADL 币量对齐 |
| **Step 5** | **交易所真实账单对账 + 断路器 + IM 告警** | ⏳ 待开始 | 真实资金费/手续费账单回填对账、动态 1h K 线异源黑名单、单日 `3%` 回撤断路器、飞书/TG/钉钉告警 |
| **Step 6** | **动态 WS 盘口订阅 + `maker_taker` 一挂一吃旗舰** | ⏳ 待开始 | 四所运行期动态增删 WS 盘口（5s 断流切 REST 兜底）、四所 `LimitIoc`、`Post-Only` 满 `$15` 增量对冲状态机与拆单 |

---

## 二、各阶段细粒度任务清单

### ✅ Step 1：全市场只读套利信号扫描器（已完成）
- [x] **Rust 四所公开批量市场快照**：新增独立的 `PerpMarketProvider::perpetual_market_snapshots`（Binance / OKX / Gate / Bitget 标记价、现货指数价、24h 成交额、最小下单额、精度、面值与默认费率）及 `flate2` `gzip` 透明解压（`src/exchange_info/`）
- [x] **Rust 按需 REST Top 20 盘口**：实现四所 `fetch_perp_order_book`（兼容 Bitget 浮点/字符串档位与各所深度档位参数）
- [x] **PyO3 只读绑定与沙箱扩展**：暴露 `perpetual_market_snapshots`、`fetch_order_book`、带 `contract_size` 缩放的 `PyOrderBook` 深度/VWAP 计算及 `MockVenueConfig` 注入（`src/py/`、`arb_scanner.pyi`）
- [x] **合约标准化与严格等币量凑整**：实现乘数前缀剥离（`1000000`/`1M` ~ `10`）、同所 `1000X`/`X` 共存否决、静态黑名单及全 `Decimal` 版 `compute_matched_order_contracts`（双腿币数误差 `<= 1.0%`，`strategies/funding_arb_v2c/contracts.py`）
- [x] **`G1 ~ G7` 准入漏斗与排序**：实现两阶段粗筛/精筛（含异周期 `1h/2h/4h/8h` 结算窗口首笔净收租 `> 0` 推演）、`Net_Edge_Score` 排序与高费率未进场诊断观察表（`strategies/funding_arb_v2c/gates.py`、`scanner.py`）
- [x] **`1k U` 迷你实盘预设与服务器联调**：完成 `1,000 U` 档位配置（[config_production_v2c.yaml](../configs/config_production_v2c.yaml)）并在 AWS EC2 实测 2.08 秒扫完四所全市场

---

### ✅ Step 2：独立策略 Redis 账本 + Shadow 影子模拟持仓闭环（已完成）
- [x] **Rust 层物理隔离的策略 Redis 客户端**：新增 `StrategyRedisStore`（强制限定 `arb_scanner:strategy:*` 前缀，物理隔离底座 `arb_scanner:orders` / `arb_scanner:positions`，支持空闲断线自动重连，`src/py/redis_store.rs`）
- [x] **策略私有账本与重启恢复**：实现 `StrategyLedger`（管理 `pairs`、`active_ids`、`leg_audits:*`、`funding_flows:*`、`cooldowns`）及离线同构 `InMemoryStrategyStore`（`strategies/funding_arb_v2c/ledger.py`）
- [x] **`ShadowDriver` 真实盘口模拟执行与三维归因**：按 `maker_taker`（含 `0.01%` 对冲延迟缓冲）或 `double_taker` 口径模拟建平仓，精确核算 `租金账 + 价差账 - 四笔手续费 = 净盈亏`（`strategies/funding_arb_v2c/execution.py`）
- [x] **真实历史结算资金费幂等记账**：持仓期间定时拉取两所已结算历史资金费率逐笔入账，跨重启不漏记、不重记（`strategies/funding_arb_v2c/guardian.py`）
- [x] **`P2 / P3 / P4` 持仓退出守护与 Kill-Switch**：实现 `P2`（`-3.50%` 跨所脱锚紧急止损 + 24h 冷却）、`P3`（满 8h 顺风基差闭合 `<= +0.02%` 且净赚 `>= +0.10%` 提前止盈）、`P4`（72h 到期 / 8h 净租金 `< 0` / 结算前 15m 预测费率倒挂 `<= -0.05%` 抢跑平仓）及本地 Kill-Switch 文件暂停开新仓
- [x] **账单看板与服务器常驻脚本**：支持 `--shadow`、`--status`、`--reset-shadow` 及 Linux 后台守护脚本 [restart_funding_arb_v2c.sh](../scripts/restart_funding_arb_v2c.sh)（`pytest` 14 项测试全绿）

---

### ⏳ Step 3：`double_taker` 双市价最小实盘下单闭环（未完成 — 下一步）
- [ ] **Rust 四所下单透传 `reduce_only: bool`**：在 `MarketOrderRequest` / `LimitIocOrderRequest` / `LimitOrderRequest` / `OrderRequest` 与 `Strategy` trait 新增 `reduce_only` 支持，透传 Binance (`reduceOnly`)、OKX (`reduceOnly`)、Gate (`reduce_only`)、Bitget (`reduceOnly: "YES"`)，确保平仓单绝不会反向开新仓
- [ ] **修复 `BinanceFuturesUserDataStream` 动态选币成交解析**：当收到未在启动静态列表预注册的 USDT 永续合约成交推送时，自动还原 `Symbol::new(base, "USDT")`
- [ ] **四所合约账户真实可用余额查询（`accounting::PerpAccountProvider`）**：在 `src/accounting/` 下为四所实现 `perp_account_balance()`（总净值、可用 USDT、未实现盈亏），接入 `G3` 门卫实盘可用保证金校验（双所可用 USDT `>= 1.05 * S_leg`）
- [ ] **Python `DoubleTakerDriver` 实盘执行与防跛脚回滚**：双腿并发提交真实市价单并通过 `on_order_event` 追踪成交终态；任一腿拒单/超时按 `200ms` 间隔重试最多 2 次，仍失败则在 `1s` 内对已成交腿发送 `reduce_only=True` 市价回滚单恢复零敞口
- [ ] **实盘启动仓位对账恢复**：`--live` 启动时加载 `arb_scanner:strategy:...:live:active_ids` 并与四所 `ctx.perp_position` 真实持仓交叉核验

---

### ⏳ Step 4：实盘前置配置与 `P0 / P1` 防爆风控加固（未完成）
- [ ] **交易所 Pre-Flight 前置自动核验与配置**：启动前核验单向持仓模式（`One-Way Mode`）、自动设置目标合约逐仓模式（`Isolated`）与表观杠杆 `2x`，开仓成交后通过 `adjust_isolated_margin` 补足锁定至 `1.0x` 有效杠杆安全垫
- [ ] **四所持仓保证金详情批量接口 `perp_positions`**：返回逐仓保证金 `isolated_margin`、标记价、强平价 `liquidation_price` 与维持保证金风险度 `margin_ratio`
- [ ] **激活 `P0` 单边强平防爆同步双平（`proactive_derisk`）**：任一腿逐仓保证金浮亏率 `>= 55%`（或 `marginRatio >= 50%` / 距强平价 `< 25%`）时，无视最小持仓时间立即 `double_taker` 双腿 `reduce_only` 市价全平并进入 `24h` 冷却
- [ ] **激活 `P1` 每 3 秒 ADL 自动减仓 / 异常敞口对齐（`adl_sync`）**：实时核对两所真实持仓底层币数，偏差 `> max(最小步长, 2%)` 时立即在多出的一腿发送 `reduce_only` 市价单削减对齐（若一腿归零则另一腿立即清零）

---

### ⏳ Step 5：交易所真实账单对账 + 断路器 + IM 告警（未完成）
- [ ] **真实资金费与手续费账单对账**：定时拉取四所签名 `funding_history / income_history` 真实账单流水与订单真实手续费，精确写入 `funding_flows` 与 `PairPosition` 三维归因字段（替代理论估算）
- [ ] **动态异源指数黑名单巡检**：每小时拉取候选对过去 24h 的 1h K 线收盘价，若两所单币价格中位比值 `> 1.03` 自动加入动态黑名单
- [ ] **账户级全局断路器**：单日全账户总净值回撤 `>= 3.0%` 自动暂停开新仓 `24h`；连续 `2` 次对冲回滚异常自动写入全局 Kill-Switch 锁定并告警
- [ ] **外部 IM 实时推送**：支持 Telegram / 飞书 / 钉钉 Webhook 推送建平仓归因战报、`P0/P1/P2` 风控动作与断路器最高级别告警

---

### ⏳ Step 6：运行时动态 WS 盘口订阅 + `maker_taker` 一挂一吃旗舰执行器（未完成）
- [ ] **四所运行时动态增删 WebSocket 盘口订阅**：改造 `ArbitrageEngine` 与四所 `FuturesSource` 支持运行期动态 `SUBSCRIBE / UNSUBSCRIBE`（仅订阅粗筛入围候选与活跃持仓的 Top 20 实时盘口）
- [ ] **WS 断流 5 秒自动切 REST 兜底**：`LinkHealthMonitor` 检测到某所 WS 断流 `> 5s` 时暂停该所新开仓，并自动回退至 Step 1 的 `fetch_order_book` REST 通道继续守护存量持仓平仓
- [ ] **补齐四所 `LimitIoc` 与 1 秒 REST 查单回补**：补齐 OKX / Gate / Bitget 带 `0.5%` 滑点保护上限的 `LimitIoc` 下单及 `OrderManager` 1s REST 轮询兜底防私有 WS 丢包
- [ ] **`MakerTakerDriver` 一挂一吃状态机与大单拆分**：实现薄腿 `GTX / Post-Only` 盘口一档挂单（拒单最多重挂 2 次）+ 部分成交满 `$15` 立即触发厚腿 Taker 增量对冲 + 等待期每 `500ms` 检查顺风基差 `< 0.00%` 或满 `20s` 超时撤单与残余零头清洗（大资金单腿 `> $2,500` 自动分拆 2~3 笔）

---

## 三、Shadow 实盘模拟观察与待优化项记录（Backlog）

- [ ] **OPT-01：短结算周期（`1h / 2h / 4h`）合约的 `P4` 费率倒挂提前解锁退出**（2026-12-17 观察记录，继续观察确认后再改）：
  - **现象**：在首晚 15h 模拟盘数据中，`ARK-0004` 与 `BARD-0003`（均为 `1h` 高频结算合约）开仓 1~2 小时后资金费率发生反转倒挂，但因 `min_hold_hours: 8`（按传统 `8h` 周期设计）锁住了 `P4`（`fr_decay` / `fr_pre_settle`），导致仓位在里面多承受了 5~6 次 `1h` 反向扣费，直到刚满 `8.00h` 才触发 `fr_decay` 平仓（`ARK-0004` 期间租金亏损 `-$0.6319`）。
  - **备选优化方案**：将 `P4` 倒挂防线的解锁条件由固定 `8 小时` 改为按合约实际结算周期自适应——例如**至少经历过 `1 ~ 2` 轮实际结算（`1h` 币满 `2h`、`2h` 币满 `2~4h`、`4h` 币满 `4h`、`8h` 币满 `8h`）后**，若连续两轮已结算净租金 `< 0` 或距下一轮结算 `<= 15m` 预测严重倒挂（`fr_pre_settle`），即允许提前平仓止血，不再硬扛满 8 小时。
