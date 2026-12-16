# 跨交易所永续合约资金费率套利 — 实盘策略开发技术规格说明书（`Production_v2C`）

> **文档定位**：面向实盘量化开发者的**工程级策略需求与技术规格书（PRD & Technical Spec）**。所有规则、数学公式、阈值参数与异常处理状态机均严格源自课题 01（`2020~2026` 全量无幸存者偏差回测与 `2026 OOS` 盲测夏普 `3.135`）实证结论，可直接作为编写实盘交易系统的唯一准则。  
> **策略代号**：`funding_arb_prod_v2c_smallcap`  
> **目标交易所**：`Binance (USDT-M)`、`OKX (USDT-Swap)`、`Gate.io (USDT-Perp)`、`Bitget (USDT-M)`  
> **目标资金规模**：个人小资金 **`1,000 U` / `5,000 U` / `10,000 U (默认主配置)` / `50,000 U`**

---

## 1. 系统整体架构与核心设计原则

### 1.1 三大工程铁律
1. **严格等币量 Delta 中性（Coin-Matched Delta-Neutral）**：开仓双腿锁定的**底层标的币数量** $Q_{\text{coin}}$ 必须严格相等（误差 $< 1\%$），绝不允许按“两边各买 1,000 U 整数金额但币数差 5%”的粗糙方式下单。
2. **任何时刻不允许裸露单腿过夜/超时（Zero Naked Exposure）**：任何异常（一腿拒单、部分成交超时、交易所 ADL 自动减仓、单边插针接近强平）的最高优先级处置动作永远是**将双腿净敞口迅速恢复为 `0`**。
3. **所内独立风控，不依赖链上紧急划转救火**：实盘默认单腿有效杠杆 **`1.0x`**，配合毫秒级**单腿浮亏 `45%~55%` 主动双边同步市价强平（`dual_unwind`）**，在单所保证金耗尽前提前带对冲安全离场。

### 1.2 实盘系统模块拓扑图

```mermaid
flowchart TD
    A["1. 合约元数据与黑名单校准器<br>(定时每 1h 刷新)"] --> B["2. 实时行情与费率订阅层<br>(WebSocket Orderbook Top20 + Mark/Index/Funding)"]
    B --> C["3. 信号计算与 7 道准入门卫引擎<br>(两期确认 + 顺风基差 + 1.25x 动态成本覆盖)"]
    C -->|"生成开仓指令"| D["4. 一挂一吃执行器 & 防跛脚状态机<br>(薄腿 Post-Only Maker + 厚腿毫秒级 Taker 对冲)"]
    B --> E["5. 持仓生命周期与秒级风控守护器<br>(P0 单腿55%主动双平 / P1 ADL对齐 / P2~P4 止盈衰减)"]
    D --> F["6. 本地状态持久化与三维归因账本<br>(SQLite/Postgres: 租金账 + 价差账 - 摩擦账)"]
    E -->|"触发平仓指令"| D
    E -->|"紧急告警"| G["7. 监控推送与断路器<br>(Telegram/飞书/钉钉 + Kill-Switch)"]
```

---

## 2. 交易所账户前置配置规范（Pre-Flight Setup）

实盘程序启动前，必须在四家交易所通过 API 自动核验并强制对齐以下账户配置（核验不通过直接拒绝启动）：

| 配置项 | 强制标准值 | 工程原因说明（防踩坑必读） |
| :--- | :--- | :--- |
| **合约结算本位** | 仅限 **`USDT` 本位永续合约** | 剔除 USDC 本位、币本位（Coin-M）及交割合约，防止保证金计价汇率错配。 |
| **持仓方向模式** | **单向持仓模式（`One-Way Mode`）** | 统一各所下单 `side` 与 `reduceOnly=True` 平仓语义，避免双向持仓 `posSide` 弄反导致平仓变加仓。 |
| **保证金模式** | **逐仓模式（`Isolated`）** 且**关闭自动追加保证金** | 将单币种极端黑天鹅物理隔离在该仓位自身保证金内，绝不连累同所其他套利槽位。 |
| **交易所表观杠杆 vs 实际有效杠杆** | 表观杠杆设 **`2x`**，但单腿下单名义市值严格等于 **`1.0x` 该槽位单所分配本金**（开仓后立即通过 `adjust_isolated_margin` 补足至 `1.0x` 逐仓保证金，或预留足额保证金） | 若交易所表观杠杆直接设 `1x`，开仓瞬间扣除手续费或微幅盘口价差极易触发 `Insufficient Margin` 拒单；表观设 `2x` 但按 `1.0x` 实际本金控仓并锁定逐仓保证金，既 `100%` 杜绝开仓拒单，又保持 `+90.5%` 的 `1.0x` 真实强平安全垫！ |
| **联合保证金 / 跨币种抵押** | **关闭（单币种 USDT 保证金）** | 防止账户内其他小币种资产折算率波动干扰保证金率计算。 |

### 2.1 四档小资金账户参数预设表

假设总本金为 $E_{\text{total}}$，初始建议将资金按 **`Binance 30% : OKX 25% : Gate 25% : Bitget 20%`** 分配在四所合约账户（每周末在无持仓闲暇期手动或脚本做一次跨所余额归集即可，盘中绝不跨链搬钱）：

| 参数字段 | `1k U` 迷你实盘 | `5k U` 进阶实盘 | `1万 U` 核心主基准 | `5万 U` 稳健规模 |
| :--- | :---: | :---: | :---: | :---: |
| 总本金 `total_capital_usd` | `1,000` | `5,000` | **`10,000`** | `50,000` |
| 最大并发币种槽位数 `max_positions` | `5` | `5` | **`5`** | `5` |
| 单槽位双边总本金 `slot_total_usd` | `200` | `1,000` | **`2,000`** | `10,000` |
| **单槽位单腿目标下单额 `single_leg_usd`** | **`100`** | **`500`** | **`1,000`** | **`5,000`** |
| **双所最小 24h 成交额门槛 `min_24h_qvol_usd`** | **`500,000` (`50万`)** | **`1,000,000` (`100万`)** | **`1,000,000` (`100万`)** | **`5,000,000` (`500万`)** |
| 单腿有效杠杆 `effective_leverage` | `1.0x` | `1.0x` | **`1.0x`** | `1.0x` |
| 默认执行模式 `execution_style` | `maker_taker` | `maker_taker` | **`maker_taker`** | `maker_taker` (大单拆 2~3 笔) |

---

## 3. 合约标准化、同名异币拦截与等币量凑整算法（防呆第一关）

> **⚠️ 血泪警告**：跨所套利实盘代码 `80%` 的致命事故出在**“乘数合约没折算（如一边空了 `1000PEPE`、另一边多了 `PEPE`）”**、**“张数面值 `contractSize` 没乘”**以及**“同名异币（两家交易所叫同一个代号但根本不是同一个项目）”**！开发时必须严格实现以下三步标准化。

### 3.1 乘数前缀与“张 -> 底层币”统一折算公式
对任意交易所 $E$ 的某个 USDT 永续合约：
1. **识别面值乘数 $M_E$**：按前缀长度降序匹配合约 Base Symbol 中的乘数前缀：`1000000` / `1M` ($\rightarrow 10^6$)、`100000` ($\rightarrow 10^5$)、`10000` ($\rightarrow 10^4$)、`1000` ($\rightarrow 10^3$)、`100` ($\rightarrow 10^2$)、`10` ($\rightarrow 10^1$)，剥离前缀得到候选 `canonical_coin`（例如 `1000PEPE` $\rightarrow$ `canonical_coin = "PEPE"`, $M_E = 1000$；无前缀则 $M_E = 1$）。
   - **同所共存否决规则**：若同一家交易所同时存在 `1000X` 和 `X` 两个独立合约（如历史上部分交易所的 `1000CAT` 与 `CAT`），严禁自动剥离合并，必须视为两个独立币种！
2. **读取单张合约包含的报价单位数 `contract_size` ($C_{\text{sz}, E}$)**（CCXT 中为 `market["contractSize"]`，Binance 通常为 `1`，OKX/Gate 常为 `0.01`、`10`、`10000` 等）：
   - **每 `1 张/1 合约下单单位` 对应的真实底层币数量**：
     $$U_{\text{coin}, E} = C_{\text{sz}, E} \times M_E$$
   - **每 `1 枚真实底层币` 对应的归一化币单价**：
     $$P_{\text{coin}, E} = \frac{P_{\text{raw}, E}}{M_E}$$
     （注意：大多数交易所对 `1000PEPE` 的报价 $P_{\text{raw}}$ 是 `1,000 枚 PEPE` 的价格，因此除以 $M_E$ 即得单枚 `PEPE` 价格；上线前必须用实时现货指数价校验 $P_{\text{coin}, S} / P_{\text{coin}, L} \in [0.985, 1.015]$！）。

### 3.2 同名异币与下架风险三重硬黑名单
1. **静态已知异源/同名异币黑名单（直接硬编码拦截）**：
   - 课题 01 历史审计已确认存在跨所异源指数或同名异币的品种对：`(AI, gate)`、`(ALL, binanceusdm/gate)`、`(H100, gate)` 及任何两所历史 24h 收盘价中位比值 $\text{median}(\max(P_A, P_B)/\min(P_A, P_B)) > 1.03$ 的币对。
2. **实时现货指数价（Index Price）一致性硬校验（最可靠防线！）**：
   - 开仓前同时读取空头所与多头所的**现货指数价格** $\text{Idx}_{\text{coin}, S}, \text{Idx}_{\text{coin}, L}$，必须满足：
     $$\frac{|\text{Idx}_{\text{coin}, S} - \text{Idx}_{\text{coin}, L}|}{\min(\text{Idx}_{\text{coin}, S}, \text{Idx}_{\text{coin}, L})} \le 1.5\%$$
   - 若两所背后的现货指数价格本身相差超过 `1.5%`，说明两所追踪的根本不是同一个底层现货池或某一所指数源已卡死，**无条件禁止开仓**！
3. **合约状态校验**：两所合约状态均须为 `active / TRADING`（非 `reduce_only`、非交割下架倒计时 `< 72h`）。

### 3.3 双腿严格等币量（Coin-Matched）下单张数凑整参考实现

```python
import math


def compute_matched_order_contracts(
    slot_total_usd: float,
    price_coin_short: float,
    price_coin_long: float,
    unit_coin_short: float,   # 空头所 1 最小下单步长(lot)对应的底层币数 = lot_step_S * contract_size_S * mult_S
    unit_coin_long: float,    # 多头所 1 最小下单步长(lot)对应的底层币数 = lot_step_L * contract_size_L * mult_L
    lot_step_short: float,    # 空头所最小下单数量步长 (如 1 张 或 0.1)
    lot_step_long: float,     # 多头所最小下单数量步长
    min_notional_short: float,
    min_notional_long: float,
    max_coin_mismatch_pct: float = 1.0,
) -> tuple[float, float, float] | None:
    """计算严格等底层币量的双所下单数量 (qty_short, qty_long, matched_coins)。若无法对齐则返回 None。"""
    # 1. 目标底层币总数 Q = C_slot / (P_S + P_L)，确保双腿合计名义市值 == slot_total_usd (1.0x 无杠杆)
    target_coins = slot_total_usd / (price_coin_short + price_coin_long)

    # 2. 取两所底层币最小步长中较大者作为对齐网格基准，先在粗粒度侧向下取整，再在细粒度侧四舍五入匹配
    if unit_coin_short >= unit_coin_long:
        n_steps_s = math.floor(target_coins / unit_coin_short)
        if n_steps_s <= 0:
            return None
        coins_s = n_steps_s * unit_coin_short
        n_steps_l = max(1, round(coins_s / unit_coin_long))
        coins_l = n_steps_l * unit_coin_long
    else:
        n_steps_l = math.floor(target_coins / unit_coin_long)
        if n_steps_l <= 0:
            return None
        coins_l = n_steps_l * unit_coin_long
        n_steps_s = max(1, round(coins_l / unit_coin_short))
        coins_s = n_steps_s * unit_coin_short

    # 3. 校验双腿实际底层币数量偏差必须 <= 1.0%
    mismatch_pct = abs(coins_s - coins_l) / min(coins_s, coins_l) * 100.0
    if mismatch_pct > max_coin_mismatch_pct:
        return None

    # 4. 校验两所最小下单名义金额 (如 Binance 5 USDT / OKX 最小张数)
    notional_s = coins_s * price_coin_short
    notional_l = coins_l * price_coin_long
    if notional_s < min_notional_short or notional_l < min_notional_long:
        return None

    qty_short = round(n_steps_s * lot_step_short, 8)
    qty_long = round(n_steps_l * lot_step_long, 8)
    return qty_short, qty_long, 0.5 * (coins_s + coins_l)
```

---

## 4. 实时核心指标计算公式（零歧义定义）

### 4.1 动态结算周期识别与 `8h` 等效资金费率折算
**严禁把资金费率结算周期写死为 `8h`！** 遇到高费率山寨币时，Binance/OKX/Gate/Bitget 会动态将结算间隔缩短至 `4h`、`2h` 甚至 `1h`（例如 Gate 结算间隔为 `1h`、单次费率 `+0.10%`，而 Binance 结算间隔为 `8h`、单次费率 `+0.20%`——折算到 `8h` 等效口径后 Gate 其实是 **`+0.80%/8h`**，此时必须**做空 Gate、做多 Binance**，若不折算方向会完全做反！）。

1. **实时获取结算周期 $\Delta \tau_E$（单位：小时）**：
   - 优先读取交易所资金费率接口返回的 `fundingIntervalHours`（值域 $\{1, 2, 4, 8\}$）；
   - 若接口未直接返回，用该合约最近两次历史结算时间戳之差 `(ts_last - ts_prev) / 3600` 实时推算并做双重核验。
2. **折算 `8h` 等效资金费率（百分比 `%`）**：
   $$r_{8h}(E, t_0) = r_{\text{raw}}(E, t_0) \times \frac{8}{\Delta \tau_E} \times 100\%$$
   - `t0`（当期）：取当前正在生效/即将结算一期的实时预测/锁定资金费率（搭配最近一次已实现 `8h` 窗口费率交叉验证）；
   - `t-1`（前一期确认窗口）：取该合约过去 `[t0 - 8h, t0)` 窗口内已实际结算的所有资金费率之和（百分比 `%`）。
3. **锁定多空方向与两期费率差**：
   - 空头所 $S = \arg\max_E r_{8h}(E, t_0)$，多头所 $L = \arg\min_E r_{8h}(E, t_0)$（满足 $S \neq L$）：
     $$\Delta FR_{t_0} = r_{8h}(S, t_0) - r_{8h}(L, t_0)$$
     $$\Delta FR_{t_{-1}} = r_{8h,\text{realized}}(S, t_{-1}) - r_{8h,\text{realized}}(L, t_{-1})$$
   - *注*：$\Delta FR_{t_{-1}}$ 必须按**同一方向 $(S - L)$ 带符号计算**，若前一期方向相反（负值），说明当期只是瞬时毛刺，不得通过确认！

### 4.2 基于实时订单簿（Orderbook Top 20）的可执行基差与真实滑点
在实盘中，我们拥有比历史 K 线回测更精准的武器——**实时盘口挂单簿（Orderbook）**！设单腿拟下单金额为 $S_{\text{leg}}$（例如 `1万 U` 账户下 $S_{\text{leg}} = \$1,000$）：

1. **计算吃单成交均价（VWAP）与盘口中间价（Mid Price）**：
   - 空头所买一价 $B_{S,1}$、卖一价 $A_{S,1}$，中间价 $P_{\text{mid}, S} = \frac{B_{S,1} + A_{S,1}}{2}$（全部折算为单枚底层币价）；
   - 多头所买一价 $B_{L,1}$、卖一价 $A_{L,1}$，中间价 $P_{\text{mid}, L} = \frac{B_{L,1} + A_{L,1}}{2}$；
   - 模拟在空头所市价卖出金额 $S_{\text{leg}}$ 穿透买盘（Bids）得到的加权成交均价 $P_{\text{vwap\_bid}, S}(S_{\text{leg}})$；
   - 模拟在多头所市价买入金额 $S_{\text{leg}}$ 穿透卖盘（Asks）得到的加权成交均价 $P_{\text{vwap\_ask}, L}(S_{\text{leg}})$。
2. **实时盘口中间基差 $\text{Spread}_{\text{open}}$ 与单笔真实冲击滑点**：
   $$\text{Spread}_{\text{open}}(\%) = \frac{P_{\text{mid}, S} - P_{\text{mid}, L}}{P_{\text{mid}, L}} \times 100\%$$
   $$\text{Slip}_{\text{taker}, S}(\%) = \frac{P_{\text{mid}, S} - P_{\text{vwap\_bid}, S}(S_{\text{leg}})}{P_{\text{mid}, S}} \times 100\%, \quad \text{Slip}_{\text{taker}, L}(\%) = \frac{P_{\text{vwap\_ask}, L}(S_{\text{leg}}) - P_{\text{mid}, L}}{P_{\text{mid}, L}} \times 100\%$$
3. **预估四笔来回总摩擦成本 $\widehat{\text{Cost}}_{4\text{-leg}}(\%)$（单腿名义本金口径）**：
   - 若采用**保守双市价（`double_taker`）**：
     $$\widehat{\text{Cost}}_{4\text{-leg}} = 2 \times \left(\text{Fee}_{\text{taker}, S} + \text{Fee}_{\text{taker}, L} + \text{Slip}_{\text{taker}, S} + \text{Slip}_{\text{taker}, L}\right)$$
   - 若采用**小资金一挂一吃（`maker_taker`，薄腿 $E_{\text{thin}}$ 挂买一/卖一 Maker，厚腿 $E_{\text{thick}}$ 市价 Taker）**：
     - 盘口较薄一腿定义为 $\text{Slip}_{\text{taker}}$ 较大的一所 $E_{\text{thin}}$，较厚一腿为 $E_{\text{thick}}$；
     - Maker 腿挂在买一/卖一不穿过价差（滑点 $\approx 0$），仅 Taker 腿承担吃单滑点与延迟缓冲 `0.01%`：
       $$\widehat{\text{Cost}}_{4\text{-leg}} = 2 \times \left(\text{Fee}_{\text{maker}, E_{\text{thin}}} + \text{Fee}_{\text{taker}, E_{\text{thick}}} + \text{Slip}_{\text{taker}, E_{\text{thick}}} + 0.01\%\right)$$

---

## 5. 开仓信号准入漏斗（7 道门卫 Checklist）与打分排序

扫描器每 **60 秒**（在整点结算前 30 分钟内加密至每 **10 秒**）对全市场跨所候选币对执行一次 7 道门卫过滤，**必须全部满足（AND）**才允许进入待开仓队列：

| 门卫序号 | 门卫名称 | 精确准入数学条件 | 默认参数值 |
| :---: | :--- | :--- | :---: |
| **G1** | 标的合规与指数价锚定 | 非黑名单 && 两所 `TRADING` && $\|\text{Idx}_S - \text{Idx}_L\| / \min(\text{Idx}) \le 1.5\%$ | `<= 1.5%` |
| **G2** | 宏观+微观双重流动性门槛 | $\min(V_{24h, S}, V_{24h, L}) \ge V_{\min}$ **且** 两所 Orderbook Top 10 档累计深度均 $\ge 5 \times S_{\text{leg}}$ | `1万U`: `$1,000,000` |
| **G3** | 槽位与双所可用保证金充足 | 当前总持仓数 $< N_{\max}$ && 该币种未持仓 && 两所可用 USDT 均 $\ge 1.05 \times S_{\text{leg}}$ | `N_max = 5` |
| **G4** | 两期费率差持续确认 | $\Delta FR_{t_0} \ge T_{\text{enter}}$ **且** 同向 $\Delta FR_{t_{-1}} \ge T_{\text{confirm}}$ | `0.20%` & `0.10%` |
| **G5** | 顺风进场基差区间保护 | $S_{\min} \le \text{Spread}_{\text{open}} \le S_{\max}$（空头开仓价高于多头开仓价，拒绝逆风与异常脱锚） | `+0.05% ~ +5.00%` |
| **G6** | 动态四笔摩擦 `1.25x` 覆盖 | $1.8 \times \Delta FR_{t_0} + 0.6 \times \max(0, \text{Spread}_{\text{open}}) \ge 1.25 \times \widehat{\text{Cost}}_{4\text{-leg}}$ | `1.25x` |
| **G7** | 结算时点窗口优选（实盘增强） | 距离两所中下一次净正向收租结算时刻 $\le 2.5\text{ 小时}$（避免刚结算完白扛 7.5 小时价格波动才收第一笔租） | `<= 2.5h` |

### 多候选信号并发排序规则
当同一时刻通过 7 道门卫的币种数量超过剩余空闲槽位数时，按**净预期边际得分（`Net_Edge_Score`）**从高到低择优录取，每个 `canonical_coin` 全账户最多只允许开 1 对跨所组合：
$$\text{Net\_Edge\_Score} = \left[1.8 \times \Delta FR_{t_0} + 0.6 \times \max(0, \text{Spread}_{\text{open}})\right] - 1.25 \times \widehat{\text{Cost}}_{4\text{-leg}}$$

---

## 6. 下单执行引擎：“一挂一吃（Maker-Taker）”与防跛脚单状态机

这是小资金把 `2026 OOS` 夏普从 `1.743` 推升至 **`3.135`** 的核心工程模块。开发者必须按以下确定性状态机实现（支持通过配置一键切换 `maker_taker` 与 `double_taker`）：

### 6.1 `maker_taker`（一挂一吃）标准开/平仓状态机流程
1. **Step 1 — 选定挂单腿与吃单腿**：
   - 比较空头所与多头所当前盘口吃单滑点：令滑点较大（盘口较薄）的一所作为 **Maker 挂单腿 $E_M$**，盘口较厚（流动性更好）的一所作为 **Taker 对冲腿 $E_T$**。
2. **Step 2 — 发送 `Post-Only` 盘口最优限价单（Maker）**：
   - 若 $E_M$ 需卖出（开空或平多）：以 `max(卖一价, 买一价 + 1 tick)` 挂 **`GTX / Post-Only` 只做 Maker 限价卖单**，数量 $Q_M$；
   - 若 $E_M$ 需买入（开多或平空）：以 `min(买一价, 卖一价 - 1 tick)` 挂 **`GTX / Post-Only` 只做 Maker 限价买单**，数量 $Q_M$；
   - 若因盘口瞬间跳动导致 `Post-Only` 被撮合引擎拒单（避免变成 Taker），最多重挂 `2` 次。
3. **Step 3 — WebSocket 成交回报监听与实时增量对冲（Partial-Fill Sync）**：
   - 监听 $E_M$ 的订单成交推送（同时每 `1 秒` REST 轮询兜底防丢包）：
   - 设 $E_M$ 累计已成交底层币数为 $Q_{M,\text{filled}}$，$E_T$ 累计已对冲底层币数为 $Q_{T,\text{hedged}}$，未对冲敞口 $\Delta Q = Q_{M,\text{filled}} - Q_{T,\text{hedged}}$；
   - **一旦 $\Delta Q$ 达到 $E_T$ 的最小下单步长且名义价值 $\ge \$15$，立即在 $E_T$ 发送市价单（或穿 0.3% 保护限价的 `IOC` 单）对冲 $\Delta Q$**！绝不允许等 Maker 单 100% 全部成交完才去对冲！
4. **Step 4 — 超时、盘口跑飞撤单与残余零头清洗（Anti-Legging Guard）**：
   - **最大挂单等待时长 `maker_timeout_sec = 20 秒`**：
   - 在等待期间，每 `500ms` 重新计算当前两所实时基差与 $E_T$ 可执行价格：若实时顺风基差跌破 **`0.00%`**（无利可图），或满 `20 秒` 仍未完全成交：
     1. 立即撤销 $E_M$ 剩余未成交挂单（等待 `CANCELLED` 终态确认，拿到最终精确 $Q_{M,\text{filled}}$）；
     2. 计算最终残差 $\Delta Q_{\text{final}} = Q_{M,\text{filled}} - Q_{T,\text{hedged}}$：
        - 若 $\Delta Q_{\text{final}}$ 满足 $E_T$ 最小下单门槛 $\rightarrow$ 在 $E_T$ 市价补齐对冲，若双腿已对齐名义市值 $\ge 30\% \times S_{\text{leg}}$ 则保留该缩小版对冲仓位进入持仓监控；
        - 若 $\Delta Q_{\text{final}}$ 因小于 $E_T$ 最小下单额无法对冲（或总成交不足 `$30`） $\rightarrow$ **立即在 $E_M$ 发送 `reduceOnly=True` 市价单把已成交部分原路平掉**，恢复零敞口！

### 6.2 `double_taker`（双边并发市价/IOC 兜底模式）
- 用于**第一阶段实盘联调**以及**所有紧急风控平仓（`proactive_derisk` / `emergency_sl` / `ADL 对齐`）**：
- 使用 `asyncio.gather()` 并发向两所同时发送带 `0.5%` 滑点上限保护的 `IOC` 限价吃单（或直接 `MARKET` 市价单）；
- 若其中一所成功成交、另一所因网络抖动或限频失败：立即重试失败腿 `2` 次（间隔 `200ms`）；若仍失败，**第 `1` 秒内立即把已成交那一腿市价 `reduceOnly` 平掉并触发告警**！

---

## 7. 持仓生命周期与 5 级退出/风控守护规范（按优先级 P0 -> P4 执行）

守护进程对每一个活跃持仓每 **1 秒**（WebSocket 驱动 + 定时心跳）按以下优先级顺序逐条检查，命中高优先级规则立即执行：

### 🚨 P0（生死红线，毫秒/秒级）：单边强平防爆同步双平（`proactive_derisk`）
- **触发条件**（满足任一即触发）：
  1. 空头腿单所保证金未实现亏损率：
     $$\text{LossRatio}_S = \frac{\max(0, P_{\text{mark}, S} - P_{\text{entry}, S}) \times Q}{M_{\text{isolated}, S}} \ge \mathbf{55.0\%}\quad (\text{保守可设 } 45.0\%)$$
  2. 多头腿单所保证金未实现亏损率：
     $$\text{LossRatio}_L = \frac{\max(0, P_{\text{entry}, L} - P_{\text{mark}, L}) \times Q}{M_{\text{isolated}, L}} \ge \mathbf{55.0\%}$$
  3. 交易所接口直接推送该仓位维持保证金率风险度 `marginRatio >= 50%` 或距离该所强平价 `liquidationPrice` 不足 **`25%`**。
- **执行动作**：**无视最小持仓时间，强制采用 `double_taker` 双所并发 `reduceOnly=True` 市价全平双腿**！并将该币种加入 `24h` 冷却名单，同时推送最高级别告警。

### 🚨 P1（黑天鹅防线，每 3 秒）：ADL 自动减仓 / 单边异常敞口自动对齐
- **触发条件**：查询两所实际持仓底层币数 $Q_{\text{pos}, S}, Q_{\text{pos}, L}$，若发生单边被交易所 ADL 自动减仓、误触强平或手工干预导致：
  $$|Q_{\text{pos}, S} - Q_{\text{pos}, L}| > \max(\text{最小下单步长}, 0.02 \times \max(Q_{\text{pos}, S}, Q_{\text{pos}, L}))$$
- **执行动作**：立即在仓位较多的一所发送 `reduceOnly=True` 市价单削减多余敞口；若任一腿仓位已归零，立即将另一腿剩余仓位全部市价清零。

### ⚠️ P2（跨所脱锚止损网，每 10 秒）：`emergency_sl`
- **触发条件**：当某所暂停充提或极端单所软逼空导致双腿合计跨所基差出现异常巨额浮亏，单腿等效价格浮亏触及 `-3.50%`：
  $$\text{SingleLegPricePnL}(\%) = \frac{(P_{\text{entry}, S} - P_{\text{ask}, S}) + (P_{\text{bid}, L} - P_{\text{entry}, L})}{0.5 \times (P_{\text{entry}, S} + P_{\text{entry}, L})} \times 100\% \le \mathbf{-3.50\%}$$
- **执行动作**：采用 `double_taker` 双所并发市价平仓止损，防止跨所基差无限拉大。

### 💰 P3（高周转锁利核心，持仓满 `8h` 后每 15 秒检查）：顺风基差闭合提前止盈（`spread_tp`）
- **触发条件**（三项同时满足）：
  1. 已持仓时长 $h_{\text{held}} \ge \text{min\_hold\_hours}$（默认 **`8 小时`**，确保至少吃满一轮核心资金费）；
  2. 当前跨所剩余价差已收敛闭合：
     $$\text{Spread}_{\text{rem}}(\%) = \frac{P_{\text{mid}, S} - P_{\text{mid}, L}}{P_{\text{mid}, L}} \times 100\% \le \mathbf{+0.02\%}$$
  3. 单腿等效价差收敛毛收益 $\ge \mathbf{+0.35\%}$，且**累计已实际入账净资金费 + 当前可执行价差收益 $\ge$ 本轮真实开仓成本 + 预估平仓成本 + `0.10%` 净安全垫**。
- **执行动作**：从容调用 **`maker_taker`（一挂一吃）** 平仓锁利，释放槽位捕捉下一个高费率标的！

### ⏱️ P4（常规收租退出，每 `1h` 结算点后 & 满 `72h` 检查）：费率衰减（`fr_decay`）与到期轮换（`max_hold`）
- **触发条件**（满足任一，且 $h_{\text{held}} \ge 8\text{h}$）：
  1. **过去 `8h` 滚动实际到手净资金费率差转负**：每满 `8h` 核查该仓位过去 `8h` 实际入账资金费总额 $< 0\text{ USDT}$（兼容拓展：若两所下一期即将生效的 `8h` 等效费率差已明显倒挂 $\Delta FR_{\text{next}} \le -0.05\%$ 且距离结算不足 `15 分钟`，可提前在结算前平仓免交倒挂费率！）；
  2. **达到最大持仓时间**：$h_{\text{held}} \ge \mathbf{72\text{ 小时}}$（强制释放槽位，防止资金长期僵死在费率平庸的老仓位上）。
- **执行动作**：调用 **`maker_taker`（一挂一吃）** 标准平仓流程退出。

---

## 8. 标准化实盘配置文件模板（`config_production_v2c.yaml`）

开发实盘工程时，直接将以下 YAML 作为核心策略配置加载：

```yaml
strategy:
  id: "funding_arb_prod_v2c_smallcap"
  enabled_exchanges: ["binanceusdm", "okx", "gate", "bitget"]
  quote_currency: "USDT"

capital_and_slots:
  # 可选预设档位: 1000 / 5000 / 10000 (默认主基准) / 50000
  total_capital_usd: 10000.0
  max_positions: 5
  effective_leverage: 1.0          # 真实单腿有效杠杆严格锁定 1.0x
  exchange_nominal_leverage: 2     # 交易所接口表观杠杆设 2x 防开仓拒单，逐仓保证金按 1.0x 锁定
  min_free_margin_buffer: 1.05     # 单所可用余额需 >= 1.05 * single_leg_usd

liquidity_and_blacklist:
  # 按总本金匹配: 1kU->500000 | 5kU~10kU->1000000 | 50kU->5000000
  min_24h_qvol_usd: 1000000.0
  min_top10_depth_mult: 5.0        # Orderbook 前 10 档挂单厚度 >= 5 * single_leg_usd
  max_index_price_diff_pct: 1.50   # 两所现货指数价最大允许偏差 (%)，防同名异币
  max_coin_lot_mismatch_pct: 1.00  # 双腿凑整后底层币数量最大允许误差 (%)
  static_blacklist_pairs:
    - {coin: "AI", exchange: "gate"}
    - {coin: "ALL", exchange: "binanceusdm"}
    - {coin: "ALL", exchange: "gate"}
    - {coin: "H100", exchange: "gate"}

entry_gates:
  enter_fr_8h_pct: 0.20            # t0 当期 8h 等效费率差门槛 (%)
  require_confirm_2p: true
  prev_confirm_fr_8h_pct: 0.10     # t-1 前 8h 同向已实现费率差确认门槛 (%)
  min_entry_spread_pct: 0.05       # 顺风进场基差下限 (%)
  max_entry_spread_pct: 5.00       # 异常脱锚基差上限 (%)
  cost_coverage_mult: 1.25         # 1.8*t0_fr + 0.6*max(0,sp0) >= 1.25 * est_4leg_cost
  max_hours_to_next_funding: 2.5   # 距离下次净收租结算 <= 2.5h 才进场

execution:
  execution_style: "maker_taker"   # "maker_taker" (小资金旗舰) 或 "double_taker" (联调兜底)
  maker_post_only: true
  maker_timeout_sec: 20
  maker_abort_min_spread_pct: 0.00 # 挂单等待期间若顺风基差跌破 0.00% 立即撤单
  min_partial_hedge_usd: 15.0      # Maker 部分成交满 $15 立即触发 Taker 增量对冲
  taker_ioc_slip_cap_pct: 0.50     # Taker IOC 保护限价最大容忍滑点 (%)

risk_and_exit:
  derisk_margin_loss_pct: 55.0     # P0: 任一腿单边保证金浮亏 >= 55% 立即双所市价全平 (保守可设 45%)
  derisk_cooldown_hours: 24        # 触发主动防爆后该币种冷却 24h
  adl_mismatch_tol_pct: 2.0        # P1: 双腿持仓币量偏差 > 2% 自动市价对齐
  sl_single_leg_price_pct: -3.50   # P2: 跨所基差脱锚单腿等效止损线 (%)
  min_hold_hours: 8                # 常规退出最小持仓小时数
  max_hold_hours: 72               # P4: 最大持仓小时数
  exit_fr_8h_pct: 0.00             # P4: 8h 滚动净费率差 < 0% 平仓
  enable_spread_tp: true           # P3: 启用价差闭合提前止盈
  tp_single_leg_price_pct: 0.35    # P3: 单腿等效价差收敛获利 >= 0.35%
  tp_max_rem_spread_pct: 0.02      # P3: 剩余基差 <= +0.02%
  tp_min_net_profit_pct: 0.10      # P3: 扣完四笔真实成本后净赚至少 +0.10%

circuit_breakers:
  max_daily_account_dd_pct: 3.0    # 单日全账户净值回撤达 3.0% 暂停开新仓 24h
  max_ws_stale_sec: 5              # 行情 WebSocket 断流超过 5 秒暂停开新仓并切 REST 守护平仓
  max_consecutive_hedge_errors: 2  # 连续 2 次对冲异常触发全局 Kill-Switch 锁定并电话/机器人告警
```

---

## 9. 数据库账本表结构与实盘分阶段上线路线图

### 9.1 必建核心持久化表（SQLite / PostgreSQL，支持断电重启秒级恢复状态）
1. **`positions_live`（活跃与历史套利组合主表）**：
   - `position_id (PK)`, `canonical_coin`, `short_ex`, `long_ex`, `short_raw_symbol`, `long_raw_symbol`
   - `status` (`OPENING` / `ACTIVE` / `CLOSING` / `CLOSED` / `ERROR_LOCKED`)
   - `matched_coins`, `qty_short`, `qty_long`, `slot_total_margin_usd`
   - `entry_time_utc`, `exit_time_utc`, `exit_reason` (`spread_tp` / `fr_decay` / `max_hold` / `proactive_derisk` / `emergency_sl` / `adl_sync`)
   - `entry_price_coin_short`, `entry_price_coin_long`, `exit_price_coin_short`, `exit_price_coin_long`
   - **三维精确归因字段（实盘每日与回测对账核心！）**：`realized_funding_usd`（双腿实际入账资金费代数和）、`realized_price_pnl_usd`（双腿买卖价差损益代数和）、`realized_fee_usd`（四笔交易所真实手续费总和）、`net_pnl_usd`。
2. **`leg_orders_audit`（双腿子订单执行与滑点审计表）**：
   - 记录每一笔 Maker / Taker 订单的 `order_id`, `role` (`MAKER_LEG` / `TAKER_HEDGE`), `mid_price_at_submit`, `avg_fill_price`, `realized_slippage_pct`, `fill_latency_ms`——**上线两周后即可用此表验证真实一挂一吃滑点是否优于回测的 `0.025%/笔`！**
3. **`funding_cashflows`（资金费率账单流水表）**：
   - 定时拉取各所 `funding_history / income_history` 真实账单流水落库，按 `position_id` 精确归集，不靠理论估算记糊涂账。

### 9.2 推荐四步安全上线路线图（从 `0` 到 `1万 U`）
1. **阶段一（3~5 天）—— 影子实盘（Shadow / Paper Trading）**：
   - 接入四所真实 WebSocket Orderbook Top 20 与实时资金费率，跑通信号漏斗（G1~G7）与乘数/张数凑整日志，人工抽检 20 个触发信号的 `Index Price` 与下单币数是否 100% 精确对齐。
2. **阶段二（1 周，`1,000 U` 迷你资金 + `double_taker` 双市价模式）**：
   - 每所充值 `250 USDT`（单腿每单仅 `$100`），先用最简单的 `double_taker` 跑通开仓、资金费流水对账、`P0` 单腿主动双平触发演练（可临时将测试单的 `derisk_margin_loss_pct` 调到 `2%` 现场验证双边同步市价强平与告警闭环！）。
3. **阶段三（1~2 周，`1,000 U` 切换 `maker_taker` 一挂一吃模式）**：
   - 开启薄腿 `Post-Only` 挂单 + 厚腿毫秒级增量对冲，统计真实挂单成交率（Fill Rate）、平均对冲延迟与真实滑点损耗。
4. **阶段四（正式扩仓至 `5,000 U ~ 10,000 U ~ 50,000 U`）**：
   - 当 `1k U` 实盘连续两周三维归因账单与预期吻合、零跛脚单事故后，平滑扩容至 **`1万 U`**（同步将 `min_24h_qvol_usd` 切至 `100万 U`；若后续扩至 `5万 U` 则切至 `500万 U` 并开启单笔超过 `$2,500` 自动拆单）。
