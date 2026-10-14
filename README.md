### 二、 全局节点拓扑图与代码地图（Node Topology & Code Map）

为了防止大模型在写代码时“顾头不顾尾”或“把参数张冠李戴”，下面为您构建一份工业级的《全系统 16 核心节点拓扑与数据流契约地图》。

您可以把这份地图直接附在 PRD 后面发给负责写代码的大模型（如 Claude），要求它**严格按这 5 大模块、16 个标准节点（`Node_01` 至 `Node_16`）的输入、输出、绑定参数和异常分支来写代码**。将来哪一步出问题，报错日志直接打印节点编号（如 `[ERROR][Node_08]`），一秒钟就能精准定位！

---

# 中国A股ETF量化系统全局节点拓扑与代码架构地图（Code Map V4.1）

## 一、 全局主控拓扑总览图（纯文本单向无环数据流 DAG）

```
====================================================================================================
【模块 0：外部静态底座】
  ├── [config.json] (39个核心参数 + 8个消融布尔开关)
  └── [state.json]  (持久化无量纲状态：holdings_state{code: entry_date}, trailing_stop_peaks{code: peak_date})
====================================================================================================
          │ (每日盘前 09:00 初始化加载)
          ▼
【Node_01: init_system】 ──► 动态读取6大风险簇+1防守池名单，去重汇总为动态监控全集 U_all，注册尾盘定时器
          │
          ▼ (14:45:00 - 14:49:00，每 60 秒触发 1 次，共 5 次)
====================================================================================================
【模块 1：盘口采样与除权量纲对齐引擎 (Data & Alignment Engine)】
  ├── [Node_02: sample_tick_iopv]      ──► 抓5次不复权快照(lastPrice, preClose, 5档盘口, iopv)，算溢价率中位数(含3级容错)
  ├── [Node_03: align_ex_right_prices] ──► 拉取截至昨日(T-1)等比前复权日线(front_ratio)，用(今日preClose/昨日收盘)对齐量纲
  └── [Node_04: calc_all_indicators]   ──► 统一计算：趋势t值、年化斜率、MA20及5日斜率、修正ATR20%(不含今日)、20/60日相关性矩阵
====================================================================================================
          │ (14:49:00 信号冻结，传入全指标字典 Indicator_Map)
          ▼
====================================================================================================
【模块 2：双轨资格体检与两级正交选拔引擎 (Dual-Tier Selection Engine)】
  ├── [Node_05: audit_existing_holdings] ──► 轨道A(存量体检)：重算建仓最高价，查(破0.992*MA20 / 回撤止盈 / 溢价>=3.5%)
  ├── [Node_06: filter_new_candidates]   ──► 轨道B(新标准入)：查5项入场条件(斜率/上轨/溢价<=1.8%/前高解锁)，标定防追高冻结(is_frozen)
  ├── [Node_07: run_intra_cluster_race]  ──► 第一层(簇内赛马)：6大簇独立选1代表(存量在位启用 1.25*t + 0.50 卫冕迟滞带)
  ├── [Node_08: lock_cross_cluster_rank] ──► 第二层A(跨簇卫冕)：汇总今日冠军池(Rank 1~m)，存量排Rank 1~3直接锁席位，Rank>=4换出
  └── [Node_09: fill_empty_slots_corr]   ──► 第二层B(空缺递补)：空席从Rank 1遍历至Rank 4，查(与已占席位相关系数<=0.65)填入
====================================================================================================
          │ (14:49:20 产出今日目标席位 S1, S2 及其冻结标记 is_frozen)
          ▼
====================================================================================================
【模块 3：风险平价计权与双级停泊引擎 (Risk-Parity & Parking Engine)】
  ├── [Node_10: calc_risk_parity_weights] ──► 双席位按修正ATR20%倒数计权截断[35%,65%](ATR>2.5%封顶45%)；单席位按min(65%, 1%/ATR)
  ├── [Node_11: apply_deadband_filter]    ──► 单只未换仓存量独立查(|目标权重 - 实际市值占比| <= 8.0%)，命中则锁死原股数不变
  └── [Node_12: allocate_defensive_pool]  ──► 剩余/轮空/冻结资金汇总，查511260>=0.998*MA20则优先配国债(上限60%)，其余配511880
====================================================================================================
          │ (14:49:45 产出最终目标持仓字典 Target_Portfolio，对比柜台真实持仓拆分为 Sell_Queue 与 Buy_Queue)
          ▼
====================================================================================================
【模块 4：非阻塞定时状态机与容错执行引擎 (Non-Blocking Execution State Machine)】
  ├── [Node_13: step1_submit_sells]     (14:50:00) ──► 检查5档深度(>3倍金额)，优先报出 Sell_Queue 卖单(买一价 bidPrice1)
  ├── [Node_14: step2_chase_sells_lock] (14:50:45) ──► 查未成卖单：遇跌停/停牌标记锁定防透支；未锁残单撤单并分级降价重报
  ├── [Node_15: step3_event_buy_loop]   (14:51:00~14:56:00, 每15秒触发) ──► 读柜台真实可用现金(m_dAvailable)，算整百股报买单；
  │                                                                          未成买单撤单按最新卖一价追单；遇涨停拒单顺延递补或转防守
  └── [Node_16: step4_hard_cutoff_sync] (14:56:30) ──► 硬截止拉闸：撤除一切未结残单，根据今日成交回报更新保存 state.json，收工锁死
====================================================================================================

```

---

## 二、 16 个核心函数节点契约明细表（精准指导大模型编码）

下面是每个节点的**输入（Input）、核心处理逻辑（Process）、输出（Output）、绑定的 `config.json` 参数键名以及异常防呆契约**，无任何遗漏：

### 【模块 1：盘口采样与除权量纲对齐引擎】

* **`Node_01: init_system(ContextInfo)`**
* **绑定参数**：`cluster_1_cn_value` 至 `cluster_6_commodity`, `defensive_parking_pool`。


* **输入**：读取 `config.json` 与 `state.json`（若 `state.json` 不存在则自动初始化空字典）。


* **处理逻辑**：动态遍历 6 个风险簇列表（自动适应人工增减后的任意长度），合并防守池 2 只标的，生成全局唯一标的全集 `U_all`；注册 14:45 至 14:56:30 的定时调度任务。


* **输出**：全局上下文对象 `ContextInfo.U_all`, `ContextInfo.config`, `ContextInfo.state`。


* **`Node_02: sample_tick_iopv(ContextInfo)`**（14:45:00 至 14:49:00 每分钟执行 1 次）
* **绑定参数**：`exec_sample_start_time`, `iopv_free_zone_pct` (1.0%), `iopv_ban_entry_pct` (1.8%), `enable_iopv_gate`。


* **输入**：`U_all` 代码列表，调用 QMT `get_full_tick(U_all)`。


* **处理逻辑**：
1. 每次采集记录每只标的的 `lastPrice`（最新不复权价）、`preClose`（今日盘口除权基准昨收）、买卖五档价格与挂单量、`amount`（当日成交额）、`iopv`（实时净值）；


2. 在 14:49:00 第 5 次采样完成时，对每只非货币 ETF 筛选满足 `0.20 * lastPrice < iopv < 1.80 * lastPrice` 的有效样本，若 >= 3 个则取 `(lastPrice - iopv) / iopv * 100%` 的**中位数**作为 `premium_pct`；


3. **三级容错契约**：若有效样本 < 3 个（`iopv` 断流为 0），回退读取盘前 `NAV_T-1` 计算溢价率；若 `NAV_T-1` 亦缺失，将 `premium_pct` 记为 `0.0%` 并标记 `tighten_anti_chase = True`（后续单日防追高收紧至 1.5 倍 ATR）；*(回测模式下：欧美跨时区 QDII 强制使用 `NAV_T-1` 还原，严禁使用 `NAV_T`)*。


4. 计算新开仓溢价惩罚系数 `iopv_penalty`：`<=1.0%` 为 `1.0`；`1.0%~1.8%` 线性降至 `0.50`；`>1.8%` 为 `0.0`（若 `enable_iopv_gate == False`，恒为 `1.0`）。




* **输出**：实时盘口与溢价字典 `Tick_Map[code] = {last_price, pre_close, bid_5, ask_5, amount, premium_pct, iopv_penalty, tighten_anti_chase, is_limit_up, is_limit_down, is_suspended}`。




* **`Node_03: align_ex_right_prices(ContextInfo, Tick_Map)`**（14:49:00 执行）
* **绑定参数**：`qmt_adjust_alignment`（强制开启）。


* **输入**：`U_all`，调用 `get_market_data_ex` 获取截至昨日（T-1日，不含今日）过去 65 个交易日的 **等比前复权（`front_ratio`）** 日线序列 `Hist_DF`。


* **处理逻辑**：
1. 计算动态除权因子：`align_factor = Tick_Map[code].pre_close / Hist_DF[code]['close'].iloc[-1]`；


2. 将 `Hist_DF[code]['close']` 全序列乘以 `align_factor`，并在末尾追加今日 14:49 的 `Tick_Map[code].last_price`，得到长度为 66 的无缝对齐收盘价序列 `Aligned_Close_Series`。




* **输出**：`Aligned_Close_Map[code]`（对齐后收盘价序列）与原始 `Hist_DF[code]`（用于算 ATR）。




* **`Node_04: calc_all_indicators(ContextInfo, Aligned_Close_Map, Hist_DF, Tick_Map)`**
* **绑定参数**：`lookback_N` (24), `ma_period_M` (20), `ma_slope_lookback_days` (5), `atr_window` (20), `atr_floor_pct` (0.70%)。


* **输入**：`Aligned_Close_Map`, `Hist_DF`, `Tick_Map`。


* **处理逻辑**：按 PRD 3.3 节公式精确计算每只标的的：
1. `raw_t_score`（24日对数线性回归趋势 t 值）与 `adj_t_score = raw_t_score * iopv_penalty`；


2. `ann_slope_pct`（24日对数回归年化趋势斜率百分比）；


3. `ma20_today`（今日20日均价）与 `ma20_slope_5d`（均线5日变化率百分比）；


4. `mod_atr20_pct`（基于 `Hist_DF` 截至昨日 T-1 的 20 日真实波幅均值百分比，与 `0.70%` 取较大值）；


5. `daily_gain_pct`（今日单日涨幅）与 `bias_pct`（今日相对 MA20 偏离度）；


6. `Corr_Matrix[code_x][code_y]`（基于 `Aligned_Close_Map` 收益率计算的 `max(Corr20, Corr60)` 矩阵）。




* **输出**：全量指标字典 `Indicator_Map[code]` 与相关性矩阵 `Corr_Matrix`。





---

### 【模块 2：双轨资格体检与两级正交选拔引擎】

* **`Node_05: audit_existing_holdings(ContextInfo, Indicator_Map, Aligned_Close_Map, Tick_Map)`**
* **绑定参数**：`ma_exit_lower_buffer` (0.992), `trailing_stop_atr_mult` (3.5), `trailing_stop_min_pct` (6.0%), `iopv_force_exit_pct` (3.5%), `enable_dual_track_buffer`, `enable_trailing_stop`, `enable_iopv_gate`。


* **输入**：当前柜台持有的风险标的集合 `Current_Risk_Holdings` 及 `state.json` 中的 `holdings_state`。


* **处理逻辑**：对每只存量持仓标的 `code`：
1. 读取 `entry_date`，在 `Aligned_Close_Map[code]` 中截取从 `entry_date` 至今日的最大值记为 `peak_close`（及对应日期 `current_peak_date`）；


2. 计算 `ma_stop_price = ma20_today * 0.992`（若 `enable_dual_track_buffer == False` 则为 `ma20_today * 1.0`）；


3. 计算 `trail_stop_price = peak_close * (1.0 - max(6.0%, 3.5 * mod_atr20_pct) / 100.0)`（若 `enable_trailing_stop == False` 则为 `0.0`）；


4. 若 `last_price < ma_stop_price` 或 `last_price < trail_stop_price` 或 (`enable_iopv_gate` 开启且 `premium_pct >= 3.5%`)，标记 `hold_qualified = False`（强制平仓）；若仅因跌破 `trail_stop_price` 平仓且价格仍在 `ma_stop_price` 之上，将 `current_peak_date` 写入 `state.trailing_stop_peaks[code]`；否则标记 `hold_qualified = True`。




* **输出**：通过体检的存量持仓集合 `Qualified_Holdings` 与必须平仓集合 `Force_Exit_Holdings`。




* **`Node_06: filter_new_candidates(ContextInfo, Indicator_Map, Aligned_Close_Map, Tick_Map)`**
* **绑定参数**：`min_annualized_slope` (10.0%), `ma_entry_upper_buffer` (1.006), `ma_slope_lookback_days` (5), `iopv_ban_entry_pct` (1.8%), `anti_chase_atr_mult` (2.0), `anti_chase_bias_atr_mult` (3.5), `enable_dual_track_buffer`, `enable_anti_chase`, `enable_iopv_gate`。


* **输入**：所有非存量持仓的风险标的 `code` 及 `state.trailing_stop_peaks`。


* **处理逻辑**：
1. 先检查 `state.trailing_stop_peaks`：若某标的今日 `last_price < ma20_today`，清除其 `peak_date` 记录；


2. 核查 5 项入场硬条件（若 `enable_dual_track_buffer == False`，仅要求 `raw_t_score > 0` 且 `last_price > ma20_today`）：


* `raw_t_score > 0` 且 `ann_slope_pct >= 10.0%`；


* `last_price >= ma20_today * 1.006`；


* `ma20_slope_5d > 0.0%`；


* `premium_pct <= 1.8%`（当 `enable_iopv_gate == True` 时）；


* 若存在未清除的 `peak_date`，要求 `last_price >= Aligned_Close_Map[code][peak_date]`。




3. 对满足上述 5 项条件的标的标记 `entry_qualified = True`；进一步核查防追高（当 `enable_anti_chase == True` 时）：若 `daily_gain_pct > (1.5 if tighten_anti_chase else 2.0) * mod_atr20_pct` 或 `bias_pct > min(8.0%, max(4.0%, 3.5 * mod_atr20_pct))`，标记 `is_frozen = True`，否则 `is_frozen = False`。




* **输出**：合格新候选字典 `New_Candidates[code] = {adj_t_score, is_frozen}`。




* **`Node_07: run_intra_cluster_race(ContextInfo, Qualified_Holdings, New_Candidates, Indicator_Map)`**
* **绑定参数**：`cluster_hysteresis_mult` (1.25), `cluster_hysteresis_add` (0.50), `enable_cluster_hysteresis`。


* **输入**：6 个风险簇的标的列表、`Qualified_Holdings`、`New_Candidates`。


* **处理逻辑**：遍历第 1 簇至第 6 簇：
1. 若该簇内存在属于 `Qualified_Holdings` 的存量标的 `A`：寻找该簇内属于 `New_Candidates` 且 `is_frozen == False` 中 `adj_t_score` 最高者记为挑战者 `B`；


2. 若 `enable_cluster_hysteresis == True`：唯有当 `B.adj_t_score > A.raw_t_score * 1.25 + 0.50` 时，选 `B` 为簇代表（并将 `A` 移入平仓队列），否则 `A` 直接卫冕簇代表；（若开关为 `False`，则直接对比 `B.adj_t_score > A.raw_t_score`）。


3. 若该簇内无合格存量持仓：在该簇所有属于 `New_Candidates` 的标的中选 `adj_t_score` 最高者为簇代表（若簇内无合格标的，该簇代表为空）。




* **输出**：各簇代表列表 `Cluster_Winners`（0 至 6 只）。




* **`Node_08: lock_cross_cluster_rank(ContextInfo, Cluster_Winners, Qualified_Holdings)`**
* **绑定参数**：`max_target_slots_K` (2), `cross_cluster_rank_buffer` (3), `enable_dual_track_buffer`。


* **输入**：`Cluster_Winners`。


* **处理逻辑**：
1. 将 `Cluster_Winners` 按得分（存量用 `raw_t_score`，新标用 `adj_t_score`）降序排列，生成 `Champion_Pool = [C1, C2, ..., Cm]`（对应 `Rank = 1, 2, ..., m`）；


2. 检查 `Champion_Pool` 中属于 `Qualified_Holdings` 的存量代表：若其 `Rank <= 3`（当 `enable_dual_track_buffer == False` 时要求 `Rank <= 2`），直接锁入今日目标席位列表 `Locked_Slots`；若 `Rank >= 4`，不锁入（留待核查是否有合格新标替换，若后续无合格新标能填满 2 席，则仍允许其留存免于无谓空仓）。




* **输出**：已排序的 `Champion_Pool` 与已锁定存量席位 `Locked_Slots`（0 至 2 只）。




* **`Node_09: fill_empty_slots_corr(ContextInfo, Champion_Pool, Locked_Slots, Corr_Matrix, Tick_Map)`**
* **绑定参数**：`max_cross_corr_limit` (0.65), `max_substitute_rank` (4), `enable_corr_veto`。


* **输入**：`Champion_Pool`, `Locked_Slots`, `Corr_Matrix`。


* **处理逻辑**：
1. 若 `len(Locked_Slots) == 2`，席位已满，直接返回 `Final_Slots = Locked_Slots`；


2. 若 `len(Locked_Slots) < 2`，从 `Champion_Pool` 头部（`Rank 1`）依次向下遍历至最多 `Rank <= 4` 的候选代表 `Ck`（跳过已在 `Locked_Slots` 中的标的，且跳过今日已涨停无法买入的新标的 `is_limit_up == True`）：


* 若当前 `Locked_Slots` 为空（0 只）：第一个遇到的合格 `Ck` 直接填入 `Locked_Slots` 作为第一席位 `S1`；


* 若当前 `Locked_Slots` 已有 1 只标的 `S1`：检查 `Corr_Matrix[Ck][S1] <= 0.65`（若 `enable_corr_veto == False` 则不检查相关性）；若通过，将 `Ck` 填入作为第二席位 `S2` 并停止遍历；若 `> 0.65` 则一票否决 `Ck`，继续看下一名（直至 `Rank 4`）。






* **输出**：最终入选的风险席位列表 `Final_Slots`（包含 0、1 或 2 只标的，每只带有 `is_frozen` 标记）。





---

### 【模块 3：风险平价计权与双级停泊引擎】

* **`Node_10: calc_risk_parity_weights(ContextInfo, Final_Slots, Indicator_Map)`**
* **绑定参数**：`dual_slot_min_weight` (35.0%), `dual_slot_max_weight` (65.0%), `high_vol_atr_threshold` (2.50%), `high_vol_max_weight` (45.0%), `single_slot_risk_budget` (1.00%), `enable_inv_atr_weight`。


* **输入**：`Final_Slots`, `Indicator_Map`。


* **处理逻辑**：
1. 若 `enable_inv_atr_weight == False`：每只入选且 `is_frozen == False` 的标的固定分配 `50.0%` 权重；


2. 若 `enable_inv_atr_weight == True`：
* **当 `len(Final_Slots) == 2`（含虚拟占座）**：按 PRD 6.1 节计算 `1 / mod_atr20_pct` 倒数比例，截断于 `[35.0%, 65.0%]`；若某标的 `mod_atr20_pct > 2.50%`，将其权重上限压至 `45.0%`；


* **当 `len(Final_Slots) == 1**`：按 PRD 6.2 节计算 `w = min(65.0%, 1.00% / mod_atr20_pct * 100%)`（若 `mod_atr20_pct > 2.50%` 同样封顶 `45.0%`）；


* **冻结虚拟占座处理**：若某席位 `is_frozen == True`，将其实际执行权重设为 `0.0%`（其算出的名义配额自动留入防守池）。






* **输出**：初步风险目标权重字典 `Raw_Risk_Weights[code] = weight_pct`。




* **`Node_11: apply_deadband_filter(ContextInfo, Raw_Risk_Weights, Current_Portfolio_Weights)`**
* **绑定参数**：`rebalance_deadband_pct` (8.0%), `enable_inv_atr_weight`。


* **输入**：`Raw_Risk_Weights` 与当前柜台每只存量持仓的实际市值占比 `Current_Portfolio_Weights`。


* **处理逻辑**：对 `Raw_Risk_Weights` 中属于昨日已持有的存量标的 `code` 独立判断：若 `enable_inv_atr_weight == True` 且 `abs(Raw_Risk_Weights[code] - Current_Portfolio_Weights[code]) <= 8.0%`，将该标的标记为 `lock_shares = True`（今日保持原有持仓股数一股不动，其占用权重记为 `Current_Portfolio_Weights[code]`）。


* **输出**：经死区过滤后的风险权重字典 `Final_Risk_Weights`。




* **`Node_12: allocate_defensive_pool(ContextInfo, Final_Risk_Weights, Indicator_Map, Tick_Map)`**
* **绑定参数**：`defensive_parking_pool` (`511260.XSHG`, `511880.XSHG`), `bond_parking_ma_buffer` (0.998), `enable_bond_parking`。


* **输入**：`Final_Risk_Weights`。


* **处理逻辑**：
1. 计算剩余防守总配额：`def_quota = max(0.0%, 100.0% - sum(Final_Risk_Weights.values()))`；


2. 若 `enable_bond_parking == True` 且 `Tick_Map['511260.XSHG'].last_price >= Indicator_Map['511260.XSHG'].ma20_today * 0.998`：
* `w_bond = min(def_quota, 60.0%)`；


* `w_cash = def_quota - w_bond`；




3. 否则：`w_bond = 0.0%`, `w_cash = def_quota`（全配 `511880.XSHG`）。




* **输出**：全账户 100% 完整目标组合字典 `Target_Portfolio`（并对比柜台真实持仓拆出 `Sell_Queue` 与 `Buy_Queue`）。





---

### 【模块 4：非阻塞定时状态机与容错执行引擎】

* **`Node_13: step1_submit_sells(ContextInfo, Sell_Queue, Tick_Map)`**（14:50:00 触发）
* **绑定参数**：`exec_sell_start_time` (14:50:00)。


* **输入**：`Sell_Queue`（包含清仓老票、减仓老票、或为腾挪现金需卖出的防守池份额）。


* **处理逻辑**：检查每只待卖标的：若处于停牌或跌停（`bidPrice1 == 0`），跳过报单直接标为 `locked_illiquid = True`；否则核验买一至买五累计挂单额是否 >= 拟卖金额的 3 倍（不足则拆单），以买一价（`bidPrice1`）调用 `passorder` 下发限价卖单。


* **输出**：已报卖单跟踪表 `Active_Sell_Orders`。




* **`Node_14: step2_chase_sells_lock(ContextInfo, Active_Sell_Orders, Tick_Map)`**（14:50:45 触发）
* **绑定参数**：卖单 45 秒超时窗口。


* **输入**：查询柜台当前未成交卖单列表。


* **处理逻辑**：若仍有未成交卖单，调用 `cancel_order` 撤单：


1. 若该标的此时已封死跌停或临停，标记 `locked_illiquid = True` 放弃追卖（次日 09:25 集合竞价补卖）；


2. 若属于风控必清仓类（`Force_Exit_Holdings`），以 `max(跌停价, bidPrice1 * 0.99)` 保底价重报确保出清；


3. 若属于普通换仓或减仓类，以 `bidPrice1 - 0.002` 重报。




* **输出**：卖单出清状态确认。




* **`Node_15: step3_event_buy_loop(ContextInfo, Buy_Queue, Tick_Map)`**（14:51:00 至 14:56:00 每 15 秒触发 1 次）
* **绑定参数**：15 秒买单重报周期。


* **输入**：`Buy_Queue`，实时调用柜台接口读取真实可用现金 `avail_cash = m_dAvailable`。


* **处理逻辑**：
1. **首轮触发条件**：一旦检测到所有非锁定卖单已全部成交（或时间已达 14:51:15），读取当前柜台真实 `avail_cash`（若存在卖不掉的锁定持仓，僅按实际到账的 `avail_cash` 等比例缩减各买单目标金额，**100% 杜绝资金透支**）；


2. 对每只待买标的，若盘口封死涨停（`askPrice1 == 0`），立即回调 `Node_09` 顺延抓取 `Rank <= 4` 的合格递补标的（无合格递补则转买防守池）；否则按 `int(alloc_cash / (askPrice1 * 100)) * 100` 向下取整百股，以卖一价（`askPrice1`）报出买单；


3. **后续每 15 秒追单**：若上一轮买单未完全成交，撤单并按最新 `askPrice1` 重报未成股数；


4. **14:56:00 余款归集**：风险与国债买单完成后，若 `avail_cash > 1000` 元，自动以 `askPrice1` 买入 `511880.XSHG`。




* **输出**：买单执行流水。




* **`Node_16: step4_hard_cutoff_sync(ContextInfo)`**（14:56:30 准时触发）
* **绑定参数**：`exec_hard_cutoff_time` (14:56:30)。


* **输入**：柜台今日最终成交明细与真实持仓列表。


* **处理逻辑**：
1. **硬截止拉闸**：无条件撤销所有仍在挂单的未成交残单，将全局交易锁 `trading_locked = True`，严禁在 14:57 集合竞价禁撤期发生任何报撤单；


2. **持久化状态同步**：核对柜台今日最终真实持仓，对今日新建仓的标的写入 `state.holdings_state[code] = today_str`，对今日已全额清仓的标的从 `holdings_state` 中移除，将更新后的 `state.json` 原子写入磁盘保存。




* **输出**：打印今日调仓审计日报，全天流程安全闭环结束。





---

### 三、 下一步开发实战建议

有了这份《16 核心节点拓扑与代码架构地图》，整个项目的复杂度已经被彻底拆解成了 **16 个职责单一、输入输出极其明确的积木块**。

接下来您把 **《PRD V4.1 文档》** 和这份 **《16 节点代码地图》** 一起发给负责写代码的大模型（如 Claude），只需要对它说一句话：

> **“请严格按照《16 节点代码地图》中的模块划分与函数命名（`Node_01` 至 `Node_16`），结合《PRD V4.1》的公式与 `config.json` 参数字典，编写标准 QMT 策略脚本。你之前写过的多因子趋势老代码里的柜台下单接口与持仓查询接口，也可以直接贴给它复用进 `Node_13` 至 `Node_16` 中。”**

这样写出来的代码，结构会像教科书一样干净工整，后续不管是跑回测还是查 Bug 都一目了然！
