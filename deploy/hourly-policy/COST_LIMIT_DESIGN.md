# Sub2API OpenAI 模型限制：按金额（USD）限制 — 设计 v2

> 状态：设计草案 v2（未提交）。基于 Codex 对 v1 的评审结论（见 `COST_LIMIT_CODEX_REVIEW.md`，verdict：有严重缺陷）修订；v1 的 3 个 Blocker、8 个 Major、3 个 Minor 与 10 项遗漏已在本版逐条落实（对照见附录 B）。
> 参考实现：`deploy/hourly-policy/controller.py`、`run_remote.py`、`run_cron.py`、`test_*.py`。

## 0. 已确认的策略决策（用户，2026-12-22）

- **金额口径（billing scope）**：只统计 token 计费记录，即 `platform='openai' AND (billing_mode='token' OR billing_mode IS NULL)`。图像/视频/按次（`billing_mode='image'/'video'/'per_request'` 或未来新模式）**暂不计入**，后续单独定策略。现状所有 openai 记录均为 `billing_mode='token'`，故本版无记录被排除。
- **上线方式**：**直接实现金额版**（含安全迁移），不走长期影子双跑。补偿措施：保守初始阈值 + 部署后持续审计 + 防弹迁移 + 显式回滚路径（见 §7、§8）。
- **权威金额**：`usage_logs.total_cost`（对 openai 恒等于 `input_cost+output_cost+cache_creation_cost+cache_read_cost`）。`account_stats_cost` 是渠道统计口径，**排除**在策略之外。

## 1. 背景与现有机制

`aiproxy-hourly-policy` 控制器按 **token 用量** 对每用户做 OpenAI 模型档限制：

- 聚合每用户全部 OpenAI key 的 token（input+output+cache_creation+cache_read）。
- 档位与触发：15 分钟 > 5M → `sol`；30 分钟 > 10M（或整小时 > 20M）→ `terra`；整小时 > 60M（`LUNA_HOURLY_TOKEN_THRESHOLD`）→ `luna`。
- `full`/`original` = 不受限；超档降级到对应模型档（经渠道 `model_mapping` 路由）。
- 恢复：sol/terra 连续 8 个完整零用量小时回 `full`；luna 连续 12 小时（`luna_recovery_hours` 可配 8/12）。
- 确定性 / fail-closed 架构：`state.json` 持久化、pending intent 调和、drift 检测、read-back 校验、`flock`、dry-run/apply、远端错误上报、UTC 时区纪律、绝不补造缺失窗口。

问题：token 数不反映真实成本。模型价差约 7.7 倍，贵模型用户能消耗数倍真金白银才被限；本设计把触发度量换成美元金额。

## 2. 证据（生产只读查询，近 24h）

- `usage_logs` 已逐请求记账成本：`input_cost`/`output_cost`/`cache_creation_cost`/`cache_read_cost`/`total_cost`/`actual_cost`（numeric），另有 `model`、`rate_multiplier`、`billing_type`、`billing_mode`、`account_stats_cost`。
- 数据质量（openai，24h，15408 行）：`total_cost` NULL=0、负值=0；`total_cost == actual_cost`（恒等）；`total_cost == 四项成本之和`（全部行相等）；图像成本=0 行；`rate_multiplier` 全 1.0；全部 `billing_type=0`、`billing_mode='token'`。`account_stats_cost` 与 `total_cost` 不同（约 64% 行），故排除。
- 模型价差（有效混合价 $/1M tokens，附录 A）：最便宜 gpt-6.1-sol $0.209，最贵 gpt-6-astra $1.606，≈7.7 倍。
- 每用户小时花费（最近完整小时，23 活跃用户）：p50 $1.99、p95 $28.86、max $31.84、合计 $143.78；24h 总额 ≈ $1,139。
- 平台另有原生 `user_platform_quotas`（daily/weekly/monthly `*_limit_usd`）与分组级 `*_limit_usd`，当前全 NULL（未启用），语义为"超限即拦"（见 §9）。

## 3. 设计目标与原则

- 用美元金额替换 token 数作为触发度量；**复用全部既有确定性 / fail-closed 架构**（状态机、档位、恢复、drift/pending/锁/读回校验、时区纪律、绝不补造缺失窗口）。
- 金额用**整数微美元（micro-USD）**精确比较，杜绝浮点漂移；零值判定用**原始 numeric 严格比较**，不依赖舍入结果。
- **cost 与 token 双证据并存**：cost 用于降档触发，恢复需 cost 与 token 同时严格为零。
- 迁移与回滚必须显式、防弹、可审计；不允许旧控制器直读新状态。

## 4. 核心设计

### 4.1 聚合 SQL 与 billing scope
- 沿用 `usage_sql(hour, window_seconds)` 的 UTC 半开区间与 `LEFT JOIN groups ... platform='openai'`；**新增显式** scope 过滤 `(billing_mode='token' OR billing_mode IS NULL)`（决策化，不默认吞入未来模式）。
- 每用户返回三列：`total_tokens`（现有口径）、`cost_micros`、`exact_cost_zero`；并新增行级 `invalid_cost` 计数。
- `cost_micros` 生成（防溢出 + 防伪零）：
  - 先在 numeric 域上限检查：`sum(total_cost) <= 9223372036854.775807`（= bigint 微美元上限 / 1e6）；超限 → 整窗拒绝（fail-closed），**不得**静默截断或当 0。
  - 通过后才 `round(sum(total_cost) * 1000000)::bigint`（窗口级求和再放大，无逐行舍入）。
  - `exact_cost_zero = (sum(total_cost) = 0)` 用**原始 numeric 严格比较**判定；小于 0.5 微美元的正金额 `cost_micros` 可能舍入为 0，但 `exact_cost_zero=False`，绝不被当零。
- 行级校验：scope 内任一 openai 行 `total_cost IS NULL OR total_cost < 0` 或非有限（NaN/Infinity）→ `invalid_cost > 0` → 整快照判废、不写。
- token 聚合同样防溢出：用足够宽 numeric/中间量，最终转 bigint 前校验范围。

### 4.2 快照 schema 与校验（`validate_usage`）
- 返回从 `{uid: total_tokens}` 改为 `{uid: {'cost_micros':int, 'total_tokens':int, 'exact_cost_zero':bool}}`。
- 显式类型校验：`user_id` 合法整数；`rows`/`keys` 非负整数；`cost_micros`/`total_tokens` 非负整数且**非 bool/float**；`exact_cost_zero` 为 bool。
- malformed JSON、NaN/Infinity、超范围、user_id 异常 → 抛 `PolicyError`，整窗拒绝、不写（杜绝最终在 `plan()` 的 `int(uid)` 处以通用异常失败）。
- 保留现有不变量：`unknown_groups==0`、行数勾稽、`0 < keys <= rows` 等。

### 4.3 双证据链（`window_evidence` / `canonical_zero_window` / `decide` / `plan` / `commit_plan`）
- `window_evidence(hour, ...)` 固定保存：`hour`、`hourly_cost_micros`、`hourly_tokens`、`exact_cost_zero`、`metric_version='cost'`、时间边界。
- `canonical_zero_window(evidence, hour)` 严格校验：字段集合完整、类型正确、小时边界正确，**且** `hourly_cost_micros==0 AND hourly_tokens==0 AND exact_cost_zero is True`；任一不满足即非有效恢复窗口。
- `decide()`/`plan()`：降档由 `cost_micros` 超阈触发；恢复需连续 N 个"严格零"窗口（双证据）。state 同时保留 cost 与 token 字段，**永不互相替换**。
- `commit_plan()`：恢复证据校验用同一 schema（双字段 + `metric_version`），杜绝"cost 非零但 token 为零"或反向的伪零窗口被接受。

### 4.4 阈值与窗口（`load_policy_config`）
- 四个独立配置项（替换现有 token 常量）：`sol_quarter_cost_usd`（15m）、`terra_half_cost_usd`（30m）、`terra_hour_cost_usd`（1h）、`luna_hour_cost_usd`（1h）。
- 配置值为 **Decimal/文本**，最多 6 位小数；加载时按显式舍入规则转整数微美元（建议 round-half-up，或为 fail-closed 向上取整）；**转换后禁止再走 float 计算**；拒绝 NaN/Infinity。
- 校验：阈值为正、有限、在合理上限内；并校验跨窗口预算关系不矛盾（如 `sol_quarter ≤ terra_half`、`terra_half ≤ terra_hour ≤ luna_hour` 的方向性，至少不得倒挂）。
- 复用现有 `luna_enabled`/`terra_enabled`/`terra_half_hour`/`sol_quarter_hour` 开关与 half/quarter slot 管线；比较沿用严格 `>`（等于阈值不触发，保持现有契约）。
- transition `reason` 用**稳定枚举**（`sol_quarter_cost_threshold` / `terra_half_cost_threshold` / `terra_hour_cost_threshold` / `luna_hour_cost_threshold` / `eight_consecutive_zero_cost_hours` 等），**不嵌格式化美元值**；阈值单独存 `threshold_micros` 字段（避免配置变化改变日志协议、加重监控聚合与 wrapper 解析成本）。

### 4.5 恢复语义与迟到数据（封账 / watermark）
- 恢复证据 = 连续 N 个完整小时 `cost_micros==0 AND total_tokens==0 AND exact_cost_zero is True`（N：sol/terra=8，luna=`luna_recovery_hours` 8/12）。
- **封账前提**：`usage_logs` 无行 ≠ 该小时最终无请求。恢复证据只对**已封账**窗口认定——引入账务写入 watermark 或固定结算延迟 D（小时结束后 D 分钟才允许认定恢复）；未封账/迟到窗口不计零。现有 `processed_hour = now-1h` 已提供约 1 小时缓冲，watermark/D 在其上再加显式封账判据。
- **迟到补偿**：已恢复用户若在后续完整窗口出现迟到 cost 超过补偿阈值，下一完整窗口立即重新降档，不等连续零重数。
- 明确"缺失窗口"（无数据且未封账 → 不计）vs"完整零窗口"（已封账且 sum 严格为 0 → 计）的数据库判据；**绝不补造**缺失窗口（沿用现有原则）。

### 4.6 状态 schema 与安全迁移（version 1→2）
- v2 state：顶层 `version:2`、`metric:'cost'`；每用户保留 `level/last/recovery_from_hour/last_half_slot/last_quarter_slot`，`low_windows` 改为双字段证据（§4.3）。
- **迁移是独立步骤**（不在一次正常 policy run 内隐式完成）：
  - 在 `flock` 内、已校验 `expected_hour` 下执行。
  - 任何 v1 `pending` 立即标记为旧 metric 并**阻断自动写入**——只能丢弃后重新规划，或进入人工 reconciliation；绝不让 `commit_plan` 执行旧 token intent（其恢复校验只认 `hourly_tokens`，证明不了金额）。
  - 清空全部旧 `low_windows`（token 证据不得复用为 cost 证据）。
  - 保留旧 `level`（被限用户保持被限，无需远端写入）。
  - 记录 `migration_hour`、`source_version:1`、`source_metric:'token'`。
  - 所有 slot 置为"下一完整窗口可开始"（不用模糊的"当前小时"），避免小时边界重复计算或跳过窗口。
  - 迁移前对旧 state 做**原子备份**（0600）；迁移成功才写 `version=2`。
- **回滚**：通过显式迁移工具从 v2 备份/state 转回 token 语义并重新 reconcile 远端 level；**禁止**旧控制器直读 v2，**禁止**仅翻 `cost_based` 配置开关回滚。

### 4.7 `total_cost` 账务不变量与持续审计
- 明确 `total_cost` 语义为"用户账单成本"（策略口径）而非"上游成本"；文档化它与 `actual_cost`、四分量、`billing_mode` 的关系。
- 部署后持续审计（只读）：按小时比较 `total_cost` vs 四分量 vs `actual_cost` vs `billing_mode` 的差异率；发现不一致 → 整窗 fail-closed + 告警，不静默吞入。
- 历史 `usage_logs` 不可变性：明确价格/倍率变更后历史金额不追溯改变（若平台会回填，策略须感知并重新封账）。

### 4.8 `run_remote` 错误 allowlist 同步
- 本设计新增的 `PolicyError` 消息（迁移阻断、metric mismatch、cost 溢出、快照判废、迟到补偿、封账未达等）必须**同步**加入 `run_remote.py` 的 `REMOTE_ERROR_ALLOWLIST` 与对应测试。
- 分类：数据损坏 / 旧 pending / 配置错误 / cost 溢出 = **non-retryable**（立即 `non_retryable_failure`）；锁竞争保持 `BlockingIOError` 有界重试（0/300/630s）；传输类保持现有 exit-255 重试。
- public 仓库零泄漏不变量不变：新错误串仍走三层静态校验（allowlist / 严格正则 / ASCII 标识符）。

## 5. 改动范围

**`controller.py`**：`usage_sql`（billing scope + `cost_micros` + `exact_cost_zero` + `invalid_cost` + 上限检查）、`validate_usage`（返回对象 + 类型校验）、`window_evidence`/`canonical_zero_window`（双字段证据 + 严格校验）、`decide`/`plan`（cost 阈值 + 四独立配置 + 稳定 reason 枚举 + 短窗常量全替换）、`commit_plan`（双证据校验）、`load_policy_config`（新键 + Decimal 转换 + 校验）、`Store.load`（version=2 + metric）、迁移逻辑（独立步骤）、恢复 watermark/迟到补偿。

**`run_remote.py`**：新错误码 allowlist + 测试。

**`config.json`**：四个 USD 阈值 +（可选）结算延迟 D、迟到补偿阈值参数。

**测试**：新增 cost 版契约测试（§6）。

**不动**（最大卖点）：`Store.lock`、pending journal/readback/防漂移框架、`inventory`、UTC 时区纪律、"绝不补造缺失窗口"、`run_remote` 锁重试骨架。

## 6. 测试策略（TDD，先 RED）

cost 版契约测试必须覆盖（**不是**批量替换 token 版常量）：
- 阈值等于 / 略高于（严格 `>` 契约）。
- Decimal→微美元转换（舍入方向、6 位小数、NaN/Infinity 拒绝）。
- 负 / null / 超范围 cost → 整窗判废。
- 亚微美元正金额 → `exact_cost_zero=False`（不被当零）。
- `cost==0 & token>0`（免费模型）→ 不满足恢复。
- `cost>0 & token==0` → 不构成零窗口。
- v1 pending 在迁移时被阻断、不自动写。
- 混合 billing_mode → 只计 token 口径。
- 短窗（15m/30m）与整小时同时命中 → 档位优先级（luna>terra>sol）与 `recovery_from_hour` 重置。
- 迟到 cost → 重新降档补偿。
- 类型校验：user_id/rows/keys/cost 非 bool/float、malformed JSON、NaN/Infinity。
- AST 漂移守卫（沿用 `test_remote_error_reporting.py` 模式）：新增 PolicyError 字面量必须进 allowlist，否则测试失败送审。

## 7. 阈值标定

- Codex 指出：仅凭整小时 p95=$28.86 不足以定短窗阈值。需分别计算 15m/30m/1h 的 p50/p95/p99、命中人数、连续触发率、误降档率。
- 因**不走影子双跑**，初始阈值取**保守**（先松后紧）：例如 luna 初值不低于观测 P99，terra/sol 相应放宽；部署后按审计数据逐步收紧。
- 提供标定查询（窗口级分布 + 各美元阈值命中人数）作为 `config.json` 调参依据，无需改代码。

## 8. 上线与回滚（直接实现）

- 上线顺序：实现 + 测试（RED→GREEN）→ 独立复审 → 新 pinned release → 只读 `--dry-run`/`--collect-only` 冒烟（对生产数据验证 cost 聚合与双证据，**不写 state、不写远端**）→ 迁移（flock 内、独立步骤）→ 启用强制。
- 因无影子对照期：启用后建立连续审计若干天（§4.7），监控降档/恢复/迟到补偿行为；异常即回滚。
- 回滚：显式迁移工具从迁移前备份恢复 token state 并重新 reconcile 远端 level；不只翻开关。

## 9. 与现有 `user_platform_quotas` 的关系

- 原生 `user_platform_quotas`（daily/weekly/monthly USD 限额）与分组级 `*_limit_usd` 当前全 NULL（未启用），语义是"超限即拦"而非"降级 + 恢复 + 多窗口"。
- 本设计（控制器按 cost 降档）与原生配额是两层。若未来启用原生配额，需明确优先级/冲突处理（建议：控制器管模型档降级，原生配额管硬阻断，或二选一启用）。**本版不触碰原生配额。**

## 10. 待确认的开放项

- 四个 USD 阈值具体数值（按 §7 标定，或先跑标定查询再定）。
- 结算延迟 D（小时结束后多少分钟封账）与迟到补偿阈值。
- 配置阈值变更治理：是否即时生效、是否需版本化/审批。
- 媒体/按次计费策略（暂不计入，后续定义）。

## 附录 A：模型价差（openai，24h，$ / 1M tokens）

- gpt-6.1-sol 0.209（最便宜）
- gpt-6-luna 0.408
- gpt-6-sol 0.452
- gpt-6.1-terra 0.457（用量最大，10.6 亿 token）
- gpt-6.2-sol 0.522
- gpt-6.3-astra 1.015
- gpt-6.2-astra 1.564
- gpt-6-astra 1.606（最贵）

## 附录 B：Codex 评审对照

- v1 Blocker 1（旧 pending 被执行）→ 本版 §4.6（迁移独立步骤 + 阻断旧 pending + metric_version）。
- v1 Blocker 2（双证据缺结构）→ §4.2 + §4.3（validate_usage 返回对象、双字段证据、严格 canonical_zero_window、commit_plan 同 schema 校验）。
- v1 Blocker 3（作废 low_windows ≠ 安全迁移）→ §4.6（migration_hour/source_version、slot 置下一完整窗口、原子备份）。
- v1 Major 4（微美元溢出/舍入/非有限）→ §4.1（numeric 上限检查、exact_cost_zero、行级校验）。
- v1 Major 5（配置转换非确定性）→ §4.4（Decimal、6 位小数、显式舍入、拒 NaN/Infinity）。
- v1 Major 6（短窗常量须全替换）→ §4.4（四个独立阈值）+ §5（plan/decide 全改）。
- v1 Major 7（billing scope 未定义）→ §0 + §4.1（只计 token 口径，显式过滤）。
- v1 Major 8（total_cost 权威性缺不变量）→ §4.7（持续审计 + 语义明确 + fail-closed 告警）。
- v1 Major 9（迟到数据当零恢复）→ §4.5（封账 watermark/结算延迟 + 迟到补偿）。
- v1 Major 10（影子/回滚不完整）→ §4.6 + §8（独立状态、显式迁移工具回滚、不只翻开关）。
- v1 Major 11（run_remote allowlist）→ §4.8。
- v1 Minor 12（测试全 token 版）→ §6。
- v1 Minor 13（reason 嵌美元值）→ §4.4（稳定枚举 + threshold_micros）。
- v1 Minor 14（类型校验）→ §4.2。
- v1 遗漏项（watermark/billing_mode/亚微美元/迁移审计/阈值治理/历史不可变/快照校验/验收查询/shadow 指标/与原生配额优先级）→ 分别见 §4.5、§4.1、§4.1、§4.6/§8、§10、§4.7、§4.2、§6、§8、§9。
