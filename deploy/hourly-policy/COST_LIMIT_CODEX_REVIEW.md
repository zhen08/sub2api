## (1) 总体结论

**有严重缺陷**：金额作为限制口径本身可行，但草案没有完整定义“金额 + token”双证据链，也没有安全处理 v1 的旧 pending intent；直接上线可能错误恢复或执行旧 token 语义的远端写入。

## (2) 正确性与安全问题

### Blocker

1. **v1→v2 迁移可能继续执行旧 token pending intent**

   - 位置：设计文档 §8；`Store.load()` 当前仅接受 version=1（`controller.py:214-218`）；`run()` 会在重新规划前恢复 `pending`（`controller.py:487-505`）。
   - 问题：旧 `pending` 内的 `low_windows` 是 token 证据。若迁移只清理 `users[*].low_windows`，但保留 `pending`，下一次 `apply` 仍可能调用 `commit_plan()` 执行旧 intent。`commit_plan()` 的恢复校验目前只认识 `hourly_tokens`（`controller.py:224-237`），并不能证明它是金额证据。
   - 另外，`Store.load()` 不知道目标 `hour`，无法按 §8 所说把 `recovery_from_hour` 可靠地设为“当前小时”。dry-run 也不会持久化迁移结果。
   - 修复：
     - 迁移必须在 `flock` 内、已校验的 `expected_hour` 下执行。
     - 任何 v1 `pending` 都必须标记为旧 metric 并阻止自动写入；只能丢弃后重新规划，或进入人工 reconciliation。
     - v2 state 和 pending 都写入 `metric_version=cost`，`commit_plan()` 先校验 metric 一致性。
     - 原子保存前保留只读备份，回滚时通过显式迁移工具转换，不能让旧控制器直接读取 v2。
     - 迁移操作应在 apply 前单独完成，不能依赖一次正常 policy run 隐式完成。

2. **金额和 token 的双证据没有定义完整数据结构**

   - 位置：`window_evidence()` 只保存 `hourly_tokens`（`controller.py:30-34`），`canonical_zero_window()` 也只验证 token（`controller.py:36-40`）；`validate_usage()` 只返回 `{user_id: total_tokens}`（`controller.py:288-304`）；设计文档 §6、§7 只说“保留两列”。
   - 问题：恢复要求 `cost==0 且 tokens==0`，但现有 `decide()`、`plan()`、`commit_plan()` 都以单个整数作为用量。实现者若直接把 token 替换成 cost，就会失去 token 恢复保护；若保留旧 evidence schema，则 `commit_plan()` 可能接受“cost 非零但 token 为零”的伪零窗口。
   - 修复：
     - `validate_usage()` 返回明确对象，例如：
       `uid -> {cost_micros, total_tokens, exact_cost_zero}`。
     - `window_evidence()` 固定保存 `hourly_cost_micros`、`hourly_tokens`、`exact_cost_zero`、`metric_version`。
     - `canonical_zero_window()` 必须严格验证字段集合、整数类型、小时边界，并要求 `hourly_cost_micros == 0`、`hourly_tokens == 0`、`exact_cost_zero == true`。
     - `commit_plan()` 按同一 schema 验证完整恢复证据。

3. **“作废旧 low_windows”并不等于安全迁移**

   - 位置：设计文档 §8。
   - 问题：旧 `level` 可以保留，但旧 `last`、`recovery_from_hour`、`last_half_slot`、`last_quarter_slot` 与新 metric 的时间线是否仍然有效没有定义。特别是迁移发生在小时边界附近时，容易把正在处理的窗口重复计算或跳过。
   - 修复：迁移记录 `migration_hour`、`source_version`、`source_metric`；所有 slot 证据清空并设置为“下一完整窗口可开始”，不要用模糊的“当前小时”。

### Major

4. **`round(sum(total_cost) * 1000000)::bigint` 有溢出、舍入和非有限值风险**

   - 位置：设计文档 §4.2、§6；拟修改的 `usage_sql()`（`controller.py:263-285`）。
   - 问题：
     - `SUM(numeric)` 本身可以很大，但 cast 到 `bigint` 可能溢出。
     - 正数小于 0.5 微美元会被 round 成 0。
     - PostgreSQL `numeric` 允许特殊值或异常数据时，聚合/cast 可能直接失败；仅检查 `NULL/负值` 不够。
     - 现有 token 聚合表达式也可能在行内相加或总和时溢出，金额版不能只验证 cost。
   - 修复：
     - 先在 numeric 域检查 `sum_cost <= 9223372036854.775807` 美元，再 cast。
     - 明确舍入方向。若要求 fail-closed，正数金额建议使用向上取整，或者保存 `exact_cost_zero`，避免小额正数被视为零。
     - 对 cost 做严格的非负、有限、范围校验；SQL 错误必须保持 fail-closed。
     - token 聚合使用足够宽的 numeric/intermediate，并在最终返回前验证 bigint 范围。

5. **配置转换不满足“确定性”**

   - 位置：设计文档 §4.2、§6；`load_policy_config()`（`controller.py:523-536`）。
   - 问题：JSON 中的 `20.0` 若按 Python `float * 1_000_000` 转换，可能出现二进制浮点误差；Python `round()` 与 PostgreSQL `round()` 的半数规则也不应隐式混用。JSON 解析还应拒绝 NaN/Infinity。
   - 修复：
     - 使用 `Decimal` 解析，最多允许 6 位小数，显式采用一种舍入规则。
     - 校验阈值为正数、有限、在合理上限内，并验证 15m/30m/1h 的预算关系。
     - 只在加载配置时转换为整数微美元，之后禁止再从 float 计算。

6. **所有短窗口的 token 常量必须一起替换**

   - 位置：`plan()` 中半小时和季度窗口仍有硬编码 `10_000_000`、`5_000_000`（`controller.py:123-151`），小时判断还有 `20_000_000` 与 `LUNA_HOURLY_TOKEN_THRESHOLD`（`controller.py:43-80`）；设计文档 §4.3、§6 未逐项定义。
   - 问题：只改 `decide()` 会留下 token 版短窗口，产生混合口径。
   - 修复：配置必须分别包含 `sol_quarter_cost_micros`、`terra_half_cost_micros`、`terra_hour_cost_micros`、`luna_hour_cost_micros`，或定义统一的窗口规则对象；每个 transition reason 和 evidence 也改为 cost 字段。

7. **billing scope 未定义，未来 image/per-request/video 记录会改变语义**

   - 位置：设计文档 §4.1、§7；`usage_sql()` 当前只按 `platform='openai'` 过滤（`controller.py:268-282`）；schema 已存在可选 `billing_mode`（`backend/ent/schema/usage_log.go:67-70`）和 `video_count`（同文件 `171-174`）。
   - 问题：未来 OpenAI 图像、视频、按次计费记录可能有 `tokens=0` 但 `total_cost>0`。如果限制目标是“所有 OpenAI 花费”，应计入；如果目标是“模型 token 预算”，则不应与 token 请求混合。草案没有选择。
   - 修复：
     - 明确 policy scope：建议当前版本只统计 `platform='openai'` 且 `billing_mode IN ('token', NULL)`，媒体费用单独定义策略；或明确所有 billing mode 都计入并把 recovery 证据扩展为所有请求活动。
     - 对未知/NULL `billing_mode` 做显式策略，而不是默认吞入。
     - 影子运行同时报告按 billing mode 的金额，避免切换后无法解释。

8. **`total_cost` 的权威性还缺少账务不变量**

   - 位置：设计文档 §4.1、§2。
   - 问题：文档只给出 24h 样本中 `total_cost == actual_cost` 和四项成本相等，未说明这是数据库约束、写入事务保证，还是观测结果。后续折扣、退款、倍率、渠道映射可能改变关系。
   - 修复：
     - 上线前增加持续审计：按小时比较 `total_cost`、四项成本、`actual_cost`、`billing_mode` 的差异率。
     - 规定 `total_cost` 是“用户账单成本”还是“上游成本”；不能仅因为 `account_stats_cost` 不同就默认它适合作为策略口径。
     - 若发现账务不一致，整窗口 fail-closed，并触发告警。

9. **恢复零值仍可能把迟到数据当成零用量**

   - 位置：设计文档 §7；`decide()` 的连续小时逻辑（`controller.py:57-76`）；`main()` 只检查 processed hour（`controller.py:543-544`、`570` 附近）。
   - 问题：`usage_logs` 没有行不代表该小时最终没有请求。现有“上一小时处理”降低了风险，但没有 ingestion watermark。金额聚合引入后，延迟记账会更容易造成误恢复。
   - 修复：
     - 使用账务写入 watermark 或固定结算延迟；只有窗口已封账才允许作为 recovery evidence。
     - 对迟到记录设置补偿机制：已恢复用户若后到金额超阈值，下一完整窗口立即重新降档。
     - 明确“缺失窗口”和“完整零窗口”的数据库判据。

10. **影子双跑和回滚方案不完整**

    - 位置：设计文档 §10；`load_policy_config()` 当前不接受 `cost_based`（`controller.py:530-536`）。
    - 问题：若 token 与 cost 共用同一 `state.json`，影子期间低窗口证据属于两种不同 metric；切回 token 时不能安全复用 v2 cost evidence。
    - 修复：
      - 使用独立的 `token_state` 与 `cost_state`，或在同一 state 中保存两个完全隔离的状态机。
      - `mode` 切换必须是显式、原子、带审计记录的操作。
      - 回滚时重新按 token state reconcile 远端 level，不能只改一个配置开关。

11. **新错误字符串会影响 `run_remote.py` 的诊断**

    - 位置：`run_remote.py` 的 `REMOTE_ERROR_ALLOWLIST` 和错误解析逻辑；设计文档 §6、§10。
    - 问题：当前 wrapper 只允许静态错误字符串（约 `run_remote.py:20-65`）。若迁移、metric mismatch、cost overflow 引入新 `PolicyError`，远端错误会变成未分类错误，影响 cron 报警和重试判断。
    - 修复：新增错误码时同步更新 allowlist 和测试；数据损坏、旧 pending、配置错误应明确为 non-retryable，锁竞争仍保持 `BlockingIOError` 的有限重试。

### Minor

12. **当前测试契约全部是 token 版，不能证明金额设计正确**

   - 位置：`test_controller.py`、`test_eight_hour_recovery.py`、`test_zero_recovery.py`、`test_half_hour_terra.py`、`test_quarter_hour_sol.py`。
   - 现有测试固定断言 `hourly_tokens`、`tokens_gt_*` 和 version=1。必须增加 cost 版测试，而不能仅批量替换常量。
   - 至少覆盖：阈值等于/略高于、Decimal 转换、负/null/超范围 cost、sub-micro cost、cost=0/token>0、cost>0/token=0、v1 pending、混合 billing_mode、短窗口与整小时同时命中。

13. **transition reason 不宜嵌入格式化美元值**

   - 位置：设计文档 §4.4。
   - `cost_gt_20usd` 在配置变化后会改变日志协议，增加监控聚合和 wrapper 解析成本。建议使用稳定枚举，如 `luna_hour_cost_threshold`，同时单独保存 `threshold_micros`。

14. **用户 ID、聚合结果类型校验仍不完整**

   - 位置：`validate_usage()`（`controller.py:293-303`）。
   - 应显式校验 `user_id` 为合法整数、`rows`/`keys` 为非负整数、cost 字段不是 `bool`/`float`，避免 malformed JSON 最终在 `plan()` 的 `int(uid)` 处以通用异常失败。

## (3) 边界与风险

| 场景 | 风险 | 缓解措施 |
|---|---|---|
| `total_cost` 为 NULL、负数或异常 numeric | 整个小时 fail-closed；若历史数据存在，会持续无法运行 | 上线前做全量预检；修复或隔离坏行；保留明确告警和人工恢复流程 |
| 单行极大金额或用户小时总额超 bigint | SQL cast 失败或产生未定义行为 | numeric 域先做上限检查，超限拒绝窗口 |
| 小于 0.5 微美元的正金额 | round 后为 0，可能进入零恢复 | 保存 `exact_cost_zero`，恢复判断使用原始 sum 是否严格为零 |
| 免费模型有大量 token | 不会触发金额降档，但不会满足恢复，因为 token>0 | 这是正确的恢复保护；需在文档中说明“免费模型仍阻止恢复” |
| cache_read 为 0、其它 token >0 | cost 可能很低，但 token 仍阻止恢复 | 双证据结构必须保留 `total_tokens` |
| 图像/视频/按次计费 | token=0 但 cost>0，可能阻止恢复或意外触发降档 | 明确 billing scope，按 billing_mode 分策略 |
| 迟到 usage_logs | 先恢复，后续账单才到 | ingestion watermark、封账延迟和迟到补偿 |
| 用户多 key、key 被删除或换组 | 聚合与当前 inventory 可能不一致 | 保持按 `user_id` 聚合；对组漂移、未知 group、历史 key 做审计 |
| 半小时/季度与整小时同时命中 | 档位优先级和 recovery_from_hour 可能互相覆盖 | 明确优先级：luna > terra > sol；每次 escalation 重置恢复起点 |
| 小时边界/时钟翻转 | 可能在 journal 后拒绝继续写 | 保留 `guard()`、`processed_hour`、slot guard；迁移也必须受同一 guard 约束 |
| flock 竞争 | 一次运行失败 | 保留 `BlockingIOError` 有界重试，不因金额改造改变 wrapper 语义 |
| API 部分写入、响应丢失 | 远端和本地状态暂时不一致 | 保留 pending、逐用户 readback、整写集预检；pending 需带 metric/version |
| 回滚到 token 版 | cost 证据被 token 控制器误读 | 独立状态机/状态目录，显式 reconcile，不直接降级 version |

## (4) 具体优化

1. 先实现“只读 shadow mode”，同一 SQL 同时返回 token 和 cost，生成两套决策及差异报表；不写 `state.json`，不写远端。
2. 定义严格快照格式：

   ```text
   user_id
   rows
   keys
   total_tokens
   cost_micros
   exact_cost_zero
   ```

   `validate_usage()` 返回该对象，而不是单个整数。
3. SQL 保持现有时间边界和 `LEFT JOIN groups` 逻辑，但增加：
   - 行级 `invalid_cost`；
   - 非负、有限、范围检查；
   - `sum(total_cost)` 的 numeric 上限检查；
   - `exact_cost_zero = (sum(total_cost) = 0)`；
   - 明确 billing_mode 过滤。
4. 配置使用 Decimal 解析，阈值最多 6 位小数，加载后转整数微美元；统一校验所有窗口阈值。
5. 证据 schema 加入 `metric_version` 和 cost/token 双字段，`canonical_zero_window()`、`commit_plan()` 都按严格 schema 验证。
6. v1 迁移单独实现：
   - apply + flock 下执行；
   - 旧 pending 直接阻断并要求 reconciliation；
   - 旧 low_windows 清空；
   - 保留旧 level；
   - 迁移前原子备份；
   - 成功后才写 version=2。
7. 保持 `Store.lock`、pending journal、readback、drift、UTC 和 rollover guard；不要把迁移放到绕过这些保护的启动逻辑中。
8. 使用窗口级指标标定阈值：分别计算 15m、30m、1h 的 p50/p95/p99、命中人数、连续触发率和误降档率。仅凭“完整小时 p95=$28.86”不足以确定短窗口阈值。
9. 为 `run_remote.py` 增加新错误码 allowlist 和相应测试，区分可重试的锁/传输错误与不可重试的数据/配置错误。

## (5) 优化后的最终设计

1. **策略口径**

   - 当前版本以 `usage_logs.total_cost` 为账单权威金额。
   - 默认只统计 `platform='openai'` 且属于已批准 billing scope 的记录。
   - `account_stats_cost` 不参与策略。
   - cost 和 token 同时保留；cost 用于升级，cost 严格为零且 token 严格为零才构成恢复证据。

2. **聚合**

   - 时间窗继续使用现有 UTC 半开区间和 `usage_sql(hour, window_seconds)`。
   - 每用户返回 `total_tokens`、`cost_micros`、`exact_cost_zero`。
   - cost 在 numeric 域聚合并做上限检查后转 bigint；不能把异常 cost 静默当作 0。

3. **状态与证据**

   - state version=2，且显式保存 `metric='cost'`。
   - `window_evidence` 保存小时、成本微美元、token 总数、严格零标记和时间边界。
   - 所有 pending intent 保存 metric/version；旧 metric pending 不得自动恢复或写远端。
   - `recovery_from_hour`、half/quarter slot 继续由同一 guard 和连续窗口规则保护。

4. **阈值**

   - 使用四个独立配置：15m sol、30m terra、1h terra、1h luna。
   - 配置值是美元文本或 Decimal，加载时转成整数微美元。
   - 比较仍使用严格 `>`，等于阈值不触发，保持现有契约。
   - 保留短窗口以控制突发；不能只改整小时判断。

5. **迁移与上线**

   - 先 shadow 双跑，token/cost 状态隔离。
   - 通过按窗口分布和策略模拟确认阈值后再启用 cost。
   - v1→v2 只保留当前 level，清空旧恢复证据；旧 pending 必须人工 reconciliation。
   - 回滚使用旧 token state 或独立备份重新 reconcile，不能仅修改 `cost_based` 开关。

## (6) 遗漏项

- 没有定义 cost 数据的封账/watermark，无法严格证明“完整零用量小时”。
- 没有定义未来 `billing_mode=image/per_request/video` 的纳入范围。
- 没有规定小于微美元精度的正金额如何处理。
- 没有定义状态迁移失败、部分迁移和回滚后的审计记录。
- 没有说明配置阈值变更是否立即生效、是否需要版本化或审批。
- 没有说明价格/倍率变更后历史 usage_logs 是否保持不可变。
- 没有覆盖 cost 聚合超范围、malformed JSON、NaN/Infinity、用户 ID 异常等快照校验。
- 没有给出针对多 key、删除 key、组迁移、迟到记账和重复账单的验收查询。
- 没有定义 shadow 模式的指标：误降档、漏降档、恢复延迟、每用户成本变化和远端写入差异。
- 没有明确“金额限制”与已有 `user_platform_quotas` 的优先级和冲突处理。