---
status: active
last-verified: 2026-12-01
verified-by: 2026-12-01 `ORCH-V2-P1D-GRID-BUDGET`（`I-V24.P6`）收口 ✅（新增 `POST /api/runs/grid` + `plan.PlanGrid` 预算硬闸 + `queue.ReuseIndex` / `CacheCompleter` 结果复用；判据 `go test ./internal/plan -run TestPlateauBudget -v` 真跑；原文与施工记录移入 [`archive/tasks-archive-2026-12.md`](archive/tasks-archive-2026-12.md)）；此前：2026-11-30 `X-CI-RACE-STATICCHECK` 收口 ✅（CI `-race` 存量红：自 2026-11-13 `ORCH-CI-GATES` 起连续 9 次 push 红在同一处——`TestConcurrentClaimsNeverHandOutTheSameRowTwice` 的 `close(seen)` 与在飞 `seen <-` 并发；修同步逻辑 = `WaitGroup` 收齐发送方后再 close、并以 `close(start)` 闸门替掉 2ms sleep 错峰，断言未动；同批核对 `Staticcheck` 步这 9 次均 `skipped`，独立实跑 v0.8.2 为 0 finding ⇒ 未掩盖静态问题；证据见归档「2026-11-30 收口」节）；此前：2026-11-30 `ORCH-V2-P1C-CORRELATION-EVIDENCE` 收口 ✅ + 同日口径澄清补记（上游失败也留痕：新增第八张表 `run.evidence_attempts` + `GET /api/runs/{id}/evidence-attempts`，证据表只装上游原文；502 报文带 `attempt_id`，留痕写不进去 ⇒ 500 `evidence_attempt_not_stored`；理由见 ADR 0002 补记）；此前：2026-11-30 `ORCH-V2-P1C-CORRELATION-EVIDENCE` 收口 ✅（新增 `POST /api/runs/jobs/{id}/correlation-evidence` + `internal/correlation` 薄客户端；证据 `kind=correlation` 原样存请求参数与上游响应原字节；上游失败 / 4xx / 缺 `method_version` ⇒ 502 + 上游码、不写证据、不落默认通过；`pass` 仅作原始字段存，代码无采纳/淘汰分支；原文与施工记录已移入归档「2026-11-30 收口」节）；此前：2026-11-30 `ORCH-V2-P1A-REPLAY-JOB` 收口 ✅（新增重放任务类型 `POST /api/runs/replays` + 证据表 `run.run_evidence` + `GET /api/runs/{id}/evidence`；判据 = `run_spec_hash` + `dataset_snapshot_hash` + `seed`，`data_version` 只原样存；子 run `max_attempts=1` 不静默重试；原文与施工记录已移入归档「2026-11-30 收口」节）；此前：2026-11-30 ODR-075 落账并细化（C-2 已裁「入 hash」⇒ `ORCH-V2-P1A-REPLAY-JOB` ⬜；P1c 拆出 `ORCH-V2-P1C-CORRELATION-EVIDENCE` ⬜（只调用 analytics 端点并存证、不解释 `pass`）；影子 / 前瞻 paper 不立项——P2b 未触发）；此前：2026-11-13 `ORCH-CI-GATES` 收口 ✅——CI 起 `postgres:16` service + `pg_isready`、job 级注入 `ORCHESTRATION_TEST_DSN`（临时库 `tellurion_orchestration_test`，非部署库），库侧 **15 条**用例由 SKIP 转 PASS（带 DSN 168 PASS/0 SKIP，无 DSN 153 PASS/15 SKIP；单内「4 条」为旧口径，已按实测改正），迁移走 `internal/pgstore` 内嵌 DDL（CI 不另设迁移步）；覆盖率门 **51%** = 隔离 PG 实测 **56.4%** 取整 56 - 5，漏配 DSN 时实测 43.0% < 51 直接红，单文件最大影响 3.4 点（`internal/httpapi/workers_test.go` ⇒ 53.0%）故 5 点余量按防累计漂移定位；此前：2026-11-13 五角审查档 4 立单（只立单不施工）——新立 `ORCH-CI-GATES`；此前：2026-11-12 `X-DEP-BUMP-CONSUMERS` 回补 `govulncheck` 门（首轮 `d093481` 只升 pin 未加门，`4a7112c` 补 CI 步并真做降版破坏验证）；ORCH-RATELIMIT ✅（按调用方身份令牌桶 + 所有 429 带 Retry-After；鉴权先于限流、探针豁免；真做破坏验证后还原复绿；正文与施工记录已移入归档）；2026-11-11 全面审查 W7 台账立单（A5 授权）——新立 1 条六字段单（`ORCH-RATELIMIT`），证据坐标引 ODR-069（`tellurion-docs:docs/archive/odr/`）；本轮只立单不修复。此前 QT-44 ✅（2026-11-10：X0 生产者 `analysisartifact.identityBody` → `POST /api/runs/jobs/{id}/artifacts` 真 run 写入三 hash；R5 鉴权由 SVC-ORCH-G2 ④ 补齐；worker 生产装配以真引擎 + 真行情 batch/walkforward 跑通；本仓零 import core 实测零命中；⑤-2 计数分歧为已登记代裁，待主任追认）；SVC-ORCH-G3 ✅（2026-11-10 收口：真栈真引擎 + 真行情跑通 batch 2 子 run 与 walkforward 1 窗 2 段，父记录双 `completed`、子结果含真实 metrics/`portfolio_values`；同轮取证 ⑤-1/⑤-2；⑤-3 为已登记代裁，待主任追认）；SVC-ORCH-G3 ⑤-4 取证（2026-11-10：真 orchestration 进程 + 真 PG 的 batch 2 子 run 与 walkforward 3 窗 / 6 段同轮 PASS，`go test ./internal/orchestrationworker -count=1 -v` EXIT=0；破坏验证真做真还原；该腿 runner 为 echoRunner）；SVC-ORCH-G1 ✅（2026-11-09：`contracts v0.9.0` 远端可解析、claim/provenance/父作业请求改引 `contracts/run`、逐字节 golden 三条、core 客户端与 analytics 调用方同批收编、全量 R5 16 条路由 service 角色 + 路由普查守卫）；SVC-ORCH-G4 ✅；SVC-ORCH-G2 ✅
---

# TASKS — tellurion-orchestration 未完成项

> **归档说明（2026-11-11）**：本文件已瘦身为「只装未做的事」。2026-11-10 及以前已收口（✅）的任务原文、施工记录、验收输出与破坏验证，已逐字移入 [`docs/archive/tasks-archive-2026-11.md`](archive/tasks-archive-2026-11.md)；2026-12 收口的移入 [`docs/archive/tasks-archive-2026-12.md`](archive/tasks-archive-2026-12.md)。两份归档顶部都有「检索索引」表（ID / 标题 / 收口日期 / commit / 证据链接）。检索：`grep -n "<任务ID或commit>" docs/archive/tasks-archive-2026-*.md`。
>
> 状态：`⬜ 待做` / `🔶 进行中` / `⛔ 阻塞（有未解除前置）` / `⏸ 挂起（外部依赖或已裁决暂不实施；**不计入开放项**，重开须另立单并满足该条「重开条件」）` / `✅ 完成（附日期，随即移入归档）`

## 一、未做 / 挂起 / 外部依赖

#### 2026-12-01 v2 实现设计任务单（`V-24` / `V-25` / `V-40`）

> 来源：`tellurion-docs:docs/design/v2-0-implementation-design.md` §V-24 `I-V24.P6`、§V-25 `I-V25.P4`、§V-40 `I-V40.P3`（落点在 orch 的三条）。
>
> - `ORCH-V2-P1D-GRID-BUDGET`（`I-V24.P6`）✅ 2026-12-01：原文、施工记录、判据输出与破坏验证在 [`archive/tasks-archive-2026-12.md`](archive/tasks-archive-2026-12.md)。
> - `ORCH-V2-P2B-SHADOW-JOB`（`I-V25.P4`）✅ 2026-12-01：同上（显式提交才生成影子任务；**不做**自动影子，开关仍关）。
> - `ORCH-V2-P2D-SKILL-EXEC`（`I-V40.P3`）🔶 2026-12-01 解除 ⏸、第一切片已落（实测复核见下节；原文 / 施工记录 / 判据输出已移入归档，活跃层只留剩余切片）。

#### `ORCH-V2-P2D-SKILL-EXEC` 🔶 进行中（`I-V40.P3`；2026-12-01 解除 ⏸）

> **设计原文**（`tellurion-docs:docs/design/v2-0-implementation-design.md` §V-40 表第 3 行）：落点 `orch:internal/queue` + core API 执行；失败/降级「宿主失败重试并告警」；证据行 `E-V40-3`（判据「宿主执行带方法版本、失败重试并告警」）；判据命令 `go test ./internal/queue -run TestSkillExecution -v`。波次 W5，且 `I-V40.P3 → I-V43.P2`（参数包执行宿主）在等它。
>
> 第一切片的原文、施工记录、判据输出与破坏验证在 [`archive/tasks-archive-2026-12.md`](archive/tasks-archive-2026-12.md)；设计取向与代价见 [`adr/0005`](adr/0005-skill-host-execution.md)。

**一、三条前置的实测复核（2026-12-01，命令与输出照抄）**

原挂起单（同日立单）写的是「三条前置实测都不存在」。复核后三条的判断全部要改：

| # | 原判断 | 实测命令 | 实测输出 | 结论 |
|---|---|---|---|---|
| 1 | agent 无 `pkg/ai/skill` | `git -C tellurion-agent log --oneline -1 -- pkg/ai/skill`；`go test ./pkg/ai/skill -count=1` | `1ac6aef feat(backtest): I-V40.P2 …`；`ok tellurion-agent/pkg/ai/skill 0.052s` | **已落**：`pkg/ai/skill/{spec,run,host,version}.go`（`SkillSpec` 含锁定参数 / 输入白名单 / 产物 schema / 版本；`Host.Invoke` 只经 `tools.Registry.Execute`、审计 fail-closed；`ai.skill_runs`） |
| 2 | core 全仓 0 处 `locked_params` | `git -C tellurion log --oneline -1 -- cmd/analysis/backtest_locked_params.go`；`go test ./cmd/analysis -run TestLockedParams -v`；`grep locked_params|LockedParams *.go` | `754cfd9 feat(backtest): CORE-V2-V40 回测入口强制 locked_params…`；12 个 `TestLockedParams_*` 全 `PASS`、`ok tellurion/cmd/analysis 0.086s`；**71 处 / 11 文件** | **已落**：`POST /api/backtest` 强制三键（`fill_timing` / `slippage_rate` / `commission_rate`），三码 `params_unlocked` / `locked_params_invalid` / `locked_params_drift`，实际值单源 `engine.EffectiveCostCaliber()` |
| 3 | contracts 无技能 wire ⇒ 必须等它 | `grep -i "skill|locked_params" *.go`（`tellurion-contracts`，v0.14.0 `7f85f3e`） | `No matches found` | **仍然没有，但不再阻塞**：执行只经 core 的 `POST /api/backtest`（请求体 = 既有 `contracts.BacktestRequest` + API 层 `market` / `locked_params`），**不需要新 wire**，故不动 contracts（本仓仍 pin v0.11.0，与本单无关） |

**结论**：走「orch 只经 core API 执行技能」分支，**不自造契约、不 mock 上游**；原「三条前置缺一不可」的重开条件已满足。

**二、第一切片（2026-12-01 已落，一条提交）**

- 独立车道 `run.skill_jobs`（技能身份 + `locked_params_raw` 原字节 + 回测请求体 + `submitted_by` + 六态 + `attempts` + `core_run_id`），与 `run.backtest_jobs` 零交集，外部 `Claim` 看不见这些行。
- 宿主回路 `queue.SkillHost`（领取 → 执行 → 写回）：可重试回 `pending`、耗尽 `failed` + `attempts_exhausted` + 告警；对端明确拒绝立即 `failed` + 原码 + 告警。
- 执行端 `internal/coreskill`：字节拼接保证 `locked_params` 逐字节下发（不改值、不补默认）；core 的 400 三码原样回传。
- 任务面 `POST /api/runs/skills`（202/200/400/409）+ `GET /api/runs/skills/{id}`（200/404），与既有 runs 端点同级鉴权 + 限流，提交人落 `submitted_by`。
- 幂等：每次执行带 `Idempotency-Key: skill-job:<job_id>`（core `c05784a` 的入口），重试是**重放**而不是重复建 run；判据 `go test ./internal/coreskill -run TestHostRetryCreatesSingleCoreRun`。
- 装配 fail-closed：`CORE_BACKTEST_URL` 为空 ⇒ 不注册任务面、不起宿主、不回收。

**二之二、证据表合并（2026-12-01 已落，ADR 0005 重开条件销账）**

- `run.run_evidence` 追加主体两维 `subject_kind` / `subject_id`（`run` / `skill_job`），`run_id` 改可空；**只前滚、不改原 `CREATE TABLE`**。
- 迁移守卫式可重放：`ADD COLUMN IF NOT EXISTS` + `DO` 块守卫（`DROP NOT NULL` / 回填 / `ADD CONSTRAINT`）；kind 词表替换为最终形态（含 `skill`，新约束名 `run_evidence_kind_vocab`，老名只 `DROP IF EXISTS`）。
- **证据词表二次扩（2026-12-01，`ORCH-V2-V25-P2`）**：最终词表补 `shadow_comparison` / `shadow_spec` / `oos`（九值）。守卫从「约束存在即跳过」升级为「读到最终词表才跳过，否则先 `DROP CONSTRAINT IF EXISTS` 再 `ADD`」——原写法下存量库永远停在 6 值词表，写入 `shadow_spec` 被库侧 CHECK 拒（真库实测：`TestPGShadowLane` / `TestPGShadowClaimOrder` 红，且已随 core 上报上线）。判据：`ORCHESTRATION_TEST_DSN=… go test ./internal/pgstore -run TestPGKindVocabularyUpgradesFromLegacy`（把库退回 6 值 → `Migrate` → 九值、存量 `reuse` 行不丢、`shadow_spec` 可写、未知 kind 仍被拒）。
- 存量行回填 `subject_kind='run'`、`subject_id=run_id`：旧 `ListEvidence(run_id)` 语义不变，旧行仍可读可查。
- 技能宿主收尾写一条 `kind=skill` 证据（七项坐标；`locked_params_raw` 以字符串承载原字节，hash 必须等于其 canonical sha256）；读面 `GET /api/runs/skills/{id}/evidence` 一次查全，不要求调用方拼表。
- 判据：`go test ./internal/queue -run "EvidenceSubject|SkillHostWritesMergedEvidence"`、`ORCHESTRATION_TEST_DSN=… go test ./internal/pgstore -run "PGEvidence_Subject"`、`go test ./internal/httpapi -run TestGetSkillEvidenceHTTP`；主体缺失 / 类型与 kind 不匹配 ⇒ `ErrInvalidInput`。

**二之三、自动触发（调度切片，2026-12-01 已落，ADR 0006）**

- 触发源 = 固定间隔窗口（`-skill-schedule-file` / `SKILL_SCHEDULE_FILE`，启动期校验，配了调度但无执行端 ⇒ 拒绝启动）。
- 幂等键 = `sha256(技能|版本|锁定参数 hash|窗口起点)`（不含配置名：同一元组按窗口排他），落在 `skill_jobs.idempotency_key` 唯一索引上：同一窗口三 tick 只入队一次，重启 / 多副本仍不入队。
- 调度触发行落保留低优先级（`trigger_kind=schedule`、`priority=-1<<20`），领取 `priority DESC`，显式提交永远先行；`QueueDepth` 分车道计数，调度车道到 `MaxScheduledPending` 即跳过（记日志）。
- 失败可见：执行失败仍走 `max_attempts` + 告警；入队失败 / 同键口径冲突发 `schedule_enqueue_failed`。证据写失败补发 `evidence_not_stored` 告警（行仍是 completed，不回 running）。
- 判据：`go test ./internal/queue -run "TestSkillScheduler|TestSkillHostEvidenceWriteFailureIsAlarmed"`、`ORCHESTRATION_TEST_DSN=… go test ./internal/pgstore -run TestPGSkillScheduler`。

**三、剩余（后续切片，另立单时再写判据）**

- **事件触发技能（门禁 / 外部事件）挂起**：v2 设计没有定义事件源、事件身份与去重窗口，本仓不发明。重开条件：`tellurion-docs` 给出三件东西（投递语义、事件去重键、门禁结论→技能的映射）后再立单；在此之前只有调度触发与显式提交。
- 参数包执行宿主 `I-V43.P2`（等本单收口后另立单）。
- **core 同步腿的幂等落库**（`run.idempotency_keys` 唯一键）：本仓已按 core 的幂等入口发键，但同步腿的幂等表仍是 core 进程内存，core 重启后紧接着的那次重试仍可能建出第二个 run——**归属 core**（触发条件见 core `docs/SPEC.md`「幂等入口」），本仓不代做；重开条件 = core 落库且本仓 pin 的版本包含它。

**明确不做**：本仓不建 `SkillSpec` 的镜像类型、不 mock agent / core、不在本仓补锁定参数默认值。

#### 2026-11-30 v2.0 门禁任务单（已收口）

> 来源：`tellurion-docs:docs/design/v2-0-target-architecture.md` §4/§6。本仓目标增量 = 按门禁调度重放、样本外、影子与前瞻 paper 对照，保留任务与证据坐标。
>
> `ORCH-V2-P1A-REPLAY-JOB` 与 `ORCH-V2-P1C-CORRELATION-EVIDENCE` 均 ✅（2026-11-30）：原文与施工记录在归档「2026-11-30 收口」节，索引见归档顶部检索表。
>
> **自动影子 / 前瞻 paper 对照仍不立项**：属 P2b，未触发（需 P2a 通过 + 动态选包 ADR Accepted）。2026-12-01 起**机制**（显式提交的影子任务）另立 `ORCH-V2-P2B-SHADOW-JOB`，**开关仍关**——不因机制存在就自动产生影子任务。

#### ORCH-V2-V43-P5-REPORT-EVIDENCE · 报告类证据入账（B1/B2 已落，B3 待做） [P1] ⏸

> 来源：`tellurion:docs/design` §1 `I-V43.P5` + §3 `E-V43-1`；裁决见 [ADR 0007](adr/0007-evidence-assembly-ownership.md)。同批改动：analytics `ShadowDeltaReport.BuildComparisonEvidence`（`tellurion-analytics:internal/analysis/shadow_evidence.go`）；契约 `tellurion-contracts:evidence/`（`v0.18.0`）。

- **① 目标**：让「影子比完了吗、几条指标没过」「样本外过没过」在证据账本里有**结论**，而不只是提交坐标；B2 起由本仓按类给三态成品，core 只消费。
- **② 上下文（实测，2026-12-01）**：旧 `kind=shadow` 只有 `candidate_run_id` / `baseline_run_id` / 两个 hash；`oos` 根本没有 kind，core 的 `POST /api/walkforward` 只回响应不落库；`oos_report_ref` 是 `orch://evidence/oos/...` 这种**不可解析的裸 ref**（kind 白名单无 oos）。调查件：`tellurion:reports/v2/E-V43-1/evidence-surface-survey.md`。
- **③ 要求（B1 已落）**：
  1. 新增 `kind=shadow_comparison`（`queue/evidence.go`）：候/基身份 + `report_ref`（必须 `scheme://`）+ `report_hash` + `complete`（必须 true）+ `basis`（out_of_sample / in_sample）+ `metrics_total` / `metrics_failed`（`0 ≤ failed ≤ total`，`total > 0`）；
  2. 新增 `kind=oos`：`report_ref` + `report_hash` + `completed`（必须 true）+ `passed` + `windows` / `isolation_gap_days` / `train_days` / `test_days` / `step_days`（五者必须为正）；
  3. 写入口 `POST /api/runs/jobs/{id}/shadow-comparison` 与 `POST /api/runs/jobs/{id}/oos-evidence`（201 新建 / 200 幂等 / 400 半成品，错误点名缺项）；只接受这两种 kind，replay/shadow 等仍走各自专用路径；
  4. `RecordReportEvidence` 先本进程校验再落库，同 kind 同规范载荷幂等。
  5. **B2（2026-12-01 已落）**：两类载荷与证据包三态收口到 `tellurion-contracts v0.18.0`（`evidence/` 包），本仓的两个 `validate*` 改为解码契约类型后调 `Validate`，写入口直接解码契约类型；新增读面 `GET /api/runs/{id}/evidence-pack` —— 逐类 `present` / `absent` / `unavailable`，任一 `unavailable` ⇒ **整体 503 `evidence_unavailable`**，**禁止** 200 + 空数组；只覆盖账本拥有的两类（`strategy_identity` / `v1_elements` 归 core 合并，不冒充 `absent`）。
- **④ 约束与非目标**：不改 `run.run_evidence` 表结构（不建表、不改列，只加 kind 与载荷校验，与 ADR 0002/0005 同口径）；不解释业务结论（`passed` / `basis` 原样存）；B2 已落三态读面但**不改 core**（B3 才轮到）。
- **⑤ 验收**：`go test ./internal/queue -run "TestRecordReportEvidence|TestEvidencePack" -v`、`go test ./internal/httpapi -run "TestReportEvidenceEndpoints|TestEvidencePack" -v` 真跑；analytics 侧 `go test ./internal/analysis -run TestBuildComparisonEvidence -v`。
  破坏验证（独立 worktree，还原后复绿）：`complete=false` 放行 ⇒ `complete=false` 子用例红；去掉可寻址校验 ⇒ `裸 report_ref` 红；OOS 正数校验短路 ⇒ `隔离带为 0`/`折数为 0` 红；analytics 去掉完整性闸 ⇒ `不完整报告不得构造成证据` 红；analytics 去掉契约自检 ⇒ `裸 ref` 红。
  **B2 破坏验证**：`absent` 渲染成 `unavailable` ⇒ `TestEvidencePack_AbsentIsAbsentNotUnavailable` 红（503）；`unavailable` 降级成 200 + 空数组 ⇒ `TestEvidencePack_LedgerDownIs503NotAbsent` 红（200 / `items:null`）；账本连不上时返回 `absent` ⇒ 同一用例与 `TestEvidencePack_HalfReadRowIsUnavailable` 红。
- **⑥ 边界**：B2 已落；B3 = core `champion_stage_source` 消费（`absent` 进 missing、`unavailable` 透传 503，不许降级成「没证据」更不许放行）。生产者接线：analytics 报告 → 调本仓端点（尚未接线，报告目前只能由持有方手工投递）；core 的 walkforward → `oos-evidence`（属 B3 的 core 改动）。
- **重开条件**：① 开始 B3（core 消费）；② analytics/strategy 任一侧要求新增报告类 kind（如 `refinement`）；③ 发现 analytics 与 orch 的载荷键再次漂移（那时先改契约，不许在任一侧补键）。

#### 2026-11-13 五角审查 · 档 4（已收口）

> `ORCH-CI-GATES` 已 ✅（2026-11-13），原文与施工记录在归档「2026-11-13 收口」节，索引见归档顶部检索表。

**挂起 / 外部依赖只剩一条**（`ORCH-V2-P2D-SKILL-EXEC` 的后续切片里，core 幂等入口那一条，见上节「三、剩余」；`I-V40.P3` 本身已解除 ⏸、第一切片已落）；**其余未做项只有 `ORCH-V2-V43-P5-REPORT-EVIDENCE` 的 B3**（B1 入账与 B2 证据包三态读面均已落，2026-12-01）；此前无未做项（截至 2026-12-01：`ORCH-V2-P1D-GRID-BUDGET`、`ORCH-V2-P2B-SHADOW-JOB` 与 `ORCH-V2-P2D-SKILL-EXEC` 第一切片同日收口并移入 2026-12 归档；此前 ORCH-V2 的 P1A / P1C、`X-CI-RACE-STATICCHECK`、ORCH-RATELIMIT、`ORCH-CI-GATES` 均已收口归档）。已收口单的正文与施工记录全部在归档文件里；新增工作一律另立单。

## 二、跨仓指针（不在本仓，勿双写）

| 事项 | 去哪 |
|---|---|
| 执行侧契约与闸门 | `tellurion:docs/TASKS.md` |
| 编排 wire 契约 | `tellurion-contracts:docs/TASKS.md` |
| 分析服务调用面 | `tellurion-analytics:docs/TASKS.md` |

## 维护本文件

- **新增单**：写全六字段；六字段里必须显式引用**冻结契约的路径与节号**（契约仓的包路径、设计文档的节号），不许写"参考相关实现"。
- **派工前先证伪前提**：读码核对工单写的前提；不符就停下回报 + 给拆法，不硬做、不扩范围。
- **跨仓引用写 `repo:path`**（如 `tellurion:docs/TASKS.md`），不做可点击相对链接。
- **顺序纪律**：同一波次内撞同一批文件的单按单号串行，一单一 commit。
