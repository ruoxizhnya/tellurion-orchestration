---
status: active
last-verified: 2026-11-11
verified-by: 代码-文档对齐审计（2026-11-11：六表 DDL 与 `internal/queue` 逐表复核；worker 执行已落，删除「未落」）；SVC-ORCH-G2（`run.*` 唯一 writer 守卫 + artifact 写端点落地 + 六表「写者 / 读者 / 保留」登记 + 迁移重放用例）；2026-10-25 施工 ⑨（`queue.ArtifactStore` 的 `ON CONFLICT … WHERE <13 项身份全等>`）
---

# DB Schema — tellurion-orchestration

> **所有权声明**：本仓**拥有 `run` schema 的 DDL**：任务队列、批量批次、前向验证报告、三 hash 留痕、worker 注册。是这组表的唯一写者。
> **运行状态检查点 `strategy_state` 归 strategy-runtime 模块（core 写 `quant.strategy_state`），不属本仓**（2026-10-21 裁决，指 `tellurion:docs/design/system-spec-review-2026-10-21.md` H5）。
>
> **`run` 是任务域，不是交易域**：里面**没有**订单 / 成交 / 持仓 / 资金——那些归 core 的 `quant`（实盘运行域）。
> 判据：`run` 里的行描述"某个任务跑到哪了"，`quant` 里的行描述"钱和仓位发生了什么"。两边的写入时机、事务边界、审计要求都不同，混在一起就无法拆分。
> 上级依据：`tellurion:docs/design/qt-decoupling/data-service-contract-and-ownership.md` §1 —— **DDL 只有一个 owner**，同一个 PG 实例、每服务一个 schema，将来拆库是"按 schema 搬走"而不是重写。
> 本文件是本仓表结构的**唯一真相源**：代码里的建表语句与它不一致时，**改代码**；要改表结构，先改本文件（结构级变更还要立 ADR）。

## 1. 归属表

| 表 | 内容 | 现状 |
|---|---|---|
| `run.backtest_jobs` | 任务队列（生命周期六态 + K9 `result_status` 两轴，见 [`ARCHITECTURE.md`](ARCHITECTURE.md) §9.5）；`parent_job_id` 指向父计划（可空，子 run 关系） | DDL 已落并**已接 PG**（`internal/pgstore` 的 `JobQueue` 实现 + 启动迁移） |
| `run.parent_jobs` | **父计划（batch / walkforward 共用一张表）**：`kind` + `plan_canonical` / `plan_hash`（唯一，计划身份）+ 三值汇总 + 父状态（裁-13）+ **测试窗锁三列**（`test_window_lock` JSONB / `oos_status` TEXT CHECK(`locked`/`unlocked`) / `oos_valid` BOOLEAN，V-27.P3，2026-12-01 加列；与父行同一条 INSERT 写入，存量行与 batch 是 NULL/`unlocked`/false） | DDL 已落并已接 PG（`internal/pgstore.Parents`）；提交 / 汇总写入已落 `internal/parents`；`POST/GET /api/runs/parents` 已落（施工 ⑧）；**子 run 入队已落（施工 ⑩，`parent_job_id` 由 `internal/parents` 写入）**；**窗锁落库与读面已落（V-27.P3：提交回执与 GET 同源，真库往返 `internal/pgstore/parents_lock_test.go`）** |
| `run.walk_forward_reports` | **迁移期旧表**：前向验证报告（被 `parent_jobs` 取代，停写） | DDL 保留只前滚；不再写入，O1 对拍后删除 |
| `run.batch_runs` | **迁移期旧表**：批量扫描批次（被 `parent_jobs` 取代，停写） | DDL 保留只前滚；不再写入，O1 对拍后删除 |
| `run.run_artifacts` | 每次 run 的三 hash（`strategy_ref` / `dataset_snapshot_hash` / `risk_rules_hash`）+ artifact 指针 | DDL 已落（FK 生效已实测）；**写入 / 读已落两个实现**（`queue.ArtifactStore`：内存 + `pgstore.Artifacts`，施工 ⑨）与 `GET /api/runs/{id}/provenance`；**唯一写入口 = `POST /api/runs/jobs/{id}/artifacts`（2026-11-07，G2 ③，裁决 ⑱：core worker 调本端点、不直写库）**；worker 进程本身不在本仓；🔒 冻结面，变更须走评审 |
| `run.worker_registry` | worker 注册与心跳（active / draining / offline） | DDL 已落并**已接 PG**（`internal/pgstore` 的 `WorkerRegistry` 实现）；心跳超时 → `offline` 由可选接口 `WorkerReaper.ReapOffline` 写入（施工 ⑤） |
| `run.run_evidence` | **v2 门禁证据（只追加）**：`kind ∈ {replay, correlation, reuse, reuse_conflict, shadow, shadow_comparison, shadow_spec, oos, skill, batch_event_diff, investment_validation, technical_validation, dual_run_diff, actual_vs_expected, revalidation_trigger}` + 主体 `subject_kind` / `subject_id`（`run` / `skill_job` / `definition`；run 主体另有 `run_id` FK）+ `parent_run_id`（重放的原始 run，仅信息）+ 结构化坐标 `payload_canonical` / `payload_hash` + 上游原文 `response_text` / `response_hash` | DDL 已落（2026-11-30，`ORCH-V2-P1A`）；两个实现 `queue.EvidenceStore`（内存 + `pgstore.Evidence`）；写面：`kind=replay` 走 `POST /api/runs/replays`、`kind=correlation` 走 `POST /api/runs/jobs/{id}/correlation-evidence`（2026-11-30，`ORCH-V2-P1C`）、`kind=reuse` / `kind=reuse_conflict` 走 `POST /api/runs/grid`（2026-12-01，`I-V24.P6`）、`kind=shadow` 走 `POST /api/runs/shadow`（2026-12-01，`I-V25.P4`）、**`kind=actual_vs_expected` 走 `internal/monitor`（调度触发 / `POST /api/monitor/actual-vs-expected`，2026-12-08 M3b T10；主体 `definition:<definition_hash>`，`run_id` 为空，载荷只存快照摘要）**、**`kind=revalidation_trigger` 走 `internal/revalidation`（`POST /api/revalidation/triggers`，2026-12-08 M3c T13；主体同为 `definition:<definition_hash>`，`run_id` 为空，载荷是 contracts `lifecycle.Trigger` 原文，八条全入账、`not_fired` 也是合法记录）**；读面 = `GET /api/runs/{id}/evidence`（监控另有 `GET /api/monitor/actual-vs-expected`）；设计取向见 [`adr/0002`](adr/0002-replay-and-correlation-evidence.md)、[`adr/0003`](adr/0003-grid-budget-and-result-reuse.md)、[`adr/0004`](adr/0004-shadow-lane-isolation.md)。**表里只有「已发生」的坐标**：失败尝试不进本表；词表由 2026-12-01 的**一次**约束替换扩到五项（`reuse` / `reuse_conflict` / `shadow`），只前滚、不改原 `CREATE TABLE` 文本；2026-12-08 再扩两项（`dual_run_diff` / `actual_vs_expected`），同一个替换块。词表只有**最终形态**这一版：迁移每次启动整体重放，留一版较窄的中间态会在库里已有更宽 kind 的行时把 `ADD CONSTRAINT` 打成 `is violated by some row`（守卫见 `internal/queue/ddl_test.go`）。**2026-12-01 证据表合并（`I-V40.P3` 第二切片）**：`kind=skill` 走技能宿主成功腿（主体 `skill_job:<job_id>`、`run_id` 为空），读面 = `GET /api/runs/skills/{id}/evidence`；`run_id` 改可空、`subject_kind` / `subject_id` 由守卫式 ALTER 追加，存量行回填成 `subject='run'`（旧 `ListEvidence(run_id)` 语义不变，不要求调用方拼 `run.skill_jobs`）。**2026-12-08 主体词表补 `definition`（M3b T10）**：五维快照的主体是**策略定义**（`subject_id=definition_hash`），塞进某条 run 会伪造出一条不相干的主体关系；与 kind 同一条存量库盲区，替换块先读约束定义、缺值才删，再由守卫 `ADD` 成三值版 |
| `run.evidence_attempts` | **相关性校验的失败尝试（只追加）**：`kind='correlation'` + 主体 `run_id`（FK）+ `status='failed'` + 本仓 `error_code` + 上游 `upstream_status` / `upstream_code`（拿不到即 NULL）+ 调用坐标 `payload_canonical` / `payload_hash` | DDL 已落（2026-11-30，P1C 口径澄清）；写面 = `POST /api/runs/jobs/{id}/correlation-evidence` 的失败腿（502 响应带 `attempt_id`），读面 = `GET /api/runs/{id}/evidence-attempts`；**与证据表分开**：那张表的语义是「上游说了什么」，本表是「我们发了但没拿到可用原文」；表级 CHECK 只允许 `failed` |
| `run.research_specs` | **V3 M0-01 研究课题主账（只插不改）**：`research_id` / `version` / `content_hash`（UNIQUE）/ canonical 字节 / `owner` / `created_at` | DDL 已落（2026-12-06）；形状来自 `contracts/research v0.26.1`；两个实现 `research.Store`（内存 + `pgstore.Research`）；写面 `POST /api/research/specs`，读面 `GET /api/research/specs/{id}/{version}`；同 `(id, version)` 换内容 ⇒ 409 |
| `run.research_protocols` | **冻结协议主账（创建即冻结，无 UPDATE）**：`protocol_id` / `version` / `content_hash`（UNIQUE）/ canonical / `registration_mode` / `evidence_eligibility` / `frozen_at`；**不含 `parent_job_id`**（该列只在 trial 行上） | 写面 `POST /api/research/protocols`，读面 `GET .../{id}/{version}`；`registration_mode` / `evidence_eligibility` 由库侧 CHECK 限为 `retrospective_replay` / `research_only` |
| `run.research_trials` | **trial / attempt 操作计数（只追加）**：PK `(protocol_hash, trial_id, attempt)`；`parent_job_id` / `run_id` / `agent_run_id` / `definition_hash`（**可空**：M0 遗留行为 NULL = 这次试验没有策略定义身份，**不回填、无 DEFAULT**）/ `status` / `reason` / `idempotency_key`（UNIQUE WHERE NOT NULL）/ `created_at` | 预算按 **attempt 行数**计（重试也占预算）；`attempt >= 1` 与 `status` 词表由库侧 CHECK；trial 不是第二证据账（OOS 结论仍写 `run.run_evidence(kind=oos)`）；M1 T6（2026-12-07）追加 `definition_hash CHAR(64)` + 部分索引 `research_trials_definition_idx`（`WHERE definition_hash IS NOT NULL`）；同 `(protocol_hash, trial_id)` 已有非 NULL 值 ⇒ 新 attempt 必须相等（否则 `strategy_definition_mismatch`）；读面 NULL ⇒ `unbound_legacy`，**绝不**当 verified || `run.skill_jobs` | **技能宿主执行车道（独立表）**：技能身份（`skill_name` / `skill_version`）+ `locked_params_raw`（**原字节**，TEXT）与 `locked_params_hash` + `submitted_by` + 回测请求体（`request_canonical` / `request_hash`）+ 六态 `status` / `result_status` / `failure_kind` + `attempts` / `max_attempts` + `core_run_id` + 触发来源 `trigger_kind`（`explicit` / `schedule`）与车道 `priority`（显式 0 / 调度 `-1<<20`） | DDL 已落（2026-12-01，`I-V40.P3` 第一切片）；两个实现 `queue.SkillJobStore`（内存 + `pgstore.SkillJobs`）；写面 `POST /api/runs/skills`，读面 `GET /api/runs/skills/{id}`；**行即证据**（七项仍完整落在本行；2026-12-01 起收尾时另写一条 `run_evidence` 的 `kind=skill` 行，主体 `skill_job`，见 [`adr/0005`](adr/0005-skill-host-execution.md)） |
| `run.strategy_promotions` | **V3 M2 T3 策略晋级迁移账本（append-only）**：`id` BIGSERIAL PK（追加顺序；当前态 = 定义下最大 id 行的 `to_stage`，**无状态列、不物化**）+ `definition_hash` + `ladder_version`（逐行携带，固定 `promotion-ladder/v1`）+ `from_stage` / `to_stage` / `actor` / `reason` + `evidence_id`(32 hex) / `evidence_hash`（**一律来自 T2 的 EvidenceBundle，不自算第二套**）+ `evidence_refs` JSONB + `transition_hash`（contracts `Transition.ContentHash`，UNIQUE，幂等键）+ `decided_at` / `created_at` | DDL 已落（2026-12-07）；两个实现 `promotion.Store`（内存 + `pgstore.Promotion`）；写面 `POST /api/promotions/transitions`，读面 `GET /api/promotions/{definition_hash}`；**不回填**——历史迁移行的语义由它自己那一行携带；stage 词表由库侧 CHECK 封闭 |
| `run.promotion_reviews` | **V3 M2 T3 双重复核声明账本（append-only）**：`id` + `review_id`(32 hex，contracts `ComputeReviewID`，UNIQUE，幂等键) + `chain` / `role` / `decision`（库侧 CHECK 封闭）+ `definition_hash` / `evidence_id` / `reviewer` / `reason` / `report_ref` / `report_hash` / `challenge_refs` JSONB + **有限期分离例外留痕两列**（`exception_reason` / `exception_expires_at`，C-4：破例必须有 reason + 到期时刻，过期即拒）+ `decided_at` / `created_at` | DDL 已落（2026-12-07）；同 `(definition_hash, chain, role)` 的最新声明生效（id 最大行），旧行保留；写面 `POST /api/promotions/reviews`，摘要见 `GET /api/promotions/{definition_hash}`；同 review_id 同载荷幂等 / 换载荷冲突（`idempotency_conflict`）；角色分离判定在服务层，库侧只封词表 |
| `run.forward_paper_specs` | **V3 M2 T7 ForwardPaper 预注册 spec（registered 后不可改，改 = 新 paper_id）**：`paper_id` PK + `definition_hash`（64 hex）+ `protocol_ref` / `account_id` / `universe_ref` / `start_date` / `end_date` / `calendar_ref` / `cost_model_ref` / `risk_policy_ref` / `baseline_ref`（全部 NOT NULL）+ `stop_conditions` JSONB（≥1 条，六值闭集）+ `registered_by` / `registered_at` + `spec_hash`（CHAR(64)，**UNIQUE**：contracts `ComputeSpecHash` 派生，兜「同指纹不同 id」）+ 物化五态 `state`（CHECK `registered\|running\|stopped\|completed\|aborted`，DEFAULT `registered`）+ `state_reason`（终态 / 中止判词留痕：谁、为什么、停止条件点名的 kind+threshold+实测值） | DDL 已落（2026-12-07）；两个实现 `forwardpaper.Store`（内存 + `pgstore.ForwardPaper`）；写面 `POST /api/forward-paper/specs`，状态迁移由服务层 CAS 判定；晋级门禁经 `forward_paper_specs_definition_idx` 按 `definition_hash` 查准入 |
| `run.forward_paper_runs` | **V3 M2 T7 ForwardPaper 日循环行（只追加式 upsert，同日幂等）**：PK `(paper_id, trading_day)`（幂等键；同日重复 RunDay 读回既有行，不追加、不覆盖）+ `state`（五态 CHECK，NOT NULL）+ `run_id` / `decision_id`（可空）+ `filled`（DEFAULT 0）+ `error_code` / `error_message`（停止条件触发时 `stop_condition` + kind+threshold+实测值）+ `metrics` JSONB（**runner 上报的原始数值，停止条件评估的唯一消费来源**，本仓不重算）+ `created_at` | DDL 已落（2026-12-07）；`paper_id` FK → `forward_paper_specs`（FP 行必属一份已注册 spec）；写面 `POST /api/forward-paper/{paper_id}/run-day`；与影子车道零交集 |
| `run.dual_run_specs` | **V3 M3a T2 双跑预注册 spec（registered 后不可改，改 = 新 `dual_run_id`）**：`dual_run_id` PK + `spec_json` JSONB（contracts `dualrun.Spec` 原件）+ `spec_hash` CHAR(64) **UNIQUE**（`ComputeSpecHash` 派生，兜「同指纹不同 id」）+ `registered_by` / `registered_at` + 物化五态 `state`（CHECK `registered\|running\|completed\|stopped\|aborted`，DEFAULT `registered`）+ `state_reason`（停止 / 中止 / 完成判词：谁、为什么、哪一天） | DDL 已落（2026-12-08）；两个实现 `dualrun.Store`（内存 + `pgstore.DualRun`）；写面 `POST /api/dual-runs/specs`，状态迁移由服务层 CAS 判定；**读面不复算 `spec_hash`**（指纹以列为准） |
| `run.dual_run_days` | **V3 M3a T2 双跑日账（只追加，同日幂等）**：PK `(dual_run_id, trading_day)`（幂等键；同日重复上报读回既有行，**不追加、不覆盖**）+ `candidate_json` / `authority_json`（两链分列：读面要能只取权威链）+ `diff_json`（`dualrun.DiffConclusion`）+ `day_hash` CHAR(64)（`ComputeHash` 派生）+ `created_at` | DDL 已落（2026-12-08）；`dual_run_id` FK → `dual_run_specs`；写面 `POST /api/dual-runs/{id}/days`；`run_evidence(kind=dual_run_diff)` 的证据本体仍归 core T3 写，本表只记日账 |
| `run.authority_switches` | **V3 M3a T2 权威切换记录（append-only，人类裁决）**：`switch_id` PK + `from_definition_hash` / `to_definition_hash` / `from_freeze_id` / `dual_run_id`(FK) / `diff_ref` / `diff_hash` / `candidate_evidence_id` / `approver` / `decided_at` / `rollback_to` / `reason` / `switch_hash` CHAR(64) **UNIQUE**（`ComputeSwitchHash`）+ `created_at`；库侧三条 CHECK：`from <> to`、`rollback_to = from_freeze_id`、`approver NOT LIKE 'agent:%'` | DDL 已落（2026-12-08）；写面 `POST /api/dual-runs/{id}/switches`（**写完之后什么都不触发**——不改状态、不写晋级账本）；**没有任何 UPDATE / DELETE 代码路径**；索引 `authority_switches_definition_idx`（按定义查换进 / 换出的裁决）与 `authority_switches_dual_run_idx` |
| `quant.strategy_state`（不属本仓） | 运行状态检查点（断点续跑） | 归 strategy-runtime 模块 · core 写（2026-10-21 裁决，指 `tellurion:docs/design/system-spec-review-2026-10-21.md` H5） |

> 🔒 **冻结标注**：`run_artifacts` 的三 hash 与 artifact 指针属 **ResultSpec 冻结 schema 面**（`tellurion:docs/SPEC.md` K9「ResultSpec 冻结」；内容寻址三兄弟见 `tellurion-contracts:docs/api-schema.md` §3）——增列 / 改口径 / 改 hash 算法都算改冻结面，**须走评审**（`tellurion:docs/TASKS.md`「维护本文件」的冻结 schema 变更评审硬规则），不得顺手改。

> **网格结果复用不新开表（2026-12-01，`I-V24.P6`）**：复用的「既有结论」就是 `run_artifacts` 的一行——它已经同时持有完整求值身份（`run_spec_hash` / `dataset_snapshot_hash` / `engine_version` / `kernel` / `fill_timing` / `seed`）与结果指纹（`artifact_hash`）。查询按 `run.backtest_jobs.request_hash` 关联（新增索引 `backtest_jobs_request_hash_idx`），**不写** `run_artifacts`（它对本仓仍是冻结面 + 唯一 HTTP 入口写入）。缓存命中只改 `run.backtest_jobs` 的一行的终态与 `result_uri`（`status=completed` / `result_status=completed`），不改任何留痕。

> **影子任务不新开表、不加 kind 列（2026-12-01，`I-V25.P4`）**：影子行就是 `run.backtest_jobs` 里 `priority = ShadowPriority`（`-1048576`）的一行——**无** `parent_job_id`、幂等键带 `shadow:` 前缀。车道查询/深度检查走新增索引 `backtest_jobs_priority_status_idx (priority, status)`。主车道深度口径改为「pending 且 `priority <> ShadowPriority`」，影子另有上限（`MaxShadowPending`）。理由与代价见 [`adr/0004`](adr/0004-shadow-lane-isolation.md)。

> **技能任务新开表（2026-12-01，`I-V40.P3`）**：`run.backtest_jobs.request_json` 必须是 `contracts.BacktestRequest`（worker 按它执行），技能请求是「技能身份 + 锁定参数 + 回测请求体」；塞进去只能伪造一个 run 并绕过冻结的 `JobQueue.Enqueue` 校验。故 `run.skill_jobs` 自成一张表、自己领取（`skill_jobs_claim_idx`），外部 `Claim` 永远看不见这些行。**`locked_params_raw` 是 TEXT 而不是 JSONB**：JSONB 规范化数字文本（`0.00030` → `0.0003`），「原样下发」会当场失效（与 `request_canonical` 同一条实测教训）。理由与代价见 [`adr/0005`](adr/0005-skill-host-execution.md)。**2026-12-01 自动触发切片**：守卫式追加 `trigger_kind` / `priority` 两列（存量行默认 `explicit` / `0`）与分车道领取索引 `skill_jobs_lane_claim_idx (priority DESC, created_at ASC, id ASC) WHERE status='pending'`；领取顺序改为优先级优先，调度车道（保留低优先级）永远排在显式提交之后。幂等键由调度器按「窗口」算，落在既有 `idempotency_key` 唯一索引上（[`adr/0006`](adr/0006-skill-schedule-triggers.md)）。

### 1.1 写者 / 读者 / 保留（SVC-ORCH-G2 ①，2026-11-07）

> 判据不是「谁有 DSN」，而是「谁有写权限」。本仓是 `run.*` 的**唯一 writer**；跨 schema 写语句由守卫测试 `TestNoCrossSchemaWrites` 钉住（只允许 `run.` 前缀，本仓四张表也不允许裸名）。

| 表 | 唯一 writer | 读者 | 保留 / 删除条件 |
|---|---|---|---|
| `run.backtest_jobs` | 本仓 `pgstore.JobQueue`（+ `parents` 写 `parent_job_id`） | core / analytics / ui（HTTP） | 永久（审计）；取消**不删行** |
| `run.parent_jobs` | 本仓 `pgstore.Parents` | core / ui | 永久（审计）；随子 run 永久 |
| `run.run_artifacts` | 本仓，**唯一 HTTP 入口** `POST /api/runs/jobs/{id}/artifacts` | `/provenance`、analytics、core | 永久；冻结面，不做自动清理 |
| `run.run_evidence` | 本仓，五个写面：`POST /api/runs/replays`（`kind=replay`）、`POST /api/runs/jobs/{id}/correlation-evidence`（`kind=correlation`）、`POST /api/runs/grid`（`kind=reuse` / `kind=reuse_conflict`）、`POST /api/runs/shadow`（`kind=shadow`）、技能宿主成功腿（`kind=skill`，主体 `skill_job`；2026-12-01） | `GET /api/runs/{id}/evidence`、`GET /api/runs/skills/{id}/evidence`、门禁 / 复核方（HTTP） | 永久（审计）；**只追加**，同一主体可有多条；`response_text` 与 `response_hash` 同生共死（CHECK）；主体两维成对且词表封闭 |
| `run.evidence_attempts` | 本仓，`POST /api/runs/jobs/{id}/correlation-evidence` 的失败腿（上游失败 / 4xx / 缺口径） | `GET /api/runs/{id}/evidence-attempts`、门禁 / 复核方（HTTP） | 永久（审计）；**只追加**，同一 run 可失败多次；`status` 只有 `failed` |
| `run.worker_registry` | 本仓 `pgstore.WorkerRegistry` + `WorkerReaper` | 本仓运维面 `GET /api/runs/workers` | `offline` 保留供排查；无自动删除 |
| `run.skill_jobs` | 本仓 `pgstore.SkillJobs`（宿主领取 / 写回 / 回收；调度器入队，`submitted_by=scheduler:<配置名>`） | `GET /api/runs/skills/{id}`、门禁 / 复核方（HTTP） | 永久（审计）；技能行**不删**（失败行是「为什么没跑成」的唯一答案） |
| `run.research_specs` / `run.research_protocols` / `run.research_trials` | 本仓 `pgstore.Research`（只插不改；trial 只追加） | `GET /api/research/...`、门禁 / agent（`protocol_ref` 读回） | 永久（审计）；协议与 trial **不删**（删档 = 抹掉「跑过什么」） |
| `run.strategy_promotions` / `run.promotion_reviews` | 本仓 `pgstore.Promotion`（**append-only**；迁移门禁与复核录入只追加） | `GET /api/promotions/{definition_hash}`、迁移门禁 / 审计（HTTP） | 永久（审计）；**不删不改**——回退是新增迁移行，复核翻案是新增声明行（旧行保留） |
| `run.forward_paper_specs` / `run.forward_paper_runs` | 本仓 `pgstore.ForwardPaper`（spec 只插不改；run 行幂等 upsert，同日读回既有行） | `GET /api/forward-paper/{paper_id}`、晋级迁移门禁（只读探针）、core paperday（经 Runner 端口） | 永久（审计）；spec 行与日循环行**不删**（FP 的审计与晋级判据都读它）；日行状态是写入值，paper 状态迁移动 `forward_paper_specs.state`（CAS） |
| `run.dual_run_specs` / `run.dual_run_days` / `run.authority_switches` | 本仓 `pgstore.DualRun`（spec 只插不改；日行 `ON CONFLICT DO NOTHING` + 读回；切换记录只追加） | `GET /api/dual-runs/{id}`、`GET /api/dual-runs/{id}/chains/{role}`、晋级与切换复核（HTTP）、core 双跑 worker（日账上报） | 永久（审计）；三张表**不删**（双跑的「比过什么、结论如何、谁批的切换」只有这一处）；`authority_switches` 无 UPDATE / DELETE |
| `run.walk_forward_reports` | **停写**（旧表） | 迁移期对拍脚本 | O1 对拍后删除 |
| `run.batch_runs` | **停写**（旧表） | 迁移期对拍脚本 | O1 对拍后删除 |

**归属修正**（ADR-D19 已登记）：`backtest_jobs` 目前在内核侧持久化，**迁到 `run`**，内核走 port。~~`strategy_state` 一并迁 `run`~~ **（⚠️ 2026-10-21 H5 裁决作废：`strategy_state` 归 strategy-runtime 模块，core 继续写 `quant.strategy_state`，不迁 `run`，见 `tellurion:docs/design/system-spec-review-2026-10-21.md` H5）**。

> ⚠️ **2026-10-21 订正（H5 裁决）**：原「这条迁移给 core 留了一笔欠账：core 需要新增 `RunStateStore` port（`Save(ctx, runID, state)` / `Load(ctx, runID)`），实现在本仓；不补这个 port，X5 一动 core 就编不过——U3 是本仓施工序里 `X5a` 的前置」**作废**——该欠账（repo-inventory **U3**）以「`strategy_state` 迁 `run`」为前提，随裁决一并作废：`strategy_state` 留 core（strategy-runtime 模块，core 写 `quant.strategy_state`），不需要 `RunStateStore` port，`X5a` 不再以 U3 为前置。

## 2. 只读输入（不属于本仓，禁止写入）

| 数据 | 真实 owner |
|---|---|
| 回测结果明细 | core（引擎产出） |
| 策略定义与 artifact | `tellurion-strategy` |
| 数据集与 hash | `tellurion-data` |
| 规则快照 | `tellurion-risk` |

本仓只登记"这次 run 用了哪三份东西"，**不复制它们的内容**。

## 3. 红线

1. **只派活不裁决**：编排层不解释结果、不改结果、不重算指标。
2. **提交异步**：所有 run 走 job 队列，没有"同步跑完再返回"的端点。
3. **三 hash 必留**：任何**终态 `completed` / `invalid`** 的 run 必须能回答"哪份策略 / 数据 / 规则"。⚠️ 这不是**入队**门槛——三 hash 是 run 开始后才算出的产物（QT-63）；入队只校验三份引用可解析（`ARCHITECTURE.md` §9.1 F8）。
4. **worker 摘除要优雅**：`drain` 后不再接新活，跑完手上的再下线。
5. **内核无持久化状态**是目标态：任务状态写 `run`，内核走 port。⚠️ 例外已裁（2026-10-21 H5）：`strategy_state` 归 strategy-runtime 模块（K0 冻结契约），core 写 `quant.strategy_state`，不迁 `run`。
6. **`run` 不存结果内容**：只存 `result_uri` 指针 + 三 hash；结果明细归 core 的 state store / artifact 服务（`ARCHITECTURE.md` §9.7 R2）。
7. **两轴状态不合并**：`status` 是队列生命周期（`pending|running|cancelling|completed|failed|cancelled`），`result_status` 是 K9 三值（`completed|invalid|failed`）。`invalid` **不得**写成 `failed`，`cancelled` 不得删行。

## 4. 建表与迁移

**现状（必须先知道）**：core 的迁移是「**启动时按序执行一组幂等 DDL**」——唯一真相是 `pkg/storage/postgres.go` 的 `migrationStatements()` 数组（`migrate()` 在服务启动时逐条跑）；**没有版本表、没有 down、没有执行记录**（有意取舍，理由见 core 的 `migrations/README.md`）。`migrations/`（14 个）与 `docs/migrations/`（25 个）里的 `.sql` 是**历史镜像，不执行**——改它们不会改库。

**本仓约定**（从建仓第一天执行）：

- 迁移文件只放 `migrations/`，命名 `<序号>_<动作>.sql`，**本仓内**递增（不与别的仓共享序列，也不复用号）。
- **执行机制随第一个建表单定，二选一（不能"都不选"）**：
  1. **core 式**：Go 里的 `migrationStatements()` 数组 + 启动执行，幂等、无版本表——与 core 一致、运维零新增；
  2. **版本化**：引入迁移库 + `schema_migrations` 表（可 down、有执行记录）——服务变多后更稳，但要一次性 baseline。
  **取向**：X1~X3 期间优先 ①（少一层依赖），服务数 ≥3 或出现"必须先降级"的需求时重估 ②。
  **落定（2026-10-23，施工 ①）：取取向 ①**。DDL 的唯一真相是 `internal/queue/ddl.go` 的 `migrations` 切片（`Migrations()` 只返副本）；本仓**不建** `migrations/*.sql` 可执行件——上面「迁移文件只放 `migrations/`」那条在本仓按此口径解释为「若将来改取向 ② 才启用」。切换取向 = 结构级变更，须走 ADR。
  **执行入口落地（2026-10-23，施工 ③）**：`pgstore.Store.Migrate(ctx)` 按序执行该切片，`cmd/orchestrationservice` 在**监听之前**调用它；每条语句幂等（`IF NOT EXISTS`），可反复执行。首次真库落地时改了两处 DDL 原文（`request_canonical` 列 + 领取索引形状），因为当时**任何库里都还没有这套表**——追加 ALTER 是给已落库的语句用的。
  **重放用例（2026-11-07，SVC-ORCH-G2 ①）**：`internal/pgstore/g2_pg_test.go` 的 `TestPGMigrationsAreReplayable` 在同一 DSN 连跑两遍 `Migrate`，比对列 / `pg_indexes` / 七表行数的 sha256 指纹；`ORCHESTRATION_TEST_DSN` 未设则 skip（台账必须记「未执行」，不得当已跑）。
  **v2 证据表（2026-11-30，`ORCH-V2-P1A/P1C`）**：追加 `run.run_evidence` + `run_evidence_run_idx`（只前滚、`IF NOT EXISTS`）。它是**第七张表**，多一张已按 §4 的「结构级变更须走 ADR」补了 [`adr/0002`](adr/0002-replay-and-correlation-evidence.md)；`testdb.Reset` / `pgstore.Ready` / 两处表数守卫已同步到七表。
  **失败尝试表（2026-11-30，P1C 口径澄清）**：追加 `run.evidence_attempts` + `evidence_attempts_run_idx`，**第八张表**——证据表只装上游原文，失败尝试（尤其传输层失败）另立只追加留痕，理由见 ADR 0002 的「补记」；`testdb.Reset` / `pgstore.Ready` / 表数守卫 / 迁移指纹已同步到八表。
  **证据表合并（2026-12-01，ADR 0005 重开条件销账）**：`run.run_evidence` 追加主体两维并让 `run_id` 可空——不新增表。每条语句都是**守卫式**（列用 `ADD COLUMN IF NOT EXISTS`、`DROP NOT NULL` / 回填 / `ADD CONSTRAINT` 用 `DO` 块 + `IF NOT EXISTS` 谓词），因为迁移每次启动整体重放；存量行由 `UPDATE … WHERE subject_kind IS NULL AND run_id IS NOT NULL` 回填成 `subject_kind='run'`、`subject_id=run_id`，**旧行仍可读可查**。kind 词表替换成最终形态 `…,'shadow','skill'`（新约束名 `run_evidence_kind_vocab`，老名只 `DROP IF EXISTS`），只前滚、不改原 `CREATE TABLE` 文本。表数不变（仍是九张）。
  **证据词表二次扩（2026-12-01，`ORCH-V2-V25-P2`）**：最终词表补 `shadow_comparison`（对照结论）/ `shadow_spec`（core 上报的口径锁档）/ `oos`（样本外结论），即 `replay, correlation, reuse, reuse_conflict, shadow, shadow_comparison, shadow_spec, oos, skill` 九值。补法**不是**再加一条 `ADD CONSTRAINT`——旧守卫是「约束已存在就跳过」，存量库因此永远停在 6 值词表，写入 `shadow_spec` 被库侧 CHECK 拒（真库实测：`TestPGShadowLane` 红）。现改为两步守卫：① 读 `pg_get_constraintdef`，若三个新增值缺任一 ⇒ `DROP CONSTRAINT IF EXISTS run_evidence_kind_vocab`；② 约束缺位才 `ADD CONSTRAINT`。终态库两条都零动作（不会每次启动全表校验）。升级不清存量行，未知 kind 仍被拒；回归用例 `TestPGKindVocabularyUpgradesFromLegacy`（真库腿）把库退回 6 值词表后跑一次 `Migrate`，断言换到九值、存量 `reuse` 行仍在、`shadow_spec` 可写、`no_such_kind` 仍被拒。
  **技能自动触发（2026-12-01，ADR 0006）**：`run.skill_jobs` 守卫式追加 `trigger_kind`（`TEXT NOT NULL DEFAULT 'explicit'`）与 `priority`（`INT NOT NULL DEFAULT 0`）两列 + `skill_jobs_trigger_kind_known` CHECK + `skill_jobs_lane_claim_idx (priority DESC, created_at ASC, id ASC) WHERE status='pending'`。存量行由 DEFAULT 回填（PG 11+ 只改元数据），旧行仍按主车道读、按主车道领；旧 `skill_jobs_claim_idx` 保留不删（可回退）。表数不变（仍是九张）。
- **只前滚**：已合并的迁移不改；修错靠新增一条。
- 每条必须可重入（`IF NOT EXISTS` / `IF EXISTS`），且能在空库上一次跑完。
- 跨 schema 取数只走**只读视图或 API**；出现 `join` 别人的表就是边界腐化的第一信号。
- 结构变更的同步义务：本文件 + `docs/ARCHITECTURE.md` 的「数据归属」节必须同一次提交里更新。

**V3 M0-01 协议主账（2026-12-06）**：新增 3 张表（`research_specs` / `research_protocols` / `research_trials`），`run` schema 由九张变**十二张**。全部 `CREATE TABLE IF NOT EXISTS` + 唯一索引 + `DO` 块守卫 CHECK，可重放；不改任何既有表的语义与列。`frozen_at` / `created_at` 不进协议 hash（服务端时间客户端无法预知）；`content_hash` 是派生值、同样不进 hash。
**V3 M1 T6（2026-12-07）**：`run.research_trials` 追加**一列**`definition_hash CHAR(64)`（可空）+ 部分索引 `research_trials_definition_idx`。**可空是语义**：M0 遗留行没有策略定义身份，NULL = 「这次试验没有定义身份」，**不回填、不给 DEFAULT**（回填会把历史伪造成已绑定）。新 attempt 由 replay 写请求自带的值；本仓只记账比对，**不重算**（`definition_hash` 算法归 strategy）。表数不变（仍是十二张）。
**V3 M2 T3（2026-12-07）**：新增 2 张表（`strategy_promotions` / `promotion_reviews`），`run` schema 由十二张变**十四张**。全部 `CREATE TABLE IF NOT EXISTS` + 守卫 CHECK / 守卫 ALTER（`strategy_promotions.created_at` 在施工窗口内曾以缺列版本落过测试库，守卫式 ADD COLUMN 让两类库收敛），可重放；不改任何既有表的语义与列。两张表都是 **append-only**（无 UPDATE / DELETE 端点）：当前态由最新迁移行派生、不物化；`evidence_id` / `transition_hash` / `review_id` 全部来自 contracts 派生（`v0.27.0` / `v0.28.0`），本仓不复算第二套身份；`testdb.Reset` / `pgstore.Ready` / 表数守卫 / 迁移指纹已同步到十四表。
**V3 M2 T7（2026-12-07）**：新增 2 张表（`forward_paper_specs` / `forward_paper_runs`），`run` schema 由十四张变**十六张**。全部 `CREATE TABLE IF NOT EXISTS` + 库侧 CHECK（五态词表）+ 唯一索引（`spec_hash` UNIQUE）/ 复合主键（`(paper_id, trading_day)` = 日幂等键），可重放；不改任何既有表的语义与列。与晋级账本相反，FP 的 `state` 是**物化运行态**（由服务层 CAS 迁移，`forward_paper_specs.state_reason` 留终态判词）；`forward_paper_runs` 是只追加式 upsert（同日读回既有行）。`state_reason` 是施工单列清单之外的唯一追加列（2026-12-07 T7）：Abort 的 reason 必填却无处可落就是审计谎言。`testdb.Reset` / `pgstore.Ready` / 表数守卫 / 迁移指纹已同步到十六表。
**V3 M3b T10 / M3c T13（2026-12-08，`run_evidence` 词表扩到最终形态）**：kind 词表追加 `actual_vs_expected`（五维监控）与 `revalidation_trigger`（八类再验证触发），主体词表追加 `definition`。**表数不变**（仍是十六张），**不新增第二张证据表**。改法沿用 2026-12-01 的两步守卫：先读 `pg_get_constraintdef`，缺任一新增值才 `DROP CONSTRAINT IF EXISTS`，再由守卫 `ADD` 成完整词表；历史 `CREATE TABLE` 文本不动。存量库在启动重放时自动升级（真库用例 `TestRevalidationTriggerEvidenceAndVocabularyUpgrade` 把库退回十四值词表后跑一次 `Migrate`，断言换到十五值、`revalidation_trigger` 可写）；终态库零动作。

## 5. 目标键与迁移（M8 接口对表，2026-10-22）

> **本节只钉「表要回答什么、键怎么定」，列清单与类型在 [`ARCHITECTURE.md`](ARCHITECTURE.md) §9.5**（单一处维护，避免两份漂移）。落地前**不改库**；O0 按 §4 的机制建表。
>
> **现状（2026-10-23，施工 ③）**：五张表的 DDL 已按 §4 取向 ① 落在 `internal/queue/ddl.go`（含 7 条索引），逐条可重入，并**已在真库执行**（`pgstore.Migrate`，测试库 `tellurion_orchestration_test`）。列与 §9.5 的对应由 `internal/pgstore` 两条腿钉住：`TestMigrateIsIdempotentAndCreatesTheWholeSchema`（表数 / 索引形状）与 `TestJobColumnsMatchTheTableShape`（port 读的列 ⇄ 库有的列，双向）。

| 表 | 目标主键 / 唯一键 | 关键语义 |
|---|---|---|
| `run.backtest_jobs` | `id`；`UNIQUE(idempotency_key) WHERE NOT NULL`；索引 `(priority DESC, created_at ASC, id ASC) WHERE status='pending'` | `request_json` 是完整 canonical RunSpec 的 **JSONB 投影**（可查询），`request_canonical` 是同一份内容的 **TEXT 字节锚点**——`request_hash` 恒等于 `sha256(request_canonical)`，读路径回后者（JSONB 会把 `1e-05` 规范化成 `0.00001`，拿它复算 hash 会把同一个幂等键判成两次不同请求；实测钉子 `internal/pgstore/hashanchor_test.go`）；`status` 六态；`result_status` K9 三值可空；`worker_id` / `lease_until` / `attempts` / `cancel_requested` 支撑多 worker；`result_uri` 是结果指针；**目标无 `result` 内容列**（迁移期旧列保留只读，切读后删除） |
| `run.run_artifacts` | `run_id` | 三 hash + `artifact_uri` 是冻结最小集；**无 `status`**（QT-63 ④）；`/provenance` 与本表 ⋈ `backtest_jobs` 取结论。写入语义（施工 ⑨）：同身份重写幂等、**不刷 `created_at`**；同 `run_id` 身份漂移 → `ErrArtifactConflict`（`ON CONFLICT DO UPDATE … WHERE <身份全等>` 下 0 行受影响），**禁止** `DO NOTHING` 静默吞；未知 `run_id` 由 FK 拒（23503 → `ErrJobNotFound`）；可空列比较用 `IS NOT DISTINCT FROM` |
| `run.parent_jobs` | `parent_job_id`；`UNIQUE(idempotency_key) WHERE NOT NULL`；**`UNIQUE(plan_hash)`** | **一张表承载两种父**（裁-13）：`kind ∈ {batch, walkforward}`；身份 = `plan_canonical`（TEXT 字节锚点）+ `plan_hash = sha256(plan_canonical)`；**同计划（即使换幂等键）只留一行**——由 `parent_jobs_plan_hash_uidx` 兜底，`EnqueueParent` 先按计划身份查；`total/completed/invalid/failed` 三值计数；`status` 与 job 同词表；`summary_json` 只放排序 / 逐窗结论，不复制子结果。**窗锁三列**（2026-12-01，V-27.P3）：`test_window_lock`（JSONB，core 回执里那把锁的原字节）、`oos_status`（`locked` / `unlocked`，CHECK 封闭）、`oos_valid`——判据按列存是为了能查「哪些父作业 locked 但结果 invalid」。**报告坐标两列**（同日，读面）：`report_ref`（TEXT，`scheme://…`）+ `report_hash`（TEXT，64 位小写 hex）；两列由 `parent_jobs_report_pair` CHECK 绑成对，**只落一次**（`SetParentReport` 的 UPDATE 谓词 `report_hash IS NULL OR 同值` 挡覆盖）；**不存指标内容**——指标的唯一实现在 core 的读面端点，本表只有指针 |
| `run.run_evidence` | `evidence_id`；索引 `(run_id, created_at ASC, evidence_id ASC)` 与 `(subject_kind, subject_id, created_at ASC)` | **只追加的证据流水**（不 upsert）：`kind ∈ {replay, correlation, reuse, reuse_conflict, shadow, shadow_comparison, shadow_spec, oos, skill, batch_event_diff, investment_validation, technical_validation, dual_run_diff, actual_vs_expected, revalidation_trigger, model_evaluation}`；主体 = `subject_kind` / `subject_id`（`run` / `skill_job` / `definition`，两列由 CHECK 绑定成对，词表由 CHECK 封闭）；`run_id` 可空外键→`backtest_jobs`，只在主体是 run 时有值（未知 run 由 23503 → `ErrJobNotFound`，与内存实现同报错）；存量行回填 `subject_kind='run'`、`subject_id=run_id`，旧读面语义不变；`payload_canonical` 是坐标的 TEXT 字节锚点（`payload_hash = sha256(payload_canonical)`），`payload_json` 只是可查询投影；`response_text` 是上游响应**原字节**，`response_hash = sha256(原字节)`，两列由 CHECK 绑定同生共死；`parent_run_id` 只对 replay 有值（不立外键：跨环境重放合法） |
| `run.evidence_attempts` | `attempt_id`；索引 `(run_id, created_at ASC, attempt_id ASC)` | **只追加的失败尝试流水**：`kind='correlation'`、`status` 由 CHECK 限定为 `failed`（成功会写成 `run_evidence` 的一行，不在这里）；`error_code` 是本仓词表，`upstream_status` / `upstream_code` 原样带上游（拿不到即 NULL）；`payload_hash = sha256(payload_canonical)` 记录**发出去的调用坐标**，不要求 `method_version`；`run_id` FK→`backtest_jobs`（23503 → `ErrJobNotFound`） |
| `run.skill_jobs` | `id`；`UNIQUE(idempotency_key) WHERE NOT NULL`；索引 `(priority DESC, created_at ASC, id ASC) WHERE status='pending'`（分车道领取）与 `(status, lease_until)` | **技能执行的独立车道**（不并入 `backtest_jobs`，ADR 0005）：七项证据全在行上；`locked_params_raw` 是 TEXT 原字节（JSONB 会规范化数字文本）；`trigger_kind ∈ {explicit, schedule}`（CHECK 封闭），`priority`：显式 `0` / 调度 `-1<<20`——自动触发不抢主任务；调度幂等键 = (技能, 版本, 锁定参数 hash, 窗口起点) 的摘要，由唯一索引兜住重复 tick / 重启 / 多副本 |
| `run.backtest_jobs.parent_job_id` | 可空 FK → `parent_jobs.parent_job_id`；索引 `WHERE parent_job_id IS NOT NULL` | 子 run 关系**只有这一列**（裁-13 明确不塞 `request_json` 父元数据，那会改 `request_hash` 的语义）。**写入方 = `internal/parents` 的子 run 入队（施工 ⑩）**；PG 的 FK 顺带兜住「父行必须已存在」 |
| `run.batch_runs` / `run.walk_forward_reports` | 旧键不变 | **迁移期旧表**：由 `parent_jobs` 取代，停写；O1 对拍后删除 |
| `run.worker_registry` | `worker_id` | 能力（`kernels`，施工 ④ 起由可选接口 `KernelAwareJobQueue.ClaimByKernel` 消费；空数组 = 不过滤，不是「什么都不能干」）/ 心跳 / active → draining → offline（施工 ⑤：`last_heartbeat_at <= now-timeout` 由 `ReapOffline` 推 offline，含 draining；未请求 drain 的可用心跳 / 重注册恢复 active）；超时不删行 |
| `run.forward_paper_specs` | `paper_id`；**`UNIQUE(spec_hash)`**（同指纹不同 id 的冲突兜底，M2 T7）；索引 `(definition_hash, registered_at DESC)`（晋级门禁的准入查询） | **registered 后不可改**：同 `paper_id` 换载荷 ⇒ 409 `paper_id_conflict`（主键兜底），同指纹换 id ⇒ 409 `spec_hash_conflict`（唯一索引兜底）；`spec_hash` 是 contracts `forwardpaper.Spec.ComputeSpecHash` 的派生指纹（本仓不复算第二套）；`state` 五态 CHECK（物化运行态，服务层 CAS 迁移，与晋级账本「派生不物化」相反）；`state_reason` 留终态判词（谁、为什么、停止条件实测值） |
| `run.forward_paper_runs` | **PK `(paper_id, trading_day)`**（日幂等键：同日重复 RunDay 读回既有行，不追加、不覆盖）；`paper_id` FK → `forward_paper_specs` | 只追加式 upsert（`ON CONFLICT DO NOTHING` + 读回）；`metrics` JSONB 是 runner 上报的原始数值——停止条件评估的**唯一**消费来源，本仓不重算；停止触发 ⇒ 当日行 `state=stopped` + `error_code=stop_condition` + `error_message` 点名 kind+threshold+实测值，paper 状态另由 CAS 迁移（**停止只触发一次**） |

**施工 ⑦（X5b，裁-13 落地）**：新增 `run.parent_jobs` 与 `backtest_jobs.parent_job_id`（列 + 索引），`internal/pgstore.Parents` 与 `internal/queue.MemoryParents` 跑同一套语义；提交写父表、汇总写回三值计数都由 `internal/parents` 完成（复用 `internal/plan`）。**施工 ⑧**：追加 `parent_jobs_plan_hash_uidx`（`plan_hash` 唯一）——计划身份跨幂等键去重；`POST/GET /api/runs/parents` 已落，`GET` 的 `children` 由 `ParentChildLister`（内存 + PG 两个 `JobQueue` 实现）按 `parent_job_id` 读取。**施工 ⑩**：子 run 入队落 `internal/parents`——父行落库后逐条 `Enqueue` 并写 `parent_job_id`（唯一写入方），幂等键 `parent:<parent_job_id>:<child_index>`；DDL 无改动。**已落**：worker 执行由 core 的 `cmd/worker` 经这组端点完成（`SVC-ORCH-G3`，2026-11-10 真引擎 + 真行情取证）。

**迁移路径**（与 QT-63 ③-① 一致）：`batch_runs` / `walk_forward_reports` → `parent_jobs` 双写 → 对拍 → 切读 → 停写（本轮已直接停在「只写新表」：两张旧表自始无写入路径，不存在存量行）；`quant.run_provenance` 由 `run.run_artifacts` 双写/对拍/切读/停写后取代。**子 run 关系已定**：`backtest_jobs.parent_job_id`（R6 裁-13），不再是待裁项。

## 6. 待定

- `cmd/dualrun`（K15 双跑）**已裁决留 core**（2026-10-20）：它的产物（成交明细与对齐报告）不落 `run` schema，本仓不承接它的状态与结果。

> **策略级报告证据三 kind（V3 M2 T2，2026-12-07）**：`run.run_evidence` 的 kind 词表由九值扩到十二值（新增 `batch_event_diff` / `investment_validation` / `technical_validation`），**表、列、索引一个都不动**——仍是同一版「最终形态」约束替换（守卫式：先 `pg_get_constraintdef` 判「缺任一新值才换」）。三类的写面是三个专用端点（`POST /api/runs/jobs/{id}/batch-event-diff` 等），载荷带 `definition_hash` 且写入前做 run 绑定比对（见 `api-schema.md` §11）；读面除 per-run 证据包外，新增策略级聚合 `GET /api/evidence-bundles/{definition_hash}`（实时读模型，不落表）。bundle 不新增任何表。

> **V3 证据词表后续三笔（2026-12-08，只加宽约束、不动表）**：M3a 加 `dual_run_diff`（双跑日账差异）、M3b 加 `actual_vs_expected`（五维监控快照）、M3c 加 `revalidation_trigger`（再验证触发），词表到十五值；**M4 T3 再加 `model_evaluation`**（模型评估结论，载荷 = contracts `model.ModelEvaluation` 原文）到十六值。四笔共用同一个两步守卫替换块（`pg_get_constraintdef` 读定义 → 缺值才 `DROP CONSTRAINT IF EXISTS` → 守卫 `ADD`），历史 `CREATE TABLE` 文本一字未动。新增 kind 都不建第二张证据表：`model_evaluation` 的主体是**策略定义**（`subject_kind=definition`、`subject_id=definition_hash`、`run_id` 为空），预注册协议与试验计数分别复用 `run.research_protocols` / `run.research_trials`，评估结果本身不落任何新表。
