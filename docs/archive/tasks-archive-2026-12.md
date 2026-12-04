# TASKS 归档 — 2026-12

> **本文件收 2026-12 收口的任务原文、施工记录、验收输出与破坏验证。** 活跃层（[`../TASKS.md`](../TASKS.md)）只装未做的事。
> 检索：`grep -n "<任务ID或commit>" docs/archive/tasks-archive-2026-12.md`。

## 检索索引

| ID | 标题 | 收口日期 | commit | 证据 |
|---|---|---|---|---|
| `ORCH-V2-P1D-GRID-BUDGET` | 网格搜索预算硬闸 + 结果复用（`I-V24.P6`） | 2026-12-01 | 见下表「施工记录」 | `go test ./internal/plan -run TestPlateauBudget -v`；[ADR 0003](../adr/0003-grid-budget-and-result-reuse.md) |
| `ORCH-V2-P2B-SHADOW-JOB` | 影子任务的车道隔离 + 证据（`I-V25.P4`） | 2026-12-01 | 见下表「施工记录」 | `go test ./internal/queue -run TestShadowJob -v`；[ADR 0004](../adr/0004-shadow-lane-isolation.md) |
| `ORCH-V2-P2D-SKILL-EXEC` | 技能宿主执行（`I-V40.P3`：独立车道 + 锁定参数原字节 + 证据合并 + 调度触发） | 2026-12-04（第一切片 2026-12-01） | 见下表「收口记录」 | `go test ./internal/queue -run 'TestSkillExecution\|TestSkillHostWritesMergedEvidence\|TestSkillScheduler' -v`；[ADR 0005](../adr/0005-skill-host-execution.md) |

---

## 2026-12-01 收口

来源：`tellurion-docs:docs/design/v2-0-implementation-design.md` §V-24 实现步骤 `I-V24.P6`（完/败态「超预算拒绝并报告」）与证据行 `E-V24-2`（判据 `go test ./internal/analysis -run TestPlateauSelect -v` + 报告 + `repoguard`；本条目承担 **orch 腿**：预算控制与结果缓存）。

#### ORCH-V2-P1D-GRID-BUDGET ✅ 2026-12-01

- **① 目标**：网格搜索的**算力预算**与**结果复用**在编排面落地：预算当硬闸（超预算整单不排、回报判决）；复用必须能证明「与重算同值」（同身份 + 同结果指纹），同身份出现两个不同指纹即判不确定性并留证。
- **② 上下文**：`POST /api/runs/parents` 的请求体是 `tellurion-contracts` 的冻结形状（`ParentSubmitRequest`），塞不进预算与口径；`dataset_snapshot_hash` / `engine_version` 不在 RunSpec 里（core 运行时由 data 侧 resolve、引擎版本是部署事实），编排面无法自行推导。既有冻结面：`run_artifacts`（三 hash + 指针）已同时持有完整求值身份与结果指纹，可直接当「既有结论」的索引；`run.backtest_jobs.request_hash` 是 canonical RunSpec 的 sha256。
- **③ 要求**：新增 `POST /api/runs/grid`（orch 自有 wire）：`budget.max_evaluations` 必填，`required = planned - reused > budget` ⇒ 422 `budget_exceeded` + 判决，**不落父行、不落子 run**；复用按 `request_hash × dataset_snapshot_hash × engine_version` 取 `status=completed AND result_status=completed` 且带 `artifact_uri + artifact_hash` 的既有结论；命中的子 run **照常入队**后经 `CacheCompleter.CompleteFromCache` 收尾（不改计划身份）并落 `kind=reuse` 证据；同身份多指纹 ⇒ 不复用、落 `kind=reuse_conflict`（全部来源）；同请求不同口径 ⇒ `caliber_mismatches` 回报差异。
- **④ 约束与非目标**：只改 `tellurion-orchestration`；不动 contracts；不读结果内容（只拿指针 + hash）；不复用「跑失败 / 结论无效」的 run；不自动替调用方补口径；跨提交的累计配额（按项目 / 按日）不在本单。
- **⑤ 验收**：`go test ./internal/plan -run TestPlateauBudget -v`（硬闸拒绝、零计划、required/reused 口径、计划身份不随缓存漂移、冲突/口径差异进判决）；`go test ./internal/parents -run TestSubmitGridBudgetAndReuse -v`（拒绝不落行、命中收尾 + 留证、重放幂等、冲突留证、能力缺失 fail-closed）；`go test ./internal/queue -run "TestReuseIndexMemory|TestCompleteFromCache|TestReuseEvidenceKinds"`；`go test ./internal/pgstore -run "TestPGReuseIndex|TestPGCompleteFromCache|TestPGEvidence_AcceptsReuseKinds"`（真库）；`go test ./internal/httpapi -run TestSubmitGridHTTP`；收口跑 `go build ./... && go vet ./... && go test ./...`。
- **⑥ 边界**：落点 `internal/plan`（预算判定）、`internal/queue`（身份 / 复用门 / 缓存收尾 / 证据 kind）、`internal/pgstore`（联表查询 + 收尾 SQL）、`internal/parents`（提交路径编排）、`internal/httpapi`（wire + 错误码）。不碰 `worker.go` 的领取语义（收尾只接受从未被领取的行）。

> **施工记录（2026-12-01，commit 见 `git log --oneline -- docs/archive/tasks-archive-2026-12.md`）**
>
> - 新增：`internal/queue/reuse.go`（`EvaluationIdentity` / `ReuseEvidence` / `ReuseLookup` / `ReuseConflict` / `CaliberMismatch` / `ReuseIndex` / `CacheCompleter`）、`internal/queue/reuse_memory.go`（内存实现）、`internal/plan/budget.go`（`SearchBudget` / `PlanGrid` / `BudgetReport` / `BudgetExceededError`）、`internal/pgstore/reuse.go`（`Store.ReuseIndex()` + `Queue.CompleteFromCache`）、`internal/httpapi/grid.go`（`POST /api/runs/grid`）、`internal/parents.Service.SubmitGrid`（及其 `applyReuse` / `ensureEvidence`）。
> - 修改：`internal/queue/errors.go`（`ErrReuseConflict`）、`internal/queue/evidence.go`（`kind ∈ {reuse, reuse_conflict}` + 载荷校验）、`internal/queue/artifact_memory.go`（`snapshot()`）、`internal/queue/ddl.go`（词表约束替换 + `backtest_jobs_request_hash_idx`）、`internal/httpapi/api.go`（`WithReuseIndex`、父 service 收尾统一构造、422 分类）、`internal/httpapi/policy.go`（新路由策略）、`cmd/orchestrationservice/main.go`（装配 `Reuse` + 编译期断言）。
> - 判据实跑（真库 `postgres://…:5432/tellurion_orchestration_test`）：
>   - `go test ./internal/plan -run TestPlateauBudget -v` → `ok`（7 个子用例全绿）；
>   - `go test ./internal/parents -run TestSubmitGridBudgetAndReuse -v` → `ok`（9 个子用例全绿）；
>   - `go test ./internal/queue -run "TestReuseIndexMemory|TestCompleteFromCache|TestReuseEvidenceKinds"` → `ok`；
>   - `go test ./internal/pgstore -run "TestPGReuseIndex|TestPGCompleteFromCache|TestPGEvidence_AcceptsReuseKinds"` → `ok`（连真库跑，迁移的「先删后加」约束替换一并验证）；
>   - `go test ./internal/httpapi -run TestSubmitGridHTTP` → `ok`（202 / 200 / 422 / 400 四条路径）。
> - 全量：`go test ./... -count=1 -cover` 全绿；覆盖率 `internal/plan 88.2%`、`internal/queue 92.9%`、`internal/pgstore 85.9%`、`internal/httpapi 84.4%`、`internal/parents 71.5%`（本单新增函数 `SubmitGrid 93.3% / budgetReportOf 100% / ensureEvidence 91.7% / applyReuse 84.2%`；`internal/parents` 的缺口是既有未覆盖路径 `Get 0%` / `walkForwardLegs 0%` / `SyncSummary 48.6%`，本单未触碰）。
> - **破坏验证**：在临时目录副本（`%TEMP%\orch-break-verify`，非共享工作树）把 `internal/plan/budget.go` 的超预算分支改成 `if false && plan.Report.Exceeded()` ⇒ `TestPlateauBudget/超预算整单不排` 红（`PlanGrid error = <nil>, want ErrBudgetExceeded`）；逐字节还原后同命令 `ok`。副本已删除。
> - 已知欠账（不在本单）：① `internal/parents` 包级覆盖率仍低于 80%（既有路径缺口）；② 跨提交的累计算力配额未实现；③ 声明口径无法被编排面独立证实（只能让错误可见，见 ADR 0003 风险段）。

#### ORCH-V2-P2B-SHADOW-JOB ✅ 2026-12-01

- **① 目标**：把「影子对照任务」在编排面排得出来，并且**收拾得干净**：影子跑在独立车道，既不占主任务的排队深度、也不抢主任务的领取次序，更不能改主任务的结果；每次影子提交都留下可复核的对照坐标证据。
- **② 上下文**：`tellurion-strategy` 侧已落基线身份（`baseline_run_spec_hash`）与影子门禁，orch 侧只缺「把它排出去」这一腿。`run.backtest_jobs` 只有一个 `priority` 列可承载车道（无新表），`run.run_evidence` 已在前一单把词表扩到四项。**不做自动影子**：只有显式 `POST /api/runs/shadow` 才生成（主任确认：自动影子会让「谁排的、花谁的钱」不可归因）。
- **③ 要求**：影子行固定 `priority = ShadowPriority`（`-1<<20`）、**不带** `parent_job_id`（不参与父计划汇总）、幂等键统一加 `shadow:` 前缀；主车道深度检查**排除**影子行，影子另设上限 `MaxShadowPending`（默认 64）超限回 `ErrShadowLaneFull`（HTTP 429 `shadow_lane_full`）；领取按 `priority` 升序，故影子永远排在主任务之后；每次提交落 `kind=shadow` 证据（`candidate_run_id` / `baseline_run_id` / `baseline_run_spec_hash` / `shadow_spec_hash`）。
- **④ 约束与非目标**：只改 `tellurion-orchestration`；不碰 `queue.JobQueue` 的 10 方法冻结面（能力走可选接口与 `ListFilter.Priority` 点查）；不新开表、不改 contracts；不做自动影子、不做影子结果的自动比对（比对在 strategy 侧）；不做影子的独立配额计量（只有深度上限）。
- **⑤ 验收**：`go test ./internal/queue -run TestShadowJob -v`（保留优先级 + 不挂父 + `shadow:` 前缀 + 证据 + 优先级点查；重放不重复留证；坐标不全拒；影子不占主车道深度；影子车道满不影响主任务；领取主任务优先）；`go test ./internal/httpapi -run TestSubmitShadowHTTP`（202/200/400/429）；`go test ./internal/pgstore -run "TestPGShadowLane|TestPGShadowClaimOrder"`（真库）；收口跑 `go build ./... && go vet ./... && go test ./...`。
- **⑥ 边界**：落点 `internal/queue`（`shadow.go` / 内存车道的深度分流 / 证据 kind / 词表与索引）、`internal/pgstore`（`Enqueue` 深度分流 + `List` 优先级过滤）、`internal/httpapi`（wire + 429）。不碰 `worker.go` 的领取实现（只依赖既有的 `priority ASC` 次序），不碰父计划汇总路径。

> **施工记录（2026-12-01，commit 见 `git log --oneline -- docs/archive/tasks-archive-2026-12.md`）**
>
> - 新增：`internal/queue/shadow.go`（`ShadowPriority` / `DefaultMaxShadowPending` / `ResolveShadowLaneDepth` / `ShadowBaseline` / `ShadowRequest` / `ShadowRun` / `ShadowService.Submit`）、`internal/httpapi/shadow.go`（`POST /api/runs/shadow`）、测试 `internal/queue/shadow_test.go`、`internal/httpapi/shadow_test.go`、`internal/pgstore/shadow_test.go`、[ADR 0004](../adr/0004-shadow-lane-isolation.md)。
> - 修改：`internal/queue/memory.go`（`Enqueue` 按车道分流 + `pendingLocked` 排除影子 + `shadowPendingLocked`）、`internal/queue/model.go`（`ListFilter.Priority`）、`internal/queue/evidence.go`（`kind=shadow` + 载荷校验）、`internal/queue/ddl.go`（词表含 `shadow`、`backtest_jobs_priority_status_idx`）、`internal/pgstore/queue.go`（深度分流 + `List` 的 `$5::int IS NULL OR priority = $5`）、`internal/pgstore/store.go`（`MaxShadowPending`）、`internal/httpapi/api.go`（`ShadowService` 构造、路由、429 分类）、`internal/httpapi/policy.go`（新路由策略）、`internal/httpapi/g2_test.go`（路由普查加入影子路由）。
> - 判据实跑（真库 `postgres://…:5432/tellurion_orchestration_test`）：
>   - `go test ./internal/queue -run TestShadowJob -v` → `ok`（6 个子用例全绿）；
>   - `go test ./internal/httpapi -run TestSubmitShadowHTTP` → `ok`（202 / 200 / 400 / 429 四条路径）；
>   - `go test ./internal/pgstore -run "TestPGShadowLane|TestPGShadowClaimOrder"` → `ok`（真库：影子车道满不影响主任务、领取次序主任务优先）。
> - 全量：`go build ./... && go vet ./... && go test ./... -count=1 -cover` 全绿；覆盖率 `internal/queue 92.1%`、`internal/pgstore 85.9%`、`internal/httpapi 84.4%`、`internal/plan 88.2%`、`internal/parents 71.5%`、`internal/replay 100%`。
> - **破坏验证**：在临时目录副本（`%TEMP%\orch-break-verify-v25`，非共享工作树）把 `internal/queue/memory.go` 的 `pendingLocked` 改回「计全部 pending（含影子）」⇒ `TestShadowJob/影子不占主车道深度` 红（`primary enqueue with a shadow pending: queue: queue full: pending depth reached 1`）；还原后同命令 `ok`。副本已删除。
> - 施工中修掉的两个真缺陷：① **迁移不可重放**——前一单留下的 `reuse` 版 CHECK 词表在库里已有 `shadow` 行时，重放会在 `ADD CONSTRAINT` 上报 `is violated by some row`，服务再也起不来；改为**只有一对** DROP/ADD 且直接用最终五项词表，并在 `ddl_test.go` 加「词表只能加一次」的守卫。② `internal/pgstore/queue.go` 被写成带 UTF-8 BOM 的文件，编译报 `invalid BOM in the middle of the file`；已去 BOM 并把「本仓 Go 文件不带 BOM」当作事实核过（全仓仅此一处）。
> - 已知欠账（不在本单）：① 影子没有独立配额计量（只有 pending 深度上限），长时间高频影子仍会与主任务争 worker 时间片；② 影子结果与基线的**自动**比对不在编排面（strategy 侧负责），本单只保证坐标可查；③ 影子车道的 `priority` 是保留值，未来若引入多级优先级需重新确认 `-1<<20` 不撞号。

#### ORCH-V2-P2D-SKILL-EXEC ✅ 2026-12-04（2026-12-01 第一切片 / 证据合并 / 调度切片，2026-12-04 收口）

- **① 目标**：在「领取 → 执行 → 写回」回路上加**技能宿主**分支：技能任务排得出来、跑得掉、失败可重试可告警，并且每次执行都留下能独立回答「执行了什么 / 用什么口径 / 谁提交的 / 几次尝试 / 什么终态 / 落在哪个 core run」的证据。
- **② 上下文**：本单 2026-12-01 曾以「三条前置实测都不存在」挂起。**同日复核后三条全部过期**：`tellurion-agent` 已落 `pkg/ai/skill`（`SkillSpec` 含锁定参数 / 输入白名单 / 产物 schema / 版本，`Host.Invoke` 只经 `tools.Registry.Execute` 且审计 fail-closed；`b67bfc8`/`211903e`/`1ac6aef`）；`tellurion`（core）已在 `POST /api/backtest` 强制 `locked_params` 三键与三码（`754cfd9`）；`tellurion-contracts` 仍然没有技能 wire，但**不需要**——执行只经 core 的既有 API。另有两条架构事实决定了落点：worker 进程在 core（本仓 `internal/queue/worker.go` 只是注册表 / 心跳 / drain），`run.backtest_jobs.request_json` 必须是 `contracts.BacktestRequest`。
- **③ 要求**：独立车道 `run.skill_jobs`（与 `run.backtest_jobs` 零交集，外部 `Claim` 看不见）；`locked_params` 按**提交方原字节**存（TEXT）并原样下发（不改值、不补默认键）；宿主按「可重试 → attempts+1 / 回 pending / 耗尽 failed+告警」与「不可重试 → 立即 failed + 原码 + 告警」两分类写回；任务面 `POST /api/runs/skills` + `GET /api/runs/skills/{id}` 与既有 runs 端点同级鉴权 + 限流，提交人落 `submitted_by`；`CORE_BACKTEST_URL` 为空 ⇒ 不注册任务面、不起宿主、不做回收（fail-closed）。
- **④ 约束与非目标**：只改 `tellurion-orchestration`；不改 contracts、不建 `SkillSpec` 镜像、不 mock 上游、不在本仓补锁定参数默认值；不碰 `JobQueue` 的 10 方法冻结面；不做技能的自动触发、不做结果比对、不做技能注册表校验。
- **⑤ 验收**：`go test ./internal/queue -run TestSkillExecution -v`（成功 + 逐字节一致 / 可重试再成功 / 耗尽 + 告警 / 400 立即失败带码）；`TestSkillValidateDoesNotCheckLockedParamKeys`、`TestSkillJobIsSeparateLane`、`TestSkillJobIdempotency`、`TestReapExpiredSkillJobs`；`go test ./internal/coreskill`（原字节拼接 + 可重试分类 + 无 id 拒绝）；`go test ./internal/httpapi -run "TestSubmitSkillHTTP|TestGetSkillHTTP|TestG2"`；`go test ./internal/pgstore -run TestPGSkill`（真库）；收口跑 `go build ./... && go vet ./... && go test ./...`。
- **⑥ 边界**：落点 `internal/queue`（`skilljob.go` / `skilljob_memory.go` / `ddl.go`）、`internal/coreskill`（执行端）、`internal/pgstore`（`skilljobs.go` + `testdb` 清表清单）、`internal/httpapi`（`skills.go` + 路由 / 策略 / 路由普查 + `auth.go` 身份入上下文）、`cmd/orchestrationservice`（装配与宿主 loop）。

> **施工记录（2026-12-01，commit 见 `git log --oneline -- docs/archive/tasks-archive-2026-12.md`）**
>
> - 新增：`internal/queue/skilljob.go`（`SkillJob` / `SkillJobInput.Validate` / `SkillJobStore` / `SkillExecutor` / `SkillExecError` / `SkillAlarm` / `SkillHost`）、`internal/queue/skilljob_memory.go`（内存实现）、`internal/coreskill/client.go`（`POST /api/backtest`，锁定参数字节拼接）、`internal/pgstore/skilljobs.go`（`FOR UPDATE SKIP LOCKED` 领取 + 写回 + 回收）、`internal/httpapi/skills.go`、[ADR 0005](../adr/0005-skill-host-execution.md)、测试 `internal/queue/skilljob_test.go`、`internal/coreskill/client_test.go`、`internal/httpapi/skills_test.go`、`internal/pgstore/skilljobs_test.go`。
> - 修改：`internal/queue/ddl.go`（**只追加** `run.skill_jobs` + 幂等键唯一 + 领取索引 + `(status, lease_until)`）、`internal/httpapi/api.go`（`WithSkillJobs` + 两条路由）、`internal/httpapi/policy.go`（两条 service 角色）、`internal/httpapi/g2_test.go`（路由普查加两行）、`internal/httpapi/auth.go`（`principalCtxKey` + `principalOfRequest`，放行身份入上下文）、`cmd/orchestrationservice/main.go`（`Skills` 依赖、`-core-backtest-url` / `-core-token` / `-skill-interval` / `-skill-lease`、宿主 loop、回收扩到技能车道、`logSkillAlarm`、路由总数 19→21）、`cmd/orchestrationservice/main_test.go`（Options 7→8 + `Skills=nil` 时退回 7）、`internal/testdb`（Reset 加第九张表）、`internal/pgstore/pgstore_test.go`（表清单）、`internal/queue/ddl_test.go`（表清单 + TEXT 列 / 索引断言）。
> - 判据实跑（真库 `postgres://…:5432/tellurion_orchestration_test`）：
>   - `go test ./internal/queue -run TestSkillExecution -v` → `ok`（4 个子用例全绿：`success_keeps_locked_params_verbatim` / `retryable_failure_returns_to_pending_then_succeeds` / `attempts_exhausted_fails_and_alarms` / `non_retryable_400_fails_immediately_with_code`）；
>   - `go test ./internal/queue -run "TestSkill|TestReapExpiredSkillJobs"` → `ok`；
>   - `go test ./internal/coreskill` → `ok`（逐字节拼接 `{"locked_params":<原字节>,…}`；400 三码不可重试；2xx 无 id 拒绝）；
>   - `go test ./internal/httpapi -run "TestSubmitSkillHTTP|TestGetSkillHTTP"` → `ok`（202 / 200 / 400 / 409 / 200 读面 / 404）；
>   - `go test ./internal/pgstore -run TestPGSkill` → `ok`（真库：原字节往返、幂等判据、租约回收、非 owner 拒写、主车道不可见）。
> - 三条前置的复核命令与输出（照抄）：
>   - `go test ./pkg/ai/skill -count=1`（`tellurion-agent`）→ `ok tellurion-agent/pkg/ai/skill 0.052s`；`git log --oneline -1 -- pkg/ai/skill` → `1ac6aef feat(backtest): I-V40.P2 …`；
>   - `go test ./cmd/analysis -run TestLockedParams -v`（`tellurion`）→ 12 个 `TestLockedParams_*` 全 `PASS`、`ok tellurion/cmd/analysis 0.086s`；`git log --oneline -1 -- cmd/analysis/backtest_locked_params.go` → `754cfd9 …`；`locked_params|LockedParams` 在 Go 文件里 **71 处 / 11 文件**；
>   - `tellurion-contracts`（v0.14.0 `7f85f3e`）`grep -i "skill|locked_params" *.go` → `No matches found`（仍然没有，但本单不需要新 wire）。
> - 全量：`go build ./... && go vet ./... && go test ./... -count=1 -cover` 全绿；覆盖率 `internal/queue 89.5%`、`internal/coreskill 82.3%`、`internal/pgstore 84.5%`、`internal/httpapi 84.3%`、`internal/plan 88.2%`、`internal/parents 71.5%`、`internal/replay 100%`、`cmd/orchestrationservice 39.8%`（`internal/queue` 由 92.1% 降到 89.5%：新增约 700 行含 panic 分支与 loop 退出路径，未覆盖集中在 `NewSkillHost` 的 panic 与 `SkillHost.Run` 的日志分支）。
> - **破坏验证**：在临时目录副本（`%TEMP%\orch-break-verify-v40`，非共享工作树）把 `internal/queue/skilljob_memory.go` 的入队改成 `LockedParams: []byte("{}")`（模拟「orch 侧丢参数 / 补默认值」）⇒ `TestSkillExecution/success_keeps_locked_params_verbatim` 红：`executor received locked_params = "{}", want "{\"fill_timing\":\"next_open\",\"slippage_rate\":0.00030,\"commission_rate\":0.0001}" (verbatim)`；还原后同命令 `ok`。副本已删除。
> - 施工中修掉的两个真缺陷：① `claimSkillSQL` 的 `RETURNING` 用了裸列名，而该语句 `UPDATE … FROM (SELECT …) AS c` 里外层 `j` 与子查询 `c` 都有 `id` ⇒ PG 报 `column reference "id" is ambiguous`；改为从 `skillCols` 派生带 `j.` 前缀的列表（一份列名两处派生，防再次漂移）。② `internal/testdb` 的 `Reset` 是固定表清单，漏 `run.skill_jobs` ⇒ 用例之间互相看见对方的行（`created=false`）；已加进 TRUNCATE。
> - **幂等收口（2026-12-01 同日追加，core `c05784a`）**：core 的 `POST /api/backtest` 已认 `Idempotency-Key`。`internal/coreskill` 每次调用带 `skill-job:<job_id>`（job id 派生、重试恒定），并解析 `Idempotent-Replay: true` 到 `SkillOutcome.Replayed`（宿主记日志）。判据 `go test ./internal/coreskill -run "TestExecuteSendsIdempotencyKeyDerivedFromJobID|TestHostRetryCreatesSingleCoreRun"` → `ok`（假 core：第一次建 run 后掐断连接、第二次同键 → **只建 1 个 run**、两次请求键相同、任务落 completed 且 `core_run_id` 为那唯一 run）。ADR 0005 的旧代价「core 不认 Idempotency-Key」已销掉，改为「已依赖 core 幂等入口 + 同步腿内存表的残余边界」。
> - 已知欠账（不在本单）：① 告警只有进程日志（与主队列 `attempts_exhausted` 同一条处置：可查即告警面）；② 技能证据与 `run.run_evidence` 分家，等 `run_evidence` 支持 `subject_kind` / `subject_id` 时合并（ADR 0005「重开条件」）；③ 门禁自动触发技能未做（显式提交才生成）；④ core **同步腿**的幂等表仍在进程内存，重启后紧接着的那次重试仍可能建第二个 run（归属 core 落 `run.idempotency_keys`）。

##### 证据表合并（2026-12-01，ADR 0005 重开条件销账）

- **① 目标**：接 ADR 0005 的重开条件——把 `run.run_evidence` 扩成支持 `subject_kind` / `subject_id`，让技能证据与回测证据落同一张表、同一套字段语义，然后销掉「等证据表支持 subject 再合并」这条边界。
- **② 要求**：迁移守卫式可重放（不留中间态）；旧 `kind` 的行仍可读可查；技能七项（技能名/版本、`locked_params` 原字节 + hash、提交人、尝试次数、终态 + 错误码、`core_run_id`）合并后一次查全，不要求调用方拼两张表；主体缺失或与 `kind` 不匹配 ⇒ 拒收。
- **③ 落点**：`internal/queue/evidence.go`（主体归一 / `validateSkillPayload` / `ListEvidenceBySubject`）、`evidence_memory.go`、`internal/pgstore/evidence.go`、`internal/queue/ddl.go`、`internal/queue/skilljob.go`（宿主写证据）、`internal/httpapi/skills.go`（读面）+ `api.go` / `policy.go` / `g2_test.go`、`cmd/orchestrationservice/main.go`（装配 `Evidence`）、文档（ADR 0005 / db-schema / api-schema / dataflow / ARCHITECTURE / TASKS / README / AGENTS）。
- **④ DDL（只前滚，不改原 `CREATE TABLE` 文本）**：`run_id` 由 `DO` 块守卫 `DROP NOT NULL`；`ADD COLUMN IF NOT EXISTS subject_kind / subject_id`；回填 `UPDATE … WHERE subject_kind IS NULL AND run_id IS NOT NULL`（`DO` 块 + `IF NOT EXISTS` 守卫，已回填直接 `RETURN`）；`run_evidence_subject_paired` / `run_evidence_subject_kind_known` 两个 CHECK 由 `pg_constraint` 守卫 `ADD`；`run_evidence_subject_idx (subject_kind, subject_id, created_at ASC)`；kind 词表换成最终形态 `('replay','correlation','reuse','reuse_conflict','shadow','skill')`，老名 `run_evidence_kind_check` 只 `DROP IF EXISTS`、新名 `run_evidence_kind_vocab` 守卫 `ADD`（每次启动不再「删了再加」）。表数不变（九张）。
- **⑤ 判据实跑**（真库 `postgres://…:5432/tellurion_orchestration_test`）：
  - `go test ./internal/queue -run "EvidenceSubject|SkillHostWritesMergedEvidence" -count=1 -v` → `TestEvidenceSubject_SkillAndRunOneQueryEach` / `TestEvidenceSubject_OldRunRowsStayReadable` / `TestSkillHostWritesMergedEvidence` 全 `PASS`，`ok`。第一条第同一查询分别取回一条技能证据与一条回测证据、字段不串；第二条旧写法（只给 `run_id`）仍可读可查；第三条宿主收尾写的证据七项齐全、`locked_params_raw` 逐字节等于提交的锁定块。
  - `go test ./internal/queue -run "TestPrepareEvidence_RejectsBadSubject|TestPrepareEvidence_RejectsIncompleteSkillPayload"` → 全 `PASS`（主体缺失 / 只给一半 / `kind` 与 `subject_kind` 不匹配 / 技能证据带 `run_id` / 未知主体类型 ⇒ `ErrInvalidInput` 逐项点名；技能 payload 缺项、原字节被重新编码、hash 对不上同样拒收）。
  - `ORCHESTRATION_TEST_DSN=… go test ./internal/pgstore -run "PGEvidence_Subject" -count=1 -v` → `TestPGEvidence_SubjectMergeAndLegacyBackfill` / `TestPGEvidence_SubjectConstraintsInDatabase` 全 `PASS`，`ok`。前者直接 `INSERT` 一条 subject 两列为 NULL 的存量行后**重放整轮迁移**：不报错、回填成 `run/<run_id>`、仍可按主体查；后者绕过 port 直接写库：半对主体被 `run_evidence_subject_paired` 拒、未知主体被 `run_evidence_subject_kind_known` 拒、`kind=skill` 被最终词表放行。
  - `go test ./internal/httpapi -run TestGetSkillEvidenceHTTP -count=1 -v` → `PASS`（未收尾 200 空数组、证据行 `kind=skill` + `subject_kind=skill_job` + `subject_id`、无 `run_id`、七项齐全且 `locked_params_raw` 逐字节、未知 id 404 `skill_job_not_found`）。
  - 全量：`ORCHESTRATION_TEST_DSN=… go test ./... -count=1` → 全部 `ok`（`cmd/orchestrationservice` / `internal/httpapi` / `internal/pgstore` / `internal/queue` / `internal/coreskill` / `internal/parents` / `internal/replay` / `internal/plan`）。
- **⑥ 破坏验证**（临时副本 `%TEMP%\orch-break-verify-evidence`，非共享工作树，已删除）：
  - 让 `SkillHost.saveSkillEvidence` 直接 `return nil`（模拟「收尾不写证据」）⇒ `TestSkillHostWritesMergedEvidence` 红：`skill evidence rows = 0, want 1`；还原后 `ok`。
  - 把 `ADD COLUMN IF NOT EXISTS subject_kind` 改成裸 `ADD COLUMN subject_kind`（模拟「不留守卫」）⇒ 真库重放红：`pgstore: migration 27/38: 错误: 关系 "subject_kind" 的属性 "run_evidence" 已经存在 (SQLSTATE 42701)`；还原后 `ok`。
- **⑦ 行为边界**：证据写失败发生在行已 `completed` 之后——行先落终态、证据后写，写失败原样上抛给宿主 loop 记日志，**不让已跑完的行回 running**（重跑会重复建 run 的风险更大）。`GET /api/runs/skills/{id}/evidence` 与 `GET /api/runs/{id}/evidence` 两个读面都走同一张表；`subject_kind` / `subject_id` 由 `PrepareEvidence` 归一（旧写法只给 `run_id` 时自动补 `run/<run_id>`），库侧另有成对与词表约束兜底。

##### 自动触发技能执行（调度切片，2026-12-01，ADR 0006）

- **① 目标**：接台账「剩余」的下一条——自动触发技能执行（此前只能 `POST /api/runs/skills` 显式提交）。触发源先做调度（cron / 固定间隔），事件触发若设计没定义就挂起并写重开条件。
- **② 要求**：同一 (技能, 版本, 锁定参数 hash, 触发窗口) 只能入队一次（重复 tick / 重启 / 多副本靠幂等键，不靠进程内变量）；自动任务走保留低优先级车道，不抢显式提交；失败告警且不静默重试到爆；判据覆盖三 tick 一次、重启后仍不重复、显式不受影响、车道深度分开；破坏验证把键改成随机/时间戳必须红。另补：证据写失败要能查出来（至少一条告警）。
- **③ 落点**：`internal/queue/skillschedule.go`（`SkillSchedule` / `SkillScheduler` / 窗口 + 摘要键）、`skilljob.go`（`trigger_kind` / `priority` / 车道校验 / `SkillQueueDepth` / `evidence_not_stored` 告警）、`skilljob_memory.go`（分车道排序与深度）、`internal/pgstore/skilljobs.go`（列 / 领取顺序 / 深度）、`internal/queue/ddl.go`（守卫式加列 + CHECK + 分车道领取索引）、`cmd/orchestrationservice/main.go`（`-skill-schedule-file` / `-skill-schedule-tick` / `-skill-schedule-max-pending`，启动期校验 + fail-closed）、文档（ADR 0006 / ADR 索引 / db-schema / api-schema / dataflow / ARCHITECTURE / TASKS / 归档）。
- **④ 设计口径**：窗口 = `now.UTC().Truncate(interval)`；幂等键 = `sha256(技能|版本|锁定参数 hash|窗口起点)`（不含配置名：同一元组按窗口排他；摘要避免超 `MaxIdempotencyKeyLen=128`），落在既有 `skill_jobs_idempotency_key_uidx`；`trigger_kind=schedule` + `priority=-1<<20`（与影子车道同先例），领取 `priority DESC → created_at ASC → id ASC`；`QueueDepth` 分车道计数，调度车道到 `MaxScheduledPending`（默认 1）跳过本轮并记日志；入队失败 / 同键口径冲突发 `schedule_enqueue_failed` 告警。**事件触发挂起**：v2 设计没有事件源 / 事件身份 / 去重窗口，重开条件写进 ADR 0006。
- **⑤ 判据实跑**（真库 `postgres://…:5432/tellurion_orchestration_test`）：
  - `go test ./internal/queue -run "TestSkillScheduler|TestSkillHostEvidenceWriteFailureIsAlarmed|TestSkillJobInputLaneValidation|TestSkillScheduleValidation" -count=1 -v` → `TestSkillSchedulerDeduplicatesWithinWindow`（三 tick → 1/0/0；新实例同窗口 → 0；窗口前进 → 1）、`TestSkillSchedulerKeepsExplicitLaneAhead`（深度 explicit 1 / scheduled 1；显式行先被领）、`TestSkillSchedulerStopsAtScheduledLaneCap`（第二窗口 0，深度保持 1）、`TestSkillSchedulerAlarmsOnKeyConflict`（`schedule_enqueue_failed` 告警）、`TestSkillScheduleValidationFailsClosed`、`TestSkillJobInputLaneValidation`、`TestSkillHostEvidenceWriteFailureIsAlarmed`（行仍 completed、`evidence_not_stored` 告警、RunOnce 返错）全 `PASS`，`ok`。
  - `ORCHESTRATION_TEST_DSN=… go test ./internal/pgstore -run TestPGSkillScheduler -count=1 -v` → `TestPGSkillSchedulerDedupesAcrossInstances` `PASS`（每次 tick 都是新调度器实例：同窗口仍只一行；显式优先领取）。
  - `go test ./internal/httpapi -run TestGetSkillEvidenceHTTP` → `PASS`（显式提交行 `trigger_kind=explicit` / `priority=0`）。
  - 全量：`go test ./... -count=1`（真库）→ 全部 `ok`。
- **⑥ 破坏验证**（临时副本 `%TEMP%\orch-break-verify-schedule`，已删除）：把幂等键里的窗口改成 `time.Now().UnixNano()`（模拟「随机/时间戳」）⇒ `TestSkillSchedulerDeduplicatesWithinWindow` 红：`repeat tick 1 enqueued 1, want 0 (same window)`；还原后 `ok`。
- **⑦ 行为边界**：固定间隔没有日历语义（做不到「收盘后」）；不补跑错过的窗口（避免把停机翻译成补跑一堆回测）；多副本都 tick，靠唯一索引去重（多出的一次是读回既有行）；调度器不领活、不看结果，执行 / 重试 / 告警仍归 `SkillHost`。证据写失败：行已 completed，补发 `evidence_not_stored` 告警并上抛错误——「证据没写进去」不再静默消失，但也不把行退回 running。

##### 收口（2026-12-04，`I-V40.P3` ✅）

- **① 收口判据（真跑，命令与输出照抄）**：
  - `go test ./internal/queue -run 'TestSkillExecution|TestSkillHostWritesMergedEvidence|TestSkillScheduler' -count=1 -v` → `TestSkillExecution` 四子用例（`success_keeps_locked_params_verbatim` / `retryable_failure_returns_to_pending_then_succeeds` / `attempts_exhausted_fails_and_alarms` / `non_retryable_400_fails_immediately_with_code`）全 `PASS`；`TestSkillHostWritesMergedEvidence` `PASS`；`TestSkillSchedulerDeduplicatesWithinWindow` / `TestSkillSchedulerKeepsExplicitLaneAhead` / `TestSkillSchedulerStopsAtScheduledLaneCap` / `TestSkillSchedulerAlarmsOnKeyConflict` 全 `PASS`；`ok tellurion-orchestration/internal/queue 0.095s`。
  - `go test ./internal/queue -run 'TestSkill|TestReapExpiredSkillJobs|TestSkillJobInputLaneValidation|TestSkillScheduleValidation|EvidenceSubject' -count=1` → `ok`。
  - `go test ./internal/coreskill -run TestHostRetryCreatesSingleCoreRun -count=1 -v` → `PASS`（日志 `skill host: job … completed from a core replay (run core-run-1)`；假 core 两次同键，只建 1 个 run），`ok`。
  - `go test ./internal/httpapi -run 'TestSubmitSkillHTTP|TestGetSkillHTTP|TestGetSkillEvidenceHTTP' -count=1 -v` → 202 / 200 / 400 / 409 与读面 / 404 全 `PASS`，`ok`。
  - `ORCHESTRATION_TEST_DSN=postgres://postgres:postgres@127.0.0.1:5432/tellurion_orchestration_test?sslmode=disable go test ./internal/pgstore -run TestPGSkill -count=1 -v` → `TestPGSkillJobsLifecycle` / `TestPGSkillJobsIdempotency` / `TestPGSkillJobsRetryAndExhaustion` / `TestPGSkillJobsNonRetryableFailure` / `TestPGSkillJobsReapExpired` / `TestPGSkillJobsKeepsOtherLaneInvisible` / `TestPGSkillSchedulerDedupesAcrossInstances` 全 `PASS`，`ok … 1.200s`（真库，无 skip）。
  - `go build ./... && go vet ./... && go test ./... -count=1`（同一 DSN）→ 全仓 `ok`：`cmd/orchestrationservice` 与 `internal/{corelock,coreskill,correlation,httpapi,parents,pgstore,plan,queue,replay}` 全绿。
- **② 结论**：判据全绿，**未发现真缺口**；本单不改代码，`internal/queue/evidence.go` 的 `I-V43.P5` B3 未触碰。
- **③ 破坏验证**（临时副本 `%TEMP%\orch-break-verify-skill-closeout`，非共享工作树，已删除）：
  - `internal/queue/skilljob_memory.go` 的 `RetrySkill` 耗尽分支改成 `if false && row.Attempts >= row.MaxAttempts`（模拟「重试到预算也不落 failed」）⇒ `TestSkillExecution/attempts_exhausted_fails_and_alarms` 红：`status/failure_kind = pending/, want failed/attempts_exhausted`；还原后同命令 `ok`。
  - `internal/queue/skilljob.go` 的 `RunOnce` 把耗尽告警改成 `return true, nil`（模拟「耗尽不告警」）⇒ 同一子用例红：`alarm events = 0, want 1`；还原后同命令 `ok`。
- **④ 台账处置**：活跃层 `docs/TASKS.md` 只留「自 `ORCH-V2-P2D-SKILL-EXEC` 拆出的后续另立单」三条（事件触发 ⏸ 重开条件 / `I-V43.P2` / core 同步腿幂等落库）；`docs/ARCHITECTURE.md` §10 的「`E-V40-3` 宿主腿当前 ⏸」改为已落。
