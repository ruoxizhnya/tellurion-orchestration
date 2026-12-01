# TASKS 归档 — 2026-12

> **本文件收 2026-12 收口的任务原文、施工记录、验收输出与破坏验证。** 活跃层（[`../TASKS.md`](../TASKS.md)）只装未做的事。
> 检索：`grep -n "<任务ID或commit>" docs/archive/tasks-archive-2026-12.md`。

## 检索索引

| ID | 标题 | 收口日期 | commit | 证据 |
|---|---|---|---|---|
| `ORCH-V2-P1D-GRID-BUDGET` | 网格搜索预算硬闸 + 结果复用（`I-V24.P6`） | 2026-12-01 | 见下表「施工记录」 | `go test ./internal/plan -run TestPlateauBudget -v`；[ADR 0003](../adr/0003-grid-budget-and-result-reuse.md) |
| `ORCH-V2-P2B-SHADOW-JOB` | 影子任务的车道隔离 + 证据（`I-V25.P4`） | 2026-12-01 | 见下表「施工记录」 | `go test ./internal/queue -run TestShadowJob -v`；[ADR 0004](../adr/0004-shadow-lane-isolation.md) |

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
