---
status: active
last-verified: 2026-12-07
verified-by: 2026-12-07 `ORCH-V3-M0-EXIT4-LEGACY-UNFROZEN-MARK`（新增 §10：旧读面 registration 标记的流向与失败表，按 `internal/research/registration.go` / `internal/httpapi/registration.go` 复核）；同日 `ORCH-V3-M0-C3-REAL-REPLAY`（新增 §9.1：OOS 证据生产与三态结论的流向、失败表与「重试不重新执行」口径；按 `internal/research/oos.go` / `internal/httpapi/research.go` 与真栈实跑复核）；同日 `ORCH-V3-M0-C1-OWNER-INTEGRATION`（§9：登记对拍 + replay 票池解析的流向与失败表；按 `internal/research` / `internal/httpapi` / `cmd/orchestrationservice` 的实际代码复核）；此前：代码-文档对齐审计（2026-11-11：`run_artifacts` 生产者已接线、三 hash 端到端成立；advisory lock / SKIP LOCKED / 三值汇总按代码复核）；施工 ⑪（X5c worker 打活面 + 父汇总真实写回：子 run 上报终态即重算 `parent_jobs`；`cancelled` 按 failed 计入）
---

# Dataflow — tellurion-orchestration

> 目的：把「数据从哪来、在谁手里变形、到哪去」写死。**任何跨仓数据交换都必须能在本图上找到一条边**；找不到 = 这段代码在偷偷建第二条路。

## 1. 主链路

```
ui / agent / CI
      │  POST /api/runs/jobs（幂等键）
      ↓
tellurion-orchestration ── 写 run.*（队列 / 批次 / 报告 / 三 hash / worker）
      │  派活（port 或 HTTP，取决于部署形态）
      ↓
   内核路由（RunSpec.Kernel：空 = go；未注册 fail-closed，不回退）
      ├─ go 内核：core 引擎（进程内 · 逐 bar）
      └─ NT 侧车：NautilusTrader（独立进程，HTTP /v1/backtest）
        ── 产出结果 ──►  run 结果坐标（三 hash）
      ↑
   worker 池（drain / 心跳）
```

> **双内核**：派活按 `RunSpec.Kernel`（`BacktestRequest.Kernel`，空 = 默认 `go`，默认值不回填）经注册表路由——`go` 内核即 core 引擎（进程内逐 bar），NT 侧车是独立进程的 NautilusTrader 内核，派活走 HTTP `/v1/backtest`；未注册内核 fail-closed 拒绝，**不静默回退 go**。
> 内核接口面见 `tellurion:docs/design/qt-decoupling/kernel-interface-map.md`，双内核模型见 `tellurion:docs/design/qt-decoupling/backtest-extraction.md`。

## 2. 关键时序

**启动装配（施工 ③ 已落）**

0. `cmd/orchestrationservice`：`-dsn` / `ORCHESTRATION_DSN`（两者都空即**拒绝启动**，不退回内存队列）→ `pgstore.Migrate()` 按序幂等执行 `queue.Migrations()` → **迁移成功后**才监听（`127.0.0.1:8088`）→ 周期任务按 `-reap-interval` 调 `ReapExpired`。半套表开始领活比启动失败难查得多。**worker 打活面（施工 ⑪）**默认开启，租约由 `-worker-lease`（默认 60s）决定；装配期断言队列实现 `KernelAwareJobQueue` + `ParentChildLister`，缺一即拒绝启动。

**提交 / 执行**

1. `POST /api/runs/jobs` → 校验 `idempotency_key` + RunSpec（market→kernel 在**入队前**解析）→ 算 `request_hash` → 写 `run.backtest_jobs(status=pending)` → 返回 `job_id`。同键同 hash = 原 job（200），同键不同 hash = 409。
2. worker 注册后领取：`POST /api/runs/workers`（幂等，`kernels: []` 归一成 NULL）→ `POST /api/runs/workers/{id}/claim` 原子 `pending → running` + `worker_id` + `lease_until`（PG 实现用 `FOR UPDATE SKIP LOCKED`，领取顺序 `priority DESC → created_at ASC → id ASC`，与内存实现的 tie-break 同形；施工 ③ 已落）；**worker 只执行响应里带回的 `run_spec`**，不从扁平列重建请求。无活 → 200 `{"job":null}`；未注册 → 404 `worker_not_found`；`draining` / `offline` → 409 `worker_draining`。
   - **内核匹配（施工 ④ 落接口，施工 ⑪ 有生产消费方）**：`Claim` 仍不按内核过滤（§9.2 冻结面，加了就是 MAJOR）；过滤走**可选**接口 `KernelAwareJobQueue.ClaimByKernel`——它读 worker **在注册表里声明的** `kernels`，只领生效内核匹配的行；未注册、注册表未装配、或声明为空 ⇒ 不过滤（与「没登记不等于在 drain」同形）。行的生效内核：**只有 JSON 字符串才算内核**，缺键 / null / 数字 / 顶层非对象 / 空串一律按默认 `go`；两侧同口径的钉子是套件里 `ClaimByKernelReadsOnlyStringKernels`。**声明了 kernels 但队列不支持过滤 ⇒ 503 `kernel_filter_unavailable`**（不静默退回不过滤）。消费方是 core 的 `cmd/worker`（本仓零 import core，见 `tellurion:cmd/worker`）。
3. 执行期心跳续租：worker 每 `-heartbeat` 调 `POST /api/runs/workers/{id}/heartbeat`（存活证明）+ `POST /api/runs/jobs/{id}/lease`（续租），并顺带读 `GET /api/runs/jobs/{id}` 的 `cancel_requested`。租约丢失 → 409 `lease_lost`，worker 立即停止、**不写结果**。引擎在**日循环之前**写输入身份（interim：core `quant.run_provenance`；O1：`run.run_artifacts`）。**读写面均已落**：`run_artifacts` 的写入端口 `queue.ArtifactStore.SaveArtifact`（内存 + PG 两个实现）与 `/provenance` 读路径就位（施工 ⑨），写入方是 `POST /api/runs/jobs/{id}/artifacts`（`SVC-ORCH-G2`）；worker 侧 2026-11-10 以真 run 写入三 hash（`QT-44` 取证）。
4. 终态写一次：`POST /api/runs/jobs/{id}/result`（`status=completed` + `result_status ∈ {completed, invalid}` + 非空 `result_uri`，或 `status=failed` + `error`）。`result_status` 是 K9 三值，和队列 `status` 是**两轴**（`ARCHITECTURE.md` §9.1 F8）；终态的每一行必须符合 §9.5 的**两轴映射表**（`invalid` → `status=completed` + `result_status=invalid`，`error` 为空；failed 时按是否产出 ResultSpec 传 `failed` 或空串）。
5. `GET /api/runs/jobs/{id}` 查生命周期 + 结果结论；`GET /api/runs/{id}/provenance`（**施工 ⑨ 已落**）是 `run_artifacts ⋈ backtest_jobs`，`result_status` **只从 `backtest_jobs` 取**——`run_artifacts` 无 status 列，不存在第二个判据。响应是独立 DTO（15 字段），不扩 `BacktestResponse`。三态错误：非终态 → 409 `provenance_not_ready`；终态 `failed` / `cancelled` 无行 → 404 `provenance_not_found`；`completed` / `invalid` 无行 → 500 `provenance_missing`（数据完整性破坏，不是 normal path）。
   - 路由口径：`GET /api/runs/{id}/provenance` 与 `GET /api/runs/parents/{id}` 在 Go 1.22 ServeMux 里**互不更具体**，注册期 panic。落地方式是 catch-all `GET /api/runs/{rest...}` 后手工切 `/provenance` 后缀；jobs / parents 两条更具体的路由仍优先（钉子 `TestProvenance_CatchAllDoesNotStealOtherRoutes`）。

**取消 / 回收 / 升级**

6. `DELETE /api/runs/jobs/{id}`：`pending` → 直接 `cancelled`（保留行）；`running` → `cancelling` + `cancel_requested=true`；worker 看到后中止、`POST /api/runs/jobs/{id}/cancel-ack` → `cancelled`。跨进程取消靠 DB，不靠内存 map。两条出口（DELETE 与 cancel-ack）都会触发父汇总重算：`cancelled` 是终态但不是 K9 结论，按 `failed` 计入父汇总（否则父记录永远停在 `running`——子 run 不会再上报）。
7. `ReapExpired`（由 `cmd` 的周期任务按 `-reap-interval` 调用）两类迁移：**① `running`** 租约过期 → `pending` 且 `attempts+1`；超过 `max_attempts` → `failed`（`attempts_exhausted`）。被回收的 worker 即使后来跑完，也因 `ErrLeaseLost` 写不进终态（fencing，PG 与内存两侧同形，实测腿 `ExpiredLeaseFencesTheOldOwner`）。**② `cancelling`**（施工 ④，R8 裁决落地）租约过期 → `cancelled`，**不**计 attempts——owner 消失后 `AckCancel` 永远等不到，这行的唯一出口就是这里；`worker_id` 保留作审计。两侧同跑的钉子 `ReapLandsOrphanedCancellingRow`。
8. 滚动升级：`POST /api/runs/workers/{id}/drain` → `active → draining` → 不再领新活 → 跑完手上的 → 心跳停 → **心跳超时 → `offline`**（施工 ⑤，`WorkerReaper.ReapOffline`，由 `cmd` 的周期任务与租约回收同轮调用；`draining` 也在回收范围内）。`offline` 是**推断**而非运维意图：未请求过 drain 的 worker 可被心跳 / 重注册拉回 `active`（重注册同时刷新心跳）；请求过 drain 的不复活。`offline` 之后 `Claim` / `ClaimByKernel` 都不再派活（同一个 active 门）。

**批量 / 前向**

9. `POST /api/runs/parents`（**施工 ⑧ 已落**；`kind = batch / walkforward`）→ 展开子 run + 父记录 `running`（每个子 run 一行 `backtest_jobs`，各自 provenance）；父报告只汇总计数与排序，不复制每个结果的内容。身份 = `plan_hash`：同计划（换幂等键也算）返回同一父 id（200 replay），同键换计划 → 409。
   - 请求形状：batch 传 `{base_run_spec, grid}`；walkforward 传 `{base_run_spec, windows, trading_days}`——**交易日历由调用方传入**（本仓不自造日历），缺 / 非法日期在 HTTP 层就 400 并点名 `walkforward.trading_days[i]`。
   - **规划已落（施工 ⑥，X5b）**：`internal/plan.ExpandBatch`（网格笛卡尔积，网格值浅合并进 `strategy_params`）、`internal/plan.ExpandWalkForward`（只生成完整窗口；train/test 只替换 `start_date` / `end_date`，其余 RunSpec 字段原样保留）。
   - **父记录已落（施工 ⑦，裁-13）**：`internal/parents` 把展开结果折成 `plan_canonical` / `plan_hash`，提交即写 `run.parent_jobs`（`kind` + `total` + `running`）；**身份 = `plan_hash`**（施工 ⑧ 收紧）：同计划（换幂等键也算）→ 原行，同键不同计划 → 409。子 run 关系 = `backtest_jobs.parent_job_id`。
   - **子 run 已入队（施工 ⑩）**：`internal/parents` 在父行落库后逐条 `JobQueue.Enqueue`，写 `parent_job_id`（这一列的唯一写入方）。幂等键 = `parent:<parent_job_id>:<child_index>`（stable；改规则 = MAJOR）；同一份计划重放（哪怕换幂等键）派生出同一批键，因此「父行已写、子 run 没入完」可以靠重放同一 POST 幂等补齐，不需要跨两张表的事务。子 run 的 `created_at` 按计划序号递增 1µs，保证 `children[]` 的顺序与计划一致（排序键是 `created_at` → `id`）。
10. 子 run 的 `result_status` 逐条可见：`completed` 才进排名 / 聚合；`invalid` / `failed` 显式计数，不静默丢弃。所有窗口失败 → 父 `failed`，不是"成功的空报告"。`GET /api/runs/parents/{id}` 返回三值计数 + `children[]`（每行 `status` 与 K9 `result_status`，`ParentChildLister` 按 `parent_job_id` 读取；**施工 ⑩ 起 `children[]` 就是提交时入队的那批子 run**，逐子带三 hash——`run_spec_hash` 恒有（来自 job 行的 `request_hash`），`dataset_snapshot_hash` / `artifact_hash` 仅在有 `run_artifacts` 行时出现，缺失不制造第二个完整性判据）；父状态不塌缩：`pending > 0` ⇒ `running`，任一子 `failed` ⇒ `failed`，`invalid` 不拖成 `failed`。
   - **汇总已落（施工 ⑥；施工 ⑦ 接上落库；施工 ⑪ 接上真实写回）**：`AggregateBatch`（必须传计划总数 `plannedTotal`，与逐条回报数不符即拒——漏报不会被当成完成；只对 `completed` 且给出有限 score 的子 run 排名，同分按 `run_id` 升序；`invalid` / `failed` 保留但 `rank=0`）与 `AggregateWalkForward`（单段失败 = 整窗失败；缺段 / 缺窗算 pending）。父状态三条：还有未回报 → `running`；任一 `failed` → `failed`；否则 `completed`（`invalid` 不拖成 `failed`）。评分由执行侧给，本仓不解析结果内容。`internal/parents.ApplyBatchSummary` / `ApplyWalkForwardSummary` 把同一份汇总写回 `parent_jobs` 的三值计数与 `status`（终态同时写 `completed_at`）。
   - **真实写回入口 = 子 run 上报（施工 ⑪）**：`POST /jobs/{id}/result` 与 `cancel-ack` 写完成功后调用 `internal/parents.SyncSummary`——它按 `ParentChildLister` 读回全部子 run，用同一套 `Aggregate*` 重算并写回；已终态且计数 / 明细未变的父记录不重写（重复上报不刷新 `completed_at`）。walkforward 的「子 run → 窗口 / 段」映射取自 `plan_canonical`（提交时冻结的身份），不靠下标猜。父汇总写失败 → 500 `parent_summary_failed`，worker 幂等重放同一上报即可。

## 3. 失败模式（每一处 fail-closed 都要能指名）

| 失败点 | 症状 | 兜底 |
|---|---|---|
| 队列满 | 提交失败 | 429 + `queue_full` + 退避（不丢任务） |
| 幂等键冲突 | 同键不同请求 | 409 `idempotency_conflict`，**不复用**旧 job |
| worker 崩溃 / 心跳停 | 任务卡 `running`；worker 仍显示在线 | 租约过期 → `ReapExpired` 回 `pending`；超次 → `failed`。worker 本身由心跳超时 → `offline`（`ReapOffline`），不再被派新活 |
| 取消跨进程 | 内存 cancel 打不到别人 | `cancel_requested` + `cancelling`，worker 主动确认 |
| 租约丢失后 worker 复活 | 两个 worker 抢写终态 | `ErrLeaseLost` fencing，旧 owner 写不进 |
| worker 声明内核但队列不支持过滤 | 以为按能力派活，实际谁都领 | 503 `kernel_filter_unavailable`（fail-closed）；装配期断言 `KernelAwareJobQueue` |
| 父汇总写回失败 | 子 run 已终态，父记录还停在 running | 500 `parent_summary_failed`；worker 重放同一上报（终态 + 同载荷幂等） |
| 子 run 被取消 | 父记录永远等一个不会再来的回报 | `cancelled` 按 failed 计入父汇总（终态；不新增 K9 第四值） |
| 续租 / 上报时租约已丢 | 旧 owner 覆盖别人的终态 | 409 `lease_lost`；worker 丢弃本次结论，行由 `ReapExpired` 收回重派 |
| 三 hash 缺失（入队时） | — | **不是入队门槛**：入队只校验引用可解析（三 hash 是 run 产物） |
| 三 hash 缺失（终态） | 结果不可追溯 | 终态 `completed` / `invalid` 必须有 `run_artifacts` 行，否则 `provenance_missing` |
| batch / wf 部分失败 | 汇总看起来"完成" | 三值计数逐条可见；父 `status` 不吞子失败；`GET /parents/{id}` 的 `children[]` 给出逐子结论 |
| 同计划重复提交 | 同一批活被提交两次 | 身份 = `plan_hash`（唯一索引 + `EnqueueParent` 先查），返回原父 id（200 replay）；同键换计划 → 409 |
| 父行已写、子 run 入队中途失败 | 父记录 `running`，但子 run 只有一部分 | 重放同一 POST：父按 `plan_hash` 返回原行，子按派生键逐条幂等补齐（`parent:<parent_job_id>:<child_index>`）；不产生重复行。**不**用跨表事务 |
| 编排层重启 | 队列丢 | 状态在 DB，不在内存；租约 + 重试幂等 |
| 结果内容写进 `run` | 边界腐化 | 只存 `result_uri` 指针；结果内容归 core / artifact 服务 |

## 4. 不变量（可被测试钉住的）

1. 每个 job 有且仅有一个终态（`completed` / `failed` / `cancelled`）；进入终态后不可再迁移。
2. 幂等键相同 + `request_hash` 相同 → 同一个 `job_id`；同键不同 hash → 409，绝不复用。
3. 任何 `result_status` 为 `completed` / `invalid` 的 job（队列 `status=completed`）都能通过 `/provenance` 取到三 hash；`failed` / `cancelled` 允许无 provenance（`failed` 若已跑过则可有）。**读写面均已落**（端点 + 三态错误钉住；`SVC-ORCH-G2`）；生产者已接线——worker 经 `POST /api/runs/jobs/{id}/artifacts` 写入三 hash，2026-11-10 真 run 取证（`QT-44`），不变量端到端成立。
4. `drain` 后该 worker 不再接新任务；在途任务跑完（或租约到期被回收）才 `offline`。`offline` 同样不接新任务；未请求过 drain 的 `offline` 可被存活证明（心跳 / 重注册）恢复 `active`，请求过 drain 的不行。
5. `result_status` 只允许 K9 三值；**不存在第四值**；`invalid` 的 `error` 为空、`invalid_reasons` 在结果里。
6. 同一 job 的 `running` 租约在任一时刻只有一个有效 owner；过期 owner 的写入被拒。
7. `run` schema 里没有结果内容（只有指针 + 三 hash）；batch / wf 汇总不复制子结果明细。
8. 父记录（batch / wf）的 `status` 不是 K9：它是生命周期；子 run 的结论只看各自的 `result_status`。
9. 同一 `plan_hash` 只有一个父记录：**同计划（即使换了幂等键）返回同一 `parent_job_id`**；`parent_jobs(plan_hash)` 唯一索引是这条不变量的数据库兜底。
10. 同一 `run_id` 只有一行 `run_artifacts`：同身份重写是**幂等**（返回原行、不刷 `created_at`），身份漂移是**响亮的冲突**（`ErrArtifactConflict`），**不覆盖**。PG 侧靠 `ON CONFLICT (run_id) DO UPDATE … WHERE <13 项身份全等>` 的 0 行受影响兜底（不能写 `DO NOTHING`——那会把冲突读成成功）。
11. 子 run 的幂等键由**父记录 id + 计划序号**派生（`parent:<parent_job_id>:<child_index>`，stable；改规则 = MAJOR）。同一份计划（= 同一个父 id）无论重放多少次都派生出同一批键，因此子 run 不重复、部分失败可续。

## 5. 与契约文档的关系

- 表结构 → `docs/db-schema.md`
- 接口形状 → `docs/api-schema.md`
- 本文件只讲**流向与顺序**，不重复字段定义。

## 6. 网格搜索：预算硬闸与结果复用（`I-V24.P6`，2026-12-01）

```
POST /api/runs/grid {base_run_spec, grid, budget, caliber, idempotency_key}
   │
   ├─① plan.PlanGrid
   │    ├─ 展开网格 → 子 run（完整计划；plan_hash 只由网格决定）
   │    ├─ 逐子查 ReuseIndex.FindReuse（身份 = request_hash × dataset_snapshot_hash × engine_version）
   │    │    ├─ 有命中 → Reused++（不改计划）
   │    │    ├─ 同身份多指纹 → Conflicts++（不复用，入队后留证）
   │    │    └─ 同请求不同口径 → Report.Mismatches（只提示）
   │    └─ required = planned - reused；required > budget ⇒ **422 budget_exceeded，零计划**
   │
   ├─② parents.submit：父行落 `run.parent_jobs` → 逐条入队子 run（`parent:<id>:<index>`）
   ├─③ 命中项：CacheCompleter.CompleteFromCache（从未被领取的 pending 行 → completed + 既有 result_uri）
   │        └─ 落 `kind=reuse` 证据（身份 + 来源 run + 结果指纹；同 kind 同载荷不重复写）
   ├─④ 冲突项：落 `kind=reuse_conflict` 证据（**全部**来源 run + 指纹）
   └─⑤ SyncSummary：命中的格子当场计入父汇总（其余仍 pending）
```

| 失败点 | 症状 | 兜底 |
|---|---|---|
| 超预算 | 提交被拒 | 422 `budget_exceeded` + 判决；**不落父行、不落子 run**（拒绝为止，绝不「先排再报」） |
| 未声明预算 / 未声明口径 | 请求缺硬闸或身份不可证明 | 400 `invalid_params`，报文点名字段 |
| 同身份两个不同 `artifact_hash` | 引擎对同一输入不确定 | 本次**不复用**（该格重算、计入 `required`），全部来源落 `kind=reuse_conflict`；不挑一条当答案 |
| 同请求不同口径 | 声明口径可能写错 | 逐条回 `caliber_mismatches`（声明值 vs 实际值）；不复用。**声明本身无法被 orch 证实**，见 ADR 0003 |
| 队列不支持 `CacheCompleter` / 未装配证据门 | 命中无处收尾、无从留证 | 入队**之前**报错（fail-closed）；不留下「子 run 都落了却收不了尾」的半截状态 |
| `CompleteFromCache` 遇到已被领取的行 | 缓存想覆盖一次在飞的执行 | `ErrInvalidTransition`：只有 attempts=0、无 owner、无 started_at 的 pending 行可收尾 |
| 复用后父汇总滞后 | 父记录看起来一个都没跑完 | 提交路径末尾 `SyncSummary`；命中格子立即计入 `completed` |
| 证据写失败 | 子 run 已收尾但无复用坐标 | 返回 500（报文点名 run id，与 `evidence_not_stored` 同口径）；重放同一请求由「同 kind 同载荷跳过」补齐，不重复留痕 |

## 7. 影子任务：只显式提交，不干扰主任务（`I-V25.P4`，2026-12-01）

```
POST /api/runs/shadow {idempotency_key, run_spec, baseline{run_id, run_spec_hash}}
   │
   ├─① queue.ShadowService.Submit
   │    ├─ 按 baseline.run_id 读 `kind=shadow_spec` 证据（core 用实际生效值产出）
   │    │    └─ 缺证据 ⇒ ErrInvalidInput（点名基线 run + kind；不收调用方自报 hash）
   │    ├─ 校验坐标（候选 run_spec / 基线 run 身份 / 幂等键）
   │    ├─ Enqueue(priority=ShadowPriority, parent_job_id="", key="shadow:<key>")
   │    │    └─ 影子车道满 ⇒ ErrShadowLaneFull（**不占**主车道深度）
   │    └─ 落 `kind=shadow` 证据（candidate_run_id + baseline_run_id + baseline_run_spec_hash + shadow_spec_hash[搬运]）
   │
   └─② 之后走普通领取：Claim 按 priority DESC ⇒ 主车道还有 pending 时影子不会被领
```

| 失败点 | 症状 | 兜底 |
|---|---|---|
| 坐标不全 | 对照无法成立 | 400 `invalid_params`（缺哪项点哪项） |
| 影子车道满 | 影子排不进去 | 429 `shadow_lane_full`；**主任务不受影响**，退避后重试 |
| 主车道满 | 主任务排不进去 | 主车道深度不含影子 ⇒ 影子排队**不会**让主任务撞 `ErrQueueFull` |
| 影子上还挂着父 | 会混进父汇总（结果被污染） | `ShadowService` 检测到 `parent_job_id` 非空即报错（队列不许替调用方塞父） |
| 同键重放 | 重复留痕 | 幂等键回同一行；证据按「同 kind 同载荷」跳过 |
| 证据写失败 | 影子已入队但无对照坐标 | 原样上抛 500；重放补齐 |
| 影子跑失败 | 与主任务一样 | `max_attempts` 重试，耗尽后 `failed` + `error_message`（`attempts_exhausted` 文案），可经 `GET /api/runs/jobs/{id}` 查到——本仓无告警通道，可查即「告警面」 |

## 8. 技能宿主执行：独立车道 + 原字节下发（`I-V40.P3`，2026-12-01）

**自动触发（ADR 0006）**：`-skill-schedule-file` 配置若干条调度项；调度器每个 tick 对每条配置算
`窗口 = now.UTC().Truncate(interval)`，幂等键 = `sha256(技能|版本|锁定参数 hash|窗口起点)`（不含配置名：同一元组按窗口排他），以
`trigger_kind=schedule`、`priority=-1<<20` 调 `EnqueueSkill`。同一窗口重复 tick / 重启 / 多副本都撞在
`skill_jobs.idempotency_key` 唯一索引上 ⇒ 只有一行。领取顺序 `priority DESC` ⇒ 显式提交永远先于自动任务；
`QueueDepth` 分车道计数，调度车道到 `MaxScheduledPending` 就跳过本轮（日志含窗口与深度）。

```
POST /api/runs/skills {skill_name, skill_version, locked_params, backtest, idempotency_key}
   │
   ├─① 鉴权闸放行（service 角色 + 限流）→ 取调用方身份落 submitted_by
   │
   ├─② queue.SkillJobStore.EnqueueSkill
   │    ├─ 只判「locked_params / backtest 是 JSON 对象」（键的语义归 core）
   │    ├─ locked_params 原字节入 locked_params_raw（TEXT）+ canonical hash
   │    └─ 同键同载荷 → 原行（200）；同键换参数 → ErrIdempotencyConflict（409）
   │
   ├─③ 宿主 loop（仅 CORE_BACKTEST_URL 非空时启动，默认 1s 一轮）
   │    ├─ ClaimSkill（FOR UPDATE SKIP LOCKED；外部 JobQueue.Claim 看不见这行）
   │    ├─ coreskill.Execute：{"locked_params":<原字节>,<backtest 去前导 '{'>}
   │    │    ├─ 头 Idempotency-Key: skill-job:<job_id>（重试之间恒定）
   │    │    └─ POST {CORE_BACKTEST_URL}/api/backtest（core 侧再过自己的锁定闸门）
   │    └─ 分类写回：
   │         ├─ 2xx + id → completed（result_status 取 core 的 status）+ core_run_id
   │         │    └─ 再写一条 run_evidence（kind=skill，主体 skill_job:<job_id>，七项坐标；
   │         │       读面 GET /api/runs/skills/{id}/evidence，与回测证据同表同语义）
   │         ├─ 传输层 / 408 / 429 / 5xx → attempts+1；回 pending 或 failed(attempts_exhausted)+告警
   │         └─ 其余 4xx → failed(non_retryable) + 对端 code 原样保留 + 告警
   │
   └─④ 周期回收：租约过期的 running 行 → 回 pending（attempts+1）或 failed(attempts_exhausted)
```

| 失败点 | 症状 | 兜底 |
|---|---|---|
| 锁定参数不是对象 | 连「原字节下发」都做不到 | 400 `invalid_params`（入队即拒） |
| 锁定参数缺键 / 未知键 | 只有 core 知道答案 | 放行入队；core 回 400（`params_unlocked` / `locked_params_invalid`）⇒ 行落 `failed` + 原码 |
| 锁定值被改过 | core 判 `locked_params_drift` | 同上：不重试、不覆盖码（重试一百次也还是同一个结论） |
| 对端不可达 / 5xx | 可能是瞬时故障 | 按 `max_attempts` 重试（回 pending），耗尽后 `failed` + 告警 |
| 宿主进程崩溃 | 行卡在 running | 租约到期后回收：回 pending（budget-1）或 failed |
| 2xx 却无 `id` | 结论无法挂到任何 core run | `failed` + `core_response_invalid`（**不重试**：重试可能再造一个 core run） |
| 未配置 `CORE_BACKTEST_URL` | 没人执行 | 两条路由都不注册（404）+ 不起宿主；回收跳过 |
| 证据写失败（收尾后） | 行已 completed 但 `run_evidence` 少一条 | 行先落终态、证据后写；写失败原样上抛给宿主 loop 记日志 **并发 `evidence_not_stored` 告警**——不让已跑完的行回 running（重跑会重复建 run 的风险更大），但证据缺失必须能查出来 |
| 调度重复 tick / 重启 / 多副本 | 同一窗口排了多次 | 幂等键含窗口起点 + 唯一索引：只有一行；重复 tick 读回既有行（ADR 0006） |
| 调度配置漂移 / 同键换口径 | 同窗口键被另一份回测请求占用 | `EnqueueSkill` 回 `ErrIdempotencyConflict` ⇒ 调度器发 `schedule_enqueue_failed` 告警、tick 返错 |
| 宿主停摆 + 调度车道堆积 | 自动任务越排越多 | `MaxScheduledPending`（默认 1）到上限即跳过本轮并记日志（含窗口与深度）；主车道不受影响 |
| 重试导致 core 重复建 run | 已消除（2026-12-01） | `Idempotency-Key: skill-job:<job_id>` + core 的幂等入口：第二次是重放（`Idempotent-Replay: true`）。残余只在 core **同步腿内存表**跨重启时（ADR 0005「代价」） |

## 9. 协议化研究：登记对拍 → replay 解析票池（C1，2026-12-07）

> 形状归 `tellurion-contracts/research v0.26.1`；接口与错误码见 [`api-schema.md`](api-schema.md) §9。本节只讲**流向与顺序**。

```
POST /api/research/specs            POST /api/research/protocols
   │  重算 content_hash 比对            │  创建即冻结 + refs 逐个对拍
   │                                    ├─ universe_ref → data   GET /internal/research/universes/{id}/{version}
   │                                    └─ label_ref    → analytics GET /internal/research/labels/{id}/{version}
   │                                          （owner 回 universe_id / label_id；hash 不符 409）
   ↓
POST /api/research/protocols/{id}/{version}/replay {idempotency_key, definition_hash, trial_id?}
   │
   ├─⓪ 定义身份闸：`definition_hash` 必填且 64 位小写 hex（空 ⇒ 400 definition_hash_required；坏 hex ⇒ 400 definition_hash_invalid）
   │    （本仓只记账，不重算——算法归 strategy；同 (protocol_hash, trial_id) 换定义 ⇒ 409 strategy_definition_mismatch）
   ├─① 幂等查重（已有 attempt → 200 原坐标，不重新解析、不重复提交；同键换定义 ⇒ 409）
   ├─② 预算闸（按 attempt 计；超限 409 trial_budget_exhausted）
   ├─③ 日历：GET {DATA_URL}/api/v1/trading/calendar（空 / 非 2xx / 形状不符 ⇒ 503）
   ├─④ 票池解析：POST {DATA_URL}/internal/research/universes/{id}/{version}/resolve {"as_of": base_run_spec.start_date}
   │    ├─ 研究旗标闸：pit_eligible=false ∧ not_asserted ∧ retrospective_replay ∧ research_only
   │    │    （任一漂移 ⇒ 409 universe_not_research_only；**不走 ResolveUniverse 显式符号路径**）
   │    ├─ 完整性闸：status=ok ∧ unavailable_count=0 ∧ 成员非空（否则 409 universe_unavailable，缺上市数据不默认放行）
   │    └─ 身份闸：id / version / as_of / content_hash 与冻结协议一致（漂移 404 / 409）
   ├─⑤ 成员注入：解析出的符号（字典序）写进下发 base RunSpec 的 `stock_pool`
   └─⑥ 提交 walk-forward 父作业 → 追加 attempt 行（带 `definition_hash`；①–⑤ 任一失败 ⇒ 返回错误且**不落 attempt**）
```

| 失败点 | 症状 | 兜底 |
|---|---|---|
| owner 端点未配置（`DATA_URL` / `ANALYTICS_URL` 空） | 登记时不声称已对拍；replay 拿不到票池 | 登记只做形状校验（显式「未装配」）；**replay 恒 503 `universe_resolver_unavailable`**（解析是硬前置，跳过等于拿不知道有什么票的票池去跑样本外） |
| owner 传输失败 / 非 2xx / 载荷不是引用形状 | 读不到 ≠ 不存在 | 登记 404 `ref_not_found`、解析 503：fail-closed，不放行未核实的引用 |
| owner 回的身份与请求不符 | 「最新版本」式隐式解析 | 404 `ref_not_found`，不许拿别的身份顶替 |
| `content_hash` 不符 | 引用指向另一个内容 | 409 `ref_hash_mismatch`（登记与解析两处同判据） |
| 缺上市数据 / 成员为空 / `status=incomplete` | 票池不完整 | 409 `universe_unavailable`；**不默认放行**、不猜成员 |
| 研究旗标漂移（`pit_eligible=true` 等） | 走的是 PIT 声称路径而非研究回溯 | 409 `universe_not_research_only` |
| 日历读不到 | 窗口切分没有真实交易日 | 503 `calendar_unavailable`；空日历按不可用处理，不降级成自然日 |
| 提交前任一依赖失败 | 环境故障被算进预算 | 不落 attempt、不占 trial 预算 |
| `definition_hash` 缺失 / 坏 hex | 绑定身份不成立，无法回答「用了哪份策略定义」 | 400 `definition_hash_required` / `definition_hash_invalid`（查主账之前拒，不落行） |
| 同 (protocol_hash, trial_id) 换 `definition_hash` | 换了策略定义 = 换了实验 | 409 `strategy_definition_mismatch`；旧行不被覆盖，**不**当重试 |
| 读回 `definition_hash IS NULL`（M0 遗留） | 历史行没有定义身份 | `binding_state=unbound_legacy`（`source=legacy_row`）；**永不**升级成 verified |
| 解析器未装配 / 与行内不一致 | 「请求自带 hash」只是记账，不是验证 | 未装配 ⇒ `unverified`（`reason=no definition resolver wired`）；不一致 ⇒ 409；**绝不伪造 verified** |

**Batch / Event 同版本（T6，2026-12-07）**：唯一 accessor = `research.Service.DefinitionBinding`（读 trial 行 + 可选解析器比对）。Batch 侧（replay 的读回）与 Event 侧的进程内入口 `EventBinding` **都只调它**，不各自查库、不各自算 hash。`event_kernel` 在 core **已注册**（K3，2026-12-09；K2 六组对拍已过，只支持 `weight_replay` + signals），但 **K3 权威切换未完成**：产物只作 reference；`research.EventKernelAvailable()` 与 `Registration.EventKernel` 仍恒 false（registered ≠ available），读面必须报 `registered_not_authoritative`，不得写成 present/pass。真栈事件权威归 `CORE-V3-K3-AUTHORITY-SWITCH`／ADR-044 K3–K4。

### 9.1 OOS 证据生产与三态结论（C3，2026-12-07）

```
POST /api/research/trials/{trial_id}/oos-evidence      ← 无入参（传字段即 400）
   │
   ├─① 取该 trial **最新 attempt** 的 parent_job_id（空 ⇒ 409 replay_not_ready）
   ├─② 父记录读回 + 窗锁复判：oos_status=locked ∧ oos_valid（否则 409 window_lock_incomplete）
   ├─③ 折边界对拍（matchFolds）：core 签发的锁必须覆盖实际跑的折（不覆盖 ⇒ 失败，不放行）
   ├─④ 逐折读 core 报告取四指标；overall_pass 取 core metrics 响应
   │    （core 不可达 503 core_unavailable / 拒绝 502 core_rejected）
   ├─⑤ subjectRun 取 run.run_artifacts.version_hash（缺 ⇒ 409 version_hash_unavailable）
   └─⑥ 写既有 run.run_evidence(kind=oos)（201 新建 / 200 同载荷幂等，**不建第二证据账**）
   ↓
GET /api/research/trials/{trial_id}
   └─ 三态结论：依赖故障 ⇒ environment_failed（优先）→ 证据缺失/坐标残缺 ⇒ inconclusive
      → 未执行 ⇒ uncovered → 才是 passed / failed（failed 一旦成立不被环境故障改判）
```

| 失败点 | 症状 | 兜底 |
|---|---|---|
| 账本读不到（PG 不可达） | 读面分不清「没证据」与「读不到」 | `environment_failed`（`evidence_ledger_unreachable`），**优先于** inconclusive |
| 父记录读失败 | 结论没有锁可依据 | `environment_failed`（`parent_record_unreachable`） |
| 逐折成交数读不到 | 「没读到」被当成「有成交」 | `inconclusive` / `trade_count_unavailable`；**不得**据此判 passed |
| 样本外成交 = 0 | 窗口里没有任何样本外交易 | `inconclusive` / `no_out_of_sample_trades` |
| 证据行不存在 | trial 还没取证 | `inconclusive` / `oos_evidence_absent` |
| 重试（换幂等键 + 同 trial_id） | 想让 WFA 再跑一遍 | 父作业身份是 `plan_hash`（内容寻址）⇒ 返回**同一** `parent_job_id`、`created:false`；只记新 attempt（计数 +1），**不重新执行** |
| 协议冻结的 `commission_rate` / `slippage_rate` / `seed` | 下发时被 core worker 的 `specEnvelope` 静默丢弃 | 引擎实际成本来自部署配置（`config/analysis-service.yaml` + contracts `fees.DefaultSlippageRate`）；协议**未强制**该口径——如实边界，见 `api-schema.md` §9 |

**真栈实测（2026-12-07，C3 隔离栈，trial `1549b9b5cb4027e24ed612371d43d745`）**：`environment_failed` 取到两条**真实**触发（不是代码分支）——① 停 core 后读结论 ⇒ HTTP 200 + `environment_failed` / `walkforward_result_unreachable`，core 恢复后回到 `failed` / `overall_pass_false`；② 把 `run.run_evidence` 改名（账本读不到、trial 行仍读得到）⇒ HTTP 200 + `environment_failed` / `evidence_ledger_unreachable`，**优先于**已成立的 `failed`，改回后回到 `failed` / `overall_pass_false`（账本 35 行完好）。
**如实边界**：整库不可达（停 PG）时 `GET` 先崩在 trial 行读取 ⇒ HTTP 500 `internal` + `/readyz` 503，**不是** `environment_failed`——上表「账本故障优先」成立的前提是 trial 行读得到、账本读不到。


## 10. 旧读面的 registration 标记（M0 出口 #4，2026-12-07）

```
旧读面请求（GET /api/runs/jobs[/{id}] · /{id}/provenance · /{id}/evidence
            · /{id}/evidence-attempts · /{id}/evidence-pack · /api/runs/parents/{id}）
   │
   ├─① 原有读路径照旧（job ⋈ artifact / evidence / parent），**状态码与旧字段一个不动**
   ├─② 取坐标：run 读面 = (job.id, job.parent_job_id)；父作业读面 = ("", parent_id)
   ├─③ research.Service.Registrations → store 的**可选**能力 CoordinateLookup：
   │      TrialsByCoordinates(run_ids, parent_job_ids)（PG：两条 `= ANY($n)`，一次查询）
   ├─④ 命中（run 轴优先，其次父作业轴）⇒ 取该坐标 **attempt 最大** 的 trial 行
   │      → 读冻结协议取 registration_mode / evidence_eligibility（原值，不猜）
   │      → promotion_eligible = CheckPromotionEligibility(mode, eligibility) == nil
   └─⑤ 未命中 / 判不出来 ⇒ legacy 标记（reason 区分「没注册」与「读不到」）
   ↓
响应体多一个 `registration` 键（additive）
```

| 失败点 | 症状 | 兜底 |
|---|---|---|
| store 未实现 `CoordinateLookup` / research service 未装配 | 判不出「是不是研究对象」 | 保守 `legacy` + `reason=research_ledger_unconfigured`；读面仍 200 |
| 账本读失败（连接 / 扫描） | 同上 | 保守 `legacy` + `reason=research_ledger_unreachable`；**不改状态码**（旧读面必须永久可读） |
| trial 命中但冻结协议读不回 | 取不到注册身份 | 保守 `legacy` + `reason=research_protocol_unreachable` |
| 坐标上确实没有 trial | 旧对象 | `legacy` / `unfrozen` + `reason=no_research_registration`；`evidence_eligibility` 省略 |
| 账本不可达期间读到 research 对象 | **误标成 legacy**（保守方向，不反向洗白） | 如实边界：`reason` 可区分；不做「读不到就当预注册」 |

**不变量**（可被测试钉住）：旧对象的每一条旧读面都带 `registration` 且 `legacy && unfrozen`；
research 对象不被误标；判定失败不改状态码。判据与字段见 `api-schema.md` §10。

## 11. 策略级证据聚合：报告入账 → bundle 读模型（V3 M2 T2，2026-12-07）

```
analytics（差异归因 / 复核报告）
    │  POST /api/runs/jobs/{id}/batch-event-diff|investment-validation|technical-validation
    │  载荷 = report_ref + report_hash + conclusion + definition_hash + completed
    ▼
[定义归属闸] research.AssertReportDefinition
    │  绑定不等 ⇒ 409 strategy_definition_mismatch
    │  查不到 ⇒ 409 definition_unbound；查不了 ⇒ 503 definition_reader_unavailable
    ▼
run.run_evidence（kind = batch_event_diff / investment_validation / technical_validation，只追加）
    │
    ▼
GET /api/evidence-bundles/{definition_hash}
    ├─ research_trials（按 protocol_hash × definition_hash 圈定 trial/run）
    ├─ 逐 run ListEvidence → 每类取 created_at 最新一行 → 三态条目
    ├─ strategy_identity ← DefinitionReader（strategy 定义读面；未装配 ⇒ unavailable）
    └─ trial_counts ← trial 行计数（attempts / 各状态 / amendments）
         ⇒ Bundle{items[7], counts, coverage, unresolved, evidence_id, content_hash}
```

**不变量**：bundle 不落表、不重算；`unavailable` 不降级 `absent`；非协议 run 全类 `unavailable + not_protocol_run`；读面聚合只引用账本行与定义读面，不产生新事实。

## 12. 策略晋级流：报告入账 → 双重复核 → 迁移门禁（V3 M2 T3，2026-12-07）

> 上游：§11 的三类报告证据与 EvidenceBundle（T2）。形状归 `tellurion-contracts/promotion` + `tellurion-contracts/review`；准入判据归本仓 `internal/promotion`（C-1：策略晋级账本归 orchestration）。

**主链路**（8 级阶梯 `draft → research_ready → event_validated → independently_challenged → shadow → forward_paper → champion_candidate → frozen_champion`，只许相邻前进一步 / 回退一步）：

1. **复核录入**（`POST /api/promotions/reviews`）：声明带 `review_id`（内容派生，服务端复算）；服务层按 C-4 判角色分离——同一 `definition_hash` 下同一 reviewer 不得占两个身份（investment reviewer / technical reviewer / approver 三元组），破例必须带**有限期例外**（reason + expires_at，过期即拒），例外事实落 `exception_reason` / `exception_expires_at` 留痕；`agent:` 身份签 `approved` ⇒ 400 `agent_cannot_approve`。同 review_id 同载荷幂等（created=false），换载荷冲突。
2. **迁移申请**（`POST /api/promotions/transitions`）：先判边（非相邻一步 ⇒ 409 `skip_level`）、再判当前态（from ≠ 最新迁移行的 `to` ⇒ 409 `stage_mismatch`；同内容历史行命中 ⇒ 幂等 200）、然后按目标级**逐项点名**准入（缺一即拒 409 `missing_evidence`）。
3. **准入读账本**：bundle 条目只带坐标，结论从 `run.run_evidence` 最新行解——`batch_event_diff` 结论 ∈ {consistent, inconsistent_attributed}；双链报告 approved + 复核账本两链 reviewer 不同人且均 approved（`independently_challenged`）；`shadow_comparison` 载荷 `basis=out_of_sample && complete && metrics_failed=0`；`oos` 载荷 passed + bundle `coverage != unavailable` 且 `unresolved` 为空 + approver approved 且与两链 reviewer 不同人（`champion_candidate` / `frozen_champion` 同判）。
4. **落账**：通过 ⇒ 组装 `promotion.Transition`（`EvidenceID` / `EvidenceHash` = T2 bundle 的派生身份，`EvidenceRefs` = present 类目 ref + 协议坐标，去重升序）→ `ContentHash()` 写 `run.strategy_promotions`；同 transition_hash 重复提交幂等返回既有行。
5. **读面**（`GET /api/promotions/{definition_hash}`）：当前态（最新迁移行的 `to`，无行 = `draft`）+ 全部历史 + 各身份最新复核摘要；未知定义不是 404（`draft` 是真实状态）。

**回退**：不查准入证据，但必须带 actor / reason；`frozen_champion` 回退的 reason 必须含解冻审计坐标（解冻执行归 strategy T4，本仓只留痕）。回退是**新增一行**，历史永久可读。

**fail-closed 点位**：`forward_paper` / `champion_candidate` 的 FP 准入在 FP 控制面未接线或查不到相符 spec 时恒 409 `forward_paper_spec_missing`（fail-closed，见 §13）；`event_validated` 的迁移行 reason 固定写 `event_kernel=registered_not_authoritative`（C-3）；三条路由只在「研究账本 + 证据门 + 晋级账本」齐时注册。

**不变量**：两张账本 append-only、当前态派生不物化、`evidence_id` / `transition_hash` / `review_id` 一律来自 contracts 派生（不建第二本账）；准入缺口逐项点名；agent 不得 approved；分离破例必须有限期且留痕。

## 13. ForwardPaper 生命周期：预注册 → 日循环 → 停止/完成 → 晋级门禁（V3 M2 T7，2026-12-07）

> 上游：§12 的晋级阶梯（FP 是 `forward_paper` / `champion_candidate` 两级的准入判据来源）。形状归 `tellurion-contracts/forwardpaper`（`Spec.Validate` / `ComputeSpecHash` / `RunRecord.Validate`，本仓不复制第二份）；**控制面归 orchestration，日循环 runner 本体归 core（T8 的 `cmd/paperday`）**——本仓只留 runner 端口（`Runner` 接口 + `HTTPRunner` 客户端打 `CORE_PAPER_URL` 的 `POST /api/paper/run-day`，wire 见 api-schema §13）。

**主链路**（五值闭集 `registered → running →(停止条件触发)→ stopped → completed / aborted`；`running → completed` 的 end_date 自然停由 runner 侧处理）：

1. **预注册**（`POST /api/forward-paper/specs`）：spec_hash 由服务端按 contracts `ComputeSpecHash` 复算（调用方自报不一致即 400）；同 `paper_id` 同载荷幂等读回，同 id 换载荷 ⇒ 409 `paper_id_conflict`，同指纹换 id ⇒ 409 `spec_hash_conflict`（库侧主键 + 唯一索引兜底）。spec 一经 registered 不可改——改 = 新 paper_id。
2. **启动**（`POST .../start`）：runner 端口未装配 ⇒ 503 `forward_paper_runner_unwired`（**fail-closed：不启动一个没人执行的 FP**）；未注册 ⇒ 404 `paper_not_found`；CAS `registered→running`（竞争/重复 ⇒ 409 `invalid_transition`）。
3. **逐日**（`POST .../run-day`，body `{trading_day}`）：paper 必须 running（否则 409 `forward_paper_not_running`——**停止只触发一次**）；该日已有行 ⇒ 幂等读回（不重跑、不追加第二行）；否则调 runner 端口取当日行（失败 ⇒ 不落行：「跑失败」与「跑成功但无成交」可区分）→ 落 `run.forward_paper_runs`（`(paper_id, trading_day)` 主键幂等 upsert）。
4. **停止条件评估**（只消费 runner 上报的 `metrics`，**本仓不重算策略指标**）：`max_drawdown` / `tracking_error` / `cost_drift` 比率类「超过阈值」、`data_gap_days` 天数类「达到阈值」；**缺测的指标如实不触发**并在判词里点名；`manual` / `max_calendar_days` 不由控制面评估。任一触发 ⇒ 当日行 `state=stopped`、`error_code=stop_condition`、`error_message` 点名 kind+threshold+实测值，paper CAS `running→stopped`，判词落 `state_reason`。
5. **收尾**：`stopped/running → completed`（`POST .../complete`，actor 必填；`aborted` 不可 complete）；任意非终态 → `aborted`（`POST .../abort`，reason 必填，缺 ⇒ 400 `abort_reason_missing`，原因落 `state_reason` 留痕）；读面 `GET /api/forward-paper/{paper_id}` 返回 spec + 全部日循环行 + 当前态。

**与 Shadow 分开**：FP 不读也不写影子车道（`POST /api/runs/shadow` 与影子证据是另一条线）；`baseline_ref` 只是坐标，不触发任何对照执行。

**晋级接线（单向只读）**：promotion 通过 `ForwardPaperAdmission(definitionHash)` 查 FP 状态——`→forward_paper`：存在定义相符且 state ∈ {registered, running} 的 spec ⇒ 放行（否则 409 `forward_paper_spec_missing`）；`→champion_candidate` / `→frozen_champion`：FP 最新态 ∈ {completed, stopped} ⇒ 满足（落到既有 OOS + 复核判据），registered/running/aborted ⇒ 409 `forward_paper_not_finished`，无 spec ⇒ 原 `forward_paper_spec_missing`。**FP 的任何状态迁移都不写 promotion 账本、不自动晋级、不自动放量**——晋级只走 `POST /api/promotions/transitions`。

**fail-closed 点位**：runner 未装配（`CORE_PAPER_URL` 空）⇒ Start/RunDay 503；runner 上游 5xx/网络 ⇒ 503 `forward_paper_runner_unavailable`、4xx ⇒ 502 `forward_paper_runner_rejected`（均不落行）；FP store 未装配 ⇒ 六条路由不注册（不给假读面）。

**不变量**：spec registered 后不可变（指纹即身份）；run 行只追加式 upsert（同日幂等）；停止条件只消费 runner 上报值；FP 与 Shadow 零交集；FP 状态机与 promotion 账本之间只有只读探针一条边。

## 14. 五维监控：调度触发 → core 只读端点 → 证据摘要（V3 M3b T10，2026-12-08）

> 上游：§13 的 FP 生命周期（被监控的 paper 就是 FP 的 `paper_id`）。形状归 `tellurion-contracts/monitor`（`ActualVsExpected` + `ParseActualVsExpected`，本仓不复制第二份）；**快照由 core 算**（`POST /api/paper/actual-vs-expected`，T8），本仓只搬运 + 入账。

**主链路**：

1. **触发**（两条路，同一个 `Service.Report`）：`-monitor-schedule-file` 的 `Scheduler.Tick`（窗口 = `daily` 当天 或 `explicit [start, end]`）或 `POST /api/monitor/actual-vs-expected` 立即触发一次。
2. **查重**（幂等键 `(definition_hash, period_start, period_end)`）：按主体 `definition:<definition_hash>` 取回既有 `kind=actual_vs_expected` 证据，载荷周期匹配即命中 ⇒ 直接返回既有证据（`created:false`），**不调 core、不写第二行**。
3. **校验 target**：`forwardpaper.Spec.Validate` → `dualrun.Tolerance.Validate` → 周期（`YYYY-MM-DD` 闭区间、不反向）→ 报告坐标（`report_ref` / `report_hash` 同生共死）。任一不过 ⇒ 400，不出网。
4. **调 core**：`POST {CORE_PAPER_URL}/api/paper/actual-vs-expected`（body `{spec, tolerance, period_start, period_end}`）。5xx / 传输失败 ⇒ 503，**一行证据都不写**；4xx ⇒ 502（请求或口径要改）。
5. **复核**：`monitor.ParseActualVsExpected`（未知字段拒、两个派生指纹必须等于复算值）+ 快照的 `definition_hash` / 周期必须等于本次 target，否则 502 `monitor_snapshot_mismatch`，不写。
6. **入账**：把快照折成摘要（`snapshot_id` / `content_hash` / `definition_hash` / 周期 / `coverage` / 五维状态（按 name 升序，恰好 5 条）/ `reason`（`coverage=unavailable` 必填）/ 可选报告坐标）→ `queue.PrepareEvidence` 归一 + 按 kind 校验 → `SaveEvidence` 写 `run.run_evidence`（主体 `definition`，`run_id` 为空）。

**三态（硬判据，不得折叠）**：

| core 返回 | 本仓行为 | 读面看到 |
|---|---|---|
| 200 + `coverage ∈ {complete, incomplete}` | 照实入账 | 摘要（含五维状态） |
| 200 + `coverage=unavailable` | **照实入账**（`reason` 汇总不可用维的原因） | 摘要，`coverage=unavailable` |
| 5xx / 超时 / 连接失败 | 503 `monitor_reporter_unavailable`，**零行** | 无行（404），不是「没有差异」 |
| 4xx | 502 `monitor_reporter_rejected`，**零行** | 无行（404） |

**fail-closed 点位**：`CORE_PAPER_URL` 空 ⇒ `Reporter` 为 nil，POST 503 `monitor_reporter_unwired`（GET 照常读既有证据）；配了 `-monitor-schedule-file` 但无 `CORE_PAPER_URL` ⇒ **拒绝启动**（调度在跑却永远算不出快照，比不跑更糟）；配置任一条非法（spec / tolerance / 窗口 / identity 漂移）⇒ 拒绝启动；调度逐条失败**不中断其余配置**，但必须上报（`OnError` + 日志）并作为 `Tick` 返回值交给调用方。

**不变量**：快照本体只在 core，证据表只存摘要（不写第二本账）；幂等键不含时钟 / 随机数；主体是策略定义而非某条 run；本链路**不做状态迁移**（不碰 `dual_run_specs.state`、不写 promotion / `authority_switches`）；不算指标、不判容差、不做归因。

## 15. 八类再验证触发：评估 → 八条 `lifecycle.Trigger` → 证据（V3 M3c T13，2026-12-08）

> 上游：§14 的五维监控（同一个 `CORE_PAPER_URL`）。形状归 `tellurion-contracts/lifecycle`（`Trigger` / `ComputeHash` / `Validate` / `ParseTrigger`，本仓不复制第二份）；**八类源的观测由 core 做**（`POST /api/paper/revalidation-sources`，`tellurion:pkg/revalidation`），本仓只搬运 + 复核 + 入账。

**主链路**：

1. **触发**（单一路径）：`POST /api/revalidation/triggers`（显式调用；**本单没有后台调度**）。
2. **查重**（幂等键 `(definition_hash, kind, source_ref, observed_at)`）：按主体 `definition:<definition_hash>` 取回既有 `kind=revalidation_trigger` 行。请求给了 `observed_at` 且该时刻八类都已在账 ⇒ 直接返回既有行（`created:false`），**不调 core、不写第二行**。
3. **校验 target**：`definition_hash` 64 位小写 hex；`observed_at` 可缺省（给了必须 UTC 秒级 `Z`）；`dormant_after_days ≥ 0`；body 严格解码。任一不过 ⇒ 400，不出网。
4. **调 core**：`POST {CORE_PAPER_URL}/api/paper/revalidation-sources`（body `{definition_hash, observed_at?, baseline:{…}}`，60s 超时）。5xx / 传输失败 ⇒ 503，**零行**；4xx ⇒ 502（口径要改）。
5. **复核（全部在 service）**：`definition_hash` 与请求一致；`observed_at` 可解析且（若请求给了）逐字相等；`sources` **恰好 8 条**且顺序等于冻结顺序；state 三值闭集；`unavailable` ⇒ reason 非空且 `source_ref` 空；`fired` / `not_fired` ⇒ `source_ref` 可寻址。任一不过 ⇒ 502 `revalidation_source_mismatch`，**零行**。
6. **映射与入账**：每条 source → `lifecycle.Trigger`（本仓生成 32 hex `trigger_id`，`trigger_hash = ComputeHash()`，`Validate` 自检）；`unavailable` 的 `source_ref` 填**被查询源**坐标 `revalidation://core/paper-sources/<definition_hash>/<kind>`（wire 上为空，契约要求可寻址）；**八条全部** `SaveEvidence`（主体 `definition`，`run_id` 为空，`not_fired` 也是合法记录）。

**三态（硬判据，不得折叠）**：

| core 返回 | 本仓行为 | 读面看到 |
|---|---|---|
| 200 + `state=fired` / `not_fired` | 照实入账（坐标原样透传） | 8 条触发，state 与观测一致 |
| 200 + `state=unavailable`（带 reason） | **照实入账**（state=unavailable + reason + 被查询源坐标） | 8 条触发之一为 unavailable，**不是** not_fired |
| 5xx / 超时 / 连接失败 | 503 `revalidation_source_unavailable`，**零行** | 无新行，不是「没触发」 |
| 4xx | 502 `revalidation_source_rejected`，**零行** | 无新行 |
| 200 但形状不符 | 502 `revalidation_source_mismatch`，**零行** | 无新行 |

**fail-closed 点位**：`CORE_PAPER_URL` 空 ⇒ `SourceReader` 为 nil，POST 503 `revalidation_source_unwired`（GET 照常读既有触发行）；证据账本未装配 ⇒ 503 `revalidation_evidence_unwired`；既有行载荷读不出来 ⇒ 500 `revalidation_evidence_unreadable`。

**不变量**：**只产事件、不改状态**——不写 `strategy.lifecycle_transitions`、不碰 `dual_run_specs.state` / promotion / `authority_switches`；载荷形状**没有 `to`**（`ParseTrigger` 拒未知字段）；不判判据、不自报观测值（八类源归 core，退役 / 休眠 / 降权归 strategy，D-5 / D-6）；事件坐标在 `run.run_evidence`，**不建第二张证据表**（D-7）。

## 16. 模型评估：预注册协议闸 → 计数只增 → 证据 `model_evaluation`（V3 M4 T3，2026-12-08）

> 上游：§9 的研究协议主账（`run.research_protocols` / `run.research_trials`）。形状归 `tellurion-contracts/model`（`ModelEvaluation` / `Validate` / `ComputeContentHash` / `ParseModelEvaluation`，本仓不复制第二份）；**确定性基线与实际指标由 core 算、扣费后增量报告由 analytics 出**（ADR-048），本仓只做预注册闸 / 计数 / 入账，一个指标都不算。

**主链路**（`internal/modeleval.Service.Evaluate`，本单只有显式入口、没有后台调度）：

```
Evaluate(req: artifact_hash, protocol_id+version, baseline_ref, definition_hash,
              oos_metrics[], net_of_cost_increment?, verdict, reason)
   │
   ├─① 协议坐标必填（protocol_id + version 任一空 ⇒ ErrProtocolRefRequired）
   ├─② 冻结协议读回 run.research_protocols（读不回 ⇒ ErrProtocolNotPreregistered；**无预注册不得评估**）
   │     └─ 对照口径 / 主指标 / 成本 / 停止规则都取自这份协议，不另存第二份
   ├─③ 基线坐标必填（baseline_ref 为空 ⇒ ErrBaselineRefRequired）
   │     └─ 协议里的 baseline_ref 是**版本化口径引用**（core.walkforward.metrics/v1），
   │        不是「跟哪一次基线比」的坐标，不能互相顶替
   ├─④ 定义身份：research.ValidateDefinitionHash（trial 行按 definition_hash 分账）
   ├─⑤ 组装 + 契约校验：ComputeContentHash（本仓派生，不自报）+ Validate
   │     （passed 缺增量 / unavailable 带数值 / 未知裁决 ⇒ ErrInvalidEvaluation，零写入）
   ├─⑥ 预算：CountAttempts(protocol_hash) + 1 > max_trials ⇒ ErrTrialBudgetExhausted
   ├─⑦ 证据：SaveEvidence(kind=model_evaluation, subject=definition/<definition_hash>,
   │        evidence_id = eval_id, payload = ModelEvaluation 原文) → 既有 run.run_evidence
   └─⑧ 计数：AppendTrial(attempt = 既有 + 1) → 既有 run.research_trials
          （passed→passed / failed→failed / inconclusive→inconclusive /
            unavailable→environment_failed：依赖故障不是策略失败）
```

| 失败点 | 症状 | 兜底 |
|---|---|---|
| 协议坐标缺失 | 没有协议就没有对照口径 | `ErrProtocolRefRequired`，零写入 |
| 协议在 `run.research_protocols` 里读不回 | 「评估」变成事后编口径 | `ErrProtocolNotPreregistered`，**零写入**（不接受「先跑再补协议」） |
| `baseline_ref` 缺失 | 结论没有可比对象 | `ErrBaselineRefRequired`，零写入 |
| 裁决与数值耦合不成立 | `passed` 却拿不出扣费后增量 / `unavailable` 却带数字 | `ErrInvalidEvaluation`（契约 `Validate` 判），零写入 |
| `definition_hash` 缺失 / 坏 hex | 评估无主，trial 行无法分账 | `research.ErrDefinitionHashRequired` / `ErrDefinitionHashInvalid`，零写入 |
| attempt 已达预算 | 预注册的试验预算被越过 | `ErrTrialBudgetExhausted`，**不落证据、不计数**（拒不得消耗预算） |
| 证据写失败（重复 `eval_id` 等） | 结论没落账却先占了预算 | 证据先写、计数随后：写失败 ⇒ 直接返回错误，**不追加 trial 行** |
| trial 行写失败（证据已在账） | 结论在账、计数没涨 | 错误原样上报（不吞、不补写第二条 attempt），靠重试或人工核对 |

**不变量**：预注册 / 计数 / 证据三处全部复用既有主账（**不建第二本账、不建第二张证据表**）；计数只增不减（本仓没有任何减 / 归零 / 覆盖路径）；主体是策略定义（`run_id` 必须为空）；载荷走 contracts 严格解码，本仓不复刻阈值、不重算指标；同一 `eval_id` 重复提交被证据主键拒（错误可见，不静默幂等）。
