---
status: active
last-verified: 2026-12-07
verified-by: `ORCH-V3-M3B-MONITOR-SCHEDULE`（2026-12-08：新增 §15 —— 五维监控两条端点（触发 / 回读）、请求响应形状、七个新错误码、幂等键与三态不折叠；§6 鉴权现状同步 `AuthStatus=all-endpoints-authenticated` 与 54 条路由，按 `internal/monitor`、`internal/httpapi/monitor.go`、`internal/queue/evidence_monitor.go` 实际代码复核）；此前：`ORCH-V3-M0-EXIT4-LEGACY-UNFROZEN-MARK`（2026-12-07：新增 §10 —— 旧读面 registration 标记的判据 / 字段 / reason 词表 / 三条硬纪律，按 `internal/research/registration.go` 与 `internal/httpapi/registration.go` 及六条读面 handler 实际代码复核）；同日 `ORCH-V3-M0-C1-OWNER-INTEGRATION`（2026-12-07：§9 补真实 owner 对拍 / replay 票池解析 / 三个新错误码与装配 env，按 `internal/research`、`internal/httpapi`、`cmd/orchestrationservice` 实际代码复核）；此前：contracts v0.17.0 升 pin（AD-5：walk-forward 窗口四字段 `int → *int`，nil = 默认 250/60/60、显式 0 ⇒ 400 并点名 `walk_forward.<字段>`；`TestWalkForwardWindowsTriState` 钉住三态；网格 / 影子端点无窗口参数）；I-V40.P3 技能运行面（2026-12-01：`POST /api/runs/skills` + `GET /api/runs/skills/{id}`，路由 19→21、策略表与路由普查同步；`locked_params` 原字节、提交人落 `submitted_by`）；**证据表合并（2026-12-01）**：`run.run_evidence` 支持 `subject_kind` / `subject_id`，技能证据 `kind=skill` 与回测证据同表、`GET /api/runs/skills/{id}/evidence`（路由 21→22），ADR 0005 重开条件销账；**自动触发（ADR 0006）**：`run.skill_jobs` 加 `trigger_kind` / `priority`，调度触发行落保留低优先级（`schedule` / `-1048576`），固定间隔窗口 + 幂等键（技能|版本|锁定参数 hash|窗口）挡重复 tick / 重启 / 多副本；事件触发未实现（挂起 + 重开条件见 ADR 0006）；证据写失败补 `evidence_not_stored` 告警；ORCH-RATELIMIT（2026-11-12：按调用方身份令牌桶 + 所有 429 带 `Retry-After`；`rate_limited` 新码；鉴权先于限流、探针豁免）；代码-文档对齐审计（2026-11-11：删除「worker 执行未落 / 生产者未落 / 全量鉴权未实现」，统一为 G1/G2/G3 + QT-44 已落口径；16 条路由与 policy 全覆盖复核）；SVC-ORCH-G1 契约收编 + 全量 R5（claim / provenance / 父作业请求三类 wire 形状改引 `contracts/run`；`/api/*` 16 条路由全部 service 角色，公开面只有 `/healthz` / `/readyz`）；SVC-ORCH-G4（`/healthz` / `/readyz` 分工）；SVC-ORCH-G2（artifact 写端点 `POST /api/runs/jobs/{id}/artifacts` + 新码 `artifact_conflict` / `artifact_not_found` / `auth_unavailable`）；2026-10-25 施工 ⑪（X5c worker 打活面）
---

# API Schema — tellurion-orchestration

> **实现状态（2026-10-24，施工 ③/⑥）**：`internal/queue` 已落 `JobQueue` / `WorkerRegistry` 两个 **Go port** + 内存实现 + `run` schema DDL **并已接 PG**（X5a/X5c + 施工 ③）：PG 实现在 `internal/pgstore`，与内存实现跑**同一套**语义用例（`internal/qtest`，每个实现 45 条 = 队列 30 + 注册表 9 + 跨 port 6），启动迁移在 `cmd/orchestrationservice`。`internal/httpapi` 已落**任务 4 端点**（`POST`/`GET list`/`GET {id}`/`DELETE {id}`，§1「任务」表）——端点行为按 §2 的错误码与幂等语义实现，哨兵 → wire code 的映射在 `internal/httpapi/api.go` 的 `classify`。**全量鉴权已落（2026-11-09，`SVC-ORCH-G1`）**：`/api/*` 全部路由 service 角色（2026-12-07 起 29 条：网格 / 影子 / 技能 3 / research 7）；`/healthz` / `/readyz` 公开。`auth_unavailable` / `unauthenticated` / `forbidden` 由 `internal/httpapi/policy.go` 统一产生（2026-11-07 G2 ④ 先覆盖 artifact 写端点）。
> **X5b 父表（2026-10-25 施工 ⑦，裁-13）**：`run.parent_jobs` 与 `run.backtest_jobs.parent_job_id` 已落（内存 + PG 两个 `ParentStore` 实现），`internal/parents` 提供提交（写父表）与汇总（复用 `internal/plan` 写回三值计数）的服务层入口。
> **X5b 父作业端点（2026-10-25 施工 ⑧）**：`POST /api/runs/parents` 与 `GET /api/runs/parents/{id}` 已实现（`internal/httpapi/parents.go`）——batch / walkforward 共用一套父记录与身份（`plan_hash`），原「每类父各 POST + GET」的 4 个目标端点**不再作为目标契约**（从未实现，无调用方）。**子 run 入队已落（施工 ⑩）**：提交即写 `parent_job_id`；worker 执行已落（2026-11-10 `SVC-ORCH-G3` 真引擎 + 真行情跑通 batch / walkforward）。
> **X5c worker 打活面（2026-10-25 施工 ⑪）**：注册 / 心跳 / 领取 / 续租 / 上报结论 / 取消确认 + 运维面（列表 / drain）已在 `internal/httpapi/workers.go` 落地。**worker 进程不在本仓**（零 import core 是硬约束）：它跑 core 的引擎，经这组 HTTP 端点领活。子 run 上报结论后，服务端**立即重算并写回父汇总**（`parents.SyncSummary`）——这是 X5b「父汇总真实写回」的入口，不再依赖测试里的 SQL 模拟。
> 本文件是**目标契约**，不是现状说明书；开工顺序见 `docs/TASKS.md` 的「施工序」。
> **请求 / 响应形状、状态机、幂等键与 `run` schema 的目标键**见 [`ARCHITECTURE.md`](ARCHITECTURE.md) §9（M8 接口对表）。本文件只钉**对外行为**（方法、路径、错误码、幂等），不重复字段表。

> **契约地位**：HTTP。**提交即返回 job_id**（异步语义），进度靠轮询或事件。
> 本文件是**本仓对外接口的唯一真相源**。代码与它不一致时，先判断谁错：契约错 → 改本文 + 立 ADR；实现错 → 改代码。
> 跨仓消费方（core / agent / ui / 其他服务）按本文件编码，**不读本仓实现**。

## 1. 接口面

### 探针（公开，无鉴权）

| 方法 | 路径 | 用途 |
|---|---|---|
| GET | `/healthz` | 进程在监听（`text/plain`：`ok`）；**不查任何依赖** |
| GET | `/readyz` | 能接活：PG 池可连 + `run.*` 六表已迁移；未就绪 `503` + 原因 |

两者都**不经过业务路由表**，也不在鉴权范围内（部署面必须无凭证可用），**也不占限流桶**（否则探针 429 会被读成进程 / 依赖故障）。`/healthz` 200 不代表服务可用；运维口径、失败语义与人工处置见 [`runbook.md`](runbook.md)。

### 任务

| 方法 | 路径 | 用途 |
|---|---|---|
| POST | `/api/runs/jobs` | 提交单次回测（幂等键）→ `job_id` |
| GET | `/api/runs/jobs/{id}` | 查状态 / 摘要结果（含 `cancel_requested`） |
| DELETE | `/api/runs/jobs/{id}` | 取消 |
| GET | `/api/runs/jobs?status=&result_status=&limit=` | 列表 |
| POST | `/api/runs/jobs/{id}/lease` | worker 续租 |
| POST | `/api/runs/jobs/{id}/result` | worker 上报结论（completed / invalid / failed） |
| POST | `/api/runs/jobs/{id}/cancel-ack` | worker（owner）确认取消 |

### 批量 / 前向（父作业，X5b）

| 方法 | 路径 | 用途 |
|---|---|---|
| POST | `/api/runs/parents` | 提交父计划（`kind = batch / walkforward`）→ `parent_job_id`；身份 = `plan_hash` |
| GET | `/api/runs/parents/{id}` | 三值汇总 + 逐子状态 + 汇总明细 + 窗锁 + 报告坐标 |
| PATCH | `/api/runs/parents/{id}/report` | 写回产出报告的指针 + 内容指纹（读面算完报告后记一笔） |

**`POST /api/runs/parents` 请求形状**（`kind` 二选一，两个载荷同时出现 = `invalid_params`）：

```json
{
  "idempotency_key": "…",
  "kind": "batch",
  "batch": {
    "base_run_spec": { "…完整 RunSpec…": "…" },
    "grid": { "lookback": [10, 20], "threshold": [0.1, 0.2] }
  }
}
```

```json
{
  "idempotency_key": "…",
  "kind": "walkforward",
  "walkforward": {
    "base_run_spec": { "…完整 RunSpec…": "…" },
    "windows": { "train_days": 60, "test_days": 20, "step_days": 20, "min_train_days": 30 },
    "purge_embargo": { "purge_days": 5, "embargo_days": 3 },
    "trading_days": ["2024-01-02", "2024-01-03", "…"]
  }
}
```

- `trading_days` **由调用方传入**（`YYYY-MM-DD`，严格递增）：本仓不自造交易日历，日历属 data 服务的只读 port（`dataflow.md`）；缺省 / 非法日期 → `invalid_params` 并点名到 `walkforward.trading_days[i]`。
- **`purge_embargo` 必填（V-27.P2 / `contracts v0.24.0`，2026-12-01）**：训练段与验证段之间的泄漏隔离带，单位是**交易日**。两项都是必填数值、任一为负或**合计 `< 1`** ⇒ 400 `invalid_params`（点名 `walk_forward.purge_embargo`）。
  - 切窗口径**以 core 的 `buildWindowsWithGap` 为准**（core 是窗锁与证据的裁定方）：`purge_days` 从训练段尾部切除、`embargo_days` 让验证段再往后空出，即 `train_end = 窗口起点 + train_days - purge_days - 1`、`test_start = 窗口起点 + train_days + embargo_days`；两者合起来的空档仍是 `purge_days + embargo_days` 个交易日（不再是「首尾相接」）。`purge_days >= train_days` ⇒ 400（训练窗被吃光）。
  - 跨仓对拍：同一份日历 / 参数 / 隔离带下，本仓切出的折必须与 core `SplitWindows` 逐折逐字段相同，基准 `internal/plan/testdata/window_parity.json`（core 侧同名副本，须同批修改）；判据 `go test ./internal/plan -run TestWindowParityWithCore`（core 侧 `go test ./pkg/backtest/walkforward -run TestWindowParityWithOrchestration`）。
  - 没有「合理默认」可以代填：`0` 的含义就是「没有隔离带」，而这样的滚动前向报告**不能当样本外证据**。判据 `go test ./internal/plan -run TestSplitWindows`。
- **收单即签发（V-27.P3）**：提交前本仓调 core 的算法面端点 `POST /api/walkforward/window-lock`（不跑回测，只签计划），拿回测试窗锁，并**逐折对照本地切出来的窗口**；两者不一致 ⇒ 500 `window_lock_mismatch`（两侧切窗实现分叉，不是调用方的问题）。未配置 core 基地址（`CORE_BACKTEST_URL`）、签发方不可达 / 5xx / 回执不是可用凭证 ⇒ 503 `window_lock_unavailable`；core 明确**拒收**这份计划（4xx，例如 `min_train_days` 非法、purge 吃掉训练窗）⇒ 400 `invalid_params` 并保留 core 的报文（此前一律折成 500 `internal`，调用方分不清该改参数还是等依赖）。**不会**先排上再说；签发失败时父记录与子 run 都不落，重放同一请求即可。判据 `go test ./internal/corelock -run TestSign_ClassifiesHTTPStatus`、`go test ./internal/httpapi -run TestSubmitParent_WalkForwardIssuerStatusIsPassedThrough`。
- **提交即入队（施工 ⑩）**：父记录落库后，逐条把子 run 写进 `run.backtest_jobs` 并填 `parent_job_id`（batch = 每个网格点一条；walkforward = 每窗 `train` / `test` 各一条）。子 run 幂等键 = `parent:<parent_job_id>:<child_index>`（**stable**；改规则 = MAJOR），同一份计划重放（哪怕换幂等键）派生出同一批键。父记录与子 run 不在一个事务里：子 run 入队中途失败（如 429 `queue_full`）时父记录保留，**重放同一请求**按幂等键补齐即可，不会产生重复子 run。
- **父汇总真实写回（施工 ⑪）**：worker 每次经 `POST /api/runs/jobs/{id}/result` 或 `cancel-ack` 把一条子 run 写到终态，服务端就按计划顺序重算子 run 结论并写回 `run.parent_jobs`（`parents.SyncSummary`）。`summary` 里的 `Tasks`（batch）/ `Windows`（walkforward）顺序 = 计划顺序；没有 score 时 `rank=0`（本仓不解析结果内容，不猜分数）。子 run 齐全才写：少一条即报错，漏报不会被当成完成。
- **窗口字段三态（`contracts v0.17.0` AD-5，2026-12-01）**：`train_days` / `test_days` / `step_days` / `min_train_days` 是**可选**字段——
  - **省略**（或传 `null`）⇒ 按默认：训练 250 / 验证 60 / 步长 60 个交易日，`min_train_days` 取 `train_days / 2`（与 core 的 walk-forward 默认一致）；
  - **显式 `0` 或负数 ⇒ 400 `invalid_params`**，报文点名到 `walk_forward.<字段>`（窗口 0 非法；旧口径「0 = 取默认」已废止）；
  - 传正常值 ⇒ 逐字段生效（训练段 / 验证段 / 每窗前进步长 / 训练段下限）。
  - **`nil` 与 `0` 不互换**：省略不会被折成 0 走默认，0 也不会被当成「未提供」静默跑默认窗口。判据 `go test ./internal/httpapi -run TestWalkForwardWindowsTriState`。
  - 网格（`POST /api/runs/grid`）与影子（`POST /api/runs/shadow`）**不接受窗口参数**（它们只吃单条 run spec），故无此三态。
- 网格空 / 取值非标量 / 展开超过 100 / 窗口参数非法 / 区间不足 → `invalid_params`，报文点名字段（`grid`、`walk_forward.train_days`…）。
- 响应：新建 **202**，幂等重放 **200**，体为
  `{parent_job_id, kind, status, plan_hash, total, counts:{completed,invalid,failed,pending,settled}, idempotent_replay?, oos_status, oos_valid, test_window_lock?}`；
  walk-forward 的 `test_window_lock` = `{walk_forward_params, purge_embargo, folds[], digest}`，`oos_status:"locked"`、`oos_valid:true`；
  batch 是 `unlocked` / `false` 且无该键。锁与判据**都读已落库的父记录**——提交回执与 `GET /api/runs/parents/{id}` 同源，
  判据由 core 写入（本仓不自评 `oos_valid`），锁用来复核判据盖在哪组折上。
- `GET /api/runs/parents/{id}` 响应同样带 `oos_status` / `oos_valid` / `test_window_lock`（此前只有提交回执里有）：
  异步父作业跑完之后，读的人只有这条路能回答「这份 walk-forward 报告锁没锁、锁的是哪一组折」。

**报告坐标的写回（V-27.P3 读面，2026-12-01）**

父作业跑完要出「逐窗指标 + 汇总 + 过拟合启发式」，但这份口径的**唯一实现**在 core
（`walkforward.MetricsFor`，由 `POST /api/walkforward/metrics` 这个读面端点复用）。
所以分工是：

- **指标由读面算、读面存**：analytics 调 core 的读面端点算出报告，内容留在读面那一侧；
- **编排只记坐标**：算完调 `PATCH /api/runs/parents/{id}/report` 写回
  `{report_ref, report_hash}`，父记录从此能回答「报告在哪、是不是当初那份」。
- 编排**不存指标内容**（存内容就是第二份口径），也**不为写这一笔去调 core**
  ——不给编排加出网腿和超时语义。

```json
{ "report_ref": "analysis://walkforward-reports/wf-parent-1.json", "report_hash": "…64 hex…" }
```

- 两个字段**必须成对**：`report_ref` 是带 scheme 的 URI（裸路径 / 裸 id 在不同部署里
  指向不同东西，写进记录就成了不可复核的坐标），`report_hash` 是报告内容的
  sha256（64 位小写 hex）。缺一个、或指针没有 scheme ⇒ 400 `invalid_params` 并点名。
- **只落一次**：同值重放 `200`（读面重试是正常的）；已指向**另一份** ⇒ 409
  `report_conflict`，**不覆盖**——覆盖等于把两份报告并成一份，读的人再也分不清
  哪份是当初那份（与 `artifact_conflict` 同一条纪律）。
- 写回不动父作业的其它字段（`plan_hash` / 计数 / 窗锁判据都不变）；未知父作业 ⇒
  404 `parent_not_found`。
- 同一个 "指针 + 指纹" 的词汇与形状与证据包里的 `report_ref` / `report_hash`
  一致（§「证据包」），差别只在承载位置：这里是父记录的两列，那里是证据载荷的键。

**`GET /api/runs/parents/{id}` 响应形状**：

```json
{
  "parent_job_id": "…",
  "kind": "batch",
  "status": "running",
  "plan_hash": "…64 hex…",
  "total": 4,
  "counts": { "completed": 1, "invalid": 1, "failed": 1, "pending": 1, "settled": 3 },
  "children": [
    { "run_id": "…", "status": "completed", "result_status": "invalid", "run_spec_hash": "…64 hex…", "dataset_snapshot_hash": "…", "artifact_hash": "…", "created_at": "…" },
    { "run_id": "…", "status": "failed", "result_status": "failed", "error": "engine boom", "run_spec_hash": "…64 hex…", "created_at": "…" }
  ],
  "summary": { "…Aggregate* 的明细…": "…" },
  "report_ref": "analysis://walkforward-reports/wf-parent-1.json",
  "report_hash": "…64 hex…",
  "created_at": "…",
  "completed_at": null
}
```

- 父 `status` 是生命周期（与 job 同六态），`children[].result_status` 才是 K9 结论；**父状态不塌缩**：`pending > 0` ⇒ `running`，任一子 `failed` ⇒ `failed`，`invalid` 不拖成 `failed`（`dataflow.md` §2 第 10 步）。
- `children` 由 `JobQueue` 的可选能力 `ParentChildLister` 提供；实现不支持时返回空数组（不伪造状态）。顺序为 `created_at` 升序 → `run_id` 升序。**施工 ⑩ 起 `children` 就是提交时入队的那批子 run**（batch = 网格点数；walkforward = 窗口数 × 2），不再通常为空。
- `children[]` 的三 hash（X0）：`run_spec_hash` 取自 `backtest_jobs.request_hash`，任何子 run 都有；`dataset_snapshot_hash` / `artifact_hash` 取自 `run_artifacts`，**只有留痕已写入时才有**（未跑完 / 从未产出的子省略这两个键，不伪造空值）。完整性判据仍由 `/provenance` 的 `provenance_missing` 报，父列表不制造第二个判据。

### 网格搜索（预算硬闸 + 结果复用，v2 `I-V24.P6`，2026-12-01）

| 方法 | 路径 | 用途 |
|---|---|---|
| POST | `/api/runs/grid` | 提交**预算受限**的网格搜索 → `parent_job_id` + 预算判决；身份 = `plan_hash`（只由网格决定） |

**请求形状**（`caliber` 必填：数据集快照与引擎版本不在 RunSpec 里，必须由调用方声明；见 ADR 0003 的风险段）：

```json
{
  "idempotency_key": "…",
  "base_run_spec": { "…完整 RunSpec…": "…" },
  "grid": { "lookback": [10, 20] },
  "budget": { "max_evaluations": 40 },
  "caliber": { "dataset_snapshot_hash": "…", "engine_version": "…" }
}
```

- **预算是硬闸**：`required = planned - reused`；`required > budget` ⇒ **422 `budget_exceeded`**，报文 `{error, code, budget:{planned,reused,required,budget,conflicted,caliber_mismatches?}}`，**不落父行、不落子 run**。
- **复用**：同 `request_hash` × 数据集快照 × 引擎版本的既有结论（须为 `status=completed` 且 `result_status=completed`，且有 `artifact_uri` + `artifact_hash`）才可复用；命中的子 run 照常入队后立刻按既有结果收尾，并落 `kind=reuse` 证据。
- **同身份两个不同 `artifact_hash`** ⇒ 判不确定性：本次**不复用**（该格照常重算、计入 `required`），并把全部来源落成 `kind=reuse_conflict` 证据；判决里 `conflicted` 计数。
- **口径差异**：同 `request_hash`、不同数据集 / 引擎版本的既有结论逐条进 `budget.caliber_mismatches`（声明值 vs 实际值）——不复用，只提示，这是「口径声明写错」的唯一可视信号。
- 响应：新建 **202**、幂等重放 **200**，体为
  `{parent_job_id, kind, status, plan_hash, total, budget:{…}, idempotent_replay?}`。
- 复用**不改计划身份**：命中项仍占一个汇总单元（`total` 含它、`children` 含它、`plan_hash` 与缓存状态无关），所以重放同一请求拿回同一父记录。

### 影子任务（显式提交，v2 `I-V25.P4`，2026-12-01）

| 方法 | 路径 | 用途 |
|---|---|---|
| POST | `/api/runs/shadow` | 排出一条影子对照任务（候选 run 在基线口径下复跑）+ `kind=shadow` 证据 |

**请求形状**（三组坐标缺一即 400 `invalid_params`；`run_spec` 必须是**已按基线口径锁好**的候选参数，口径由 core 的 `shadow.Spec` 决定，本仓只搬运）：

```json
{
  "idempotency_key": "…",
  "run_spec": { "…候选 RunSpec…": "…" },
  "baseline": { "run_id": "…", "run_spec_hash": "…" },
  "max_attempts": 3
}
```

- **没有 `shadow_spec_hash`**（V-25.P2，2026-12-01）：口径指纹由 core 在基线 run 完成时用**实际生效值**产出，随 `POST /api/runs/jobs/{id}/result` 的 `shadow_spec` 落成 `kind=shadow_spec` 证据；收单按 `baseline.run_id` 读该证据搬运。请求体再带 `shadow_spec_hash` 会被 `DisallowUnknownFields` 判 **400** —— 调用方自报口径正是本项要消灭的口子。
- 基线**没有** `kind=shadow_spec` 证据 ⇒ 400 `invalid_params`，报文点名基线 run 与缺失的 kind（不退回 `baseline.run_spec_hash`，也不允许「没有就空着」）。

- 影子 run：`priority = ShadowPriority`（保留低优先级车道）、**无** `parent_job_id`、幂等键加 `shadow:` 前缀 ⇒ 不进任何父汇总、不抢主任务领取顺序、不占主车道深度（见 ADR 0004）。
- 响应：新建 **202**、幂等重放 **200**，体为 `{run_id, status, priority, shadow_spec_hash, evidence_id, idempotent_replay?}`。
- 影子车道满 ⇒ **429 `shadow_lane_full`**（只影响影子；主任务照常提交，退避重试即可）。
- **不做自动影子**：只有这条端点被显式调用才生成影子任务；自动影子属 P2b（需 P2a 通过 + 动态选包 ADR Accepted）。

### 技能运行（技能宿主执行，v2 `I-V40.P3`，2026-12-01；证据表合并同日；自动触发 ADR 0006 同日）

| 方法 | 路径 | 用途 |
|---|---|---|
| POST | `/api/runs/skills` | 排出一条技能运行（技能身份 + 锁定参数 + 回测请求体）；只落显式车道，不接受触发来源 / 优先级参数 |
| GET | `/api/runs/skills/{id}` | 读一行技能运行的完整证据面 |
| GET | `/api/runs/skills/{id}/evidence` | 读该技能行在 `run.run_evidence` 里的证据（`kind=skill`，主体 `skill_job`） |

**自动触发**（调度车道）没有 HTTP 入口：由 `-skill-schedule-file` / `SKILL_SCHEDULE_FILE` 配置（固定间隔窗口）在进程内入队，行上 `trigger_kind=schedule`、`priority=-1048576`，排队永远在显式提交之后。事件触发未实现（[`adr/0006`](adr/0006-skill-schedule-triggers.md)「挂起与重开条件」）。

> **这是本仓任务面，不是 contracts wire**（与 `POST /api/runs/shadow` 同一先例）。执行侧不新造契约：宿主把行上的锁定参数原字节与调用方给的请求体拼起来，打 core 的 `POST /api/backtest`（`contracts.BacktestRequest` + API 层 `market` / `locked_params`，两者都已存在）。设计取向与取舍见 [`adr/0005`](adr/0005-skill-host-execution.md)。

**请求形状**：

```json
{
  "idempotency_key": "…",
  "skill_name": "grid-search",
  "skill_version": "1.2.0",
  "locked_params": { "fill_timing": "next_open", "slippage_rate": 0.001, "commission_rate": 0.0003 },
  "backtest": { "…core POST /api/backtest 的请求体…": "…" },
  "max_attempts": 3
}
```

- `locked_params` 与 `backtest` 都必须是 **JSON 对象**；`skill_name` / `skill_version` / `idempotency_key` 必填。
- **本仓只校验「是不是对象」，不校验锁定参数的键**：三键词表与取值范围归 core（`tellurion:cmd/analysis/backtest_locked_params.go` 的 `params_unlocked` / `locked_params_invalid` / `locked_params_drift`）。本仓复制一份词表就多一处会漂移的真相。
- `locked_params` 按**提交方原字节**存（`locked_params_raw TEXT`）并原样下发；本仓不改值、不补默认键。
- 响应：新建 **202**、幂等重放 **200**，体为 `{job_id, status, skill_name, skill_version, locked_params_hash, submitted_by, max_attempts, idempotent_replay?}`。
- 同键但换了锁定参数 / 回测请求 / 技能身份 ⇒ **409 `idempotency_conflict`**（那是另一次执行，不是重放）。
- 提交人取自鉴权闸放行时的身份（service 凭证的 sub 或用户名），落 `submitted_by`；开放装配归一成 `open-access`（与限流分桶同一个词）。

**读面**（`GET /api/runs/skills/{id}`，未知 id ⇒ 404 `skill_job_not_found`）返回一行的全部证据坐标：`skill_name` / `skill_version`、`locked_params`（原字节）+ `locked_params_hash`、`submitted_by`、`trigger_kind` / `priority`（触发来源与车道：显式提交恒为 `explicit` / `0`，调度触发为 `schedule` / `-1048576`）、`attempts` / `max_attempts`、`status` / `result_status` / `failure_kind` / `error_code` / `error_message`、`core_run_id`、三个时间戳。**自动触发**（ADR 0006）的行与显式提交同表同读法，只是 `submitted_by=scheduler:<配置名>`、`trigger_kind=schedule`。

**证据读面**（`GET /api/runs/skills/{id}/evidence`，未知 id ⇒ 404 `skill_job_not_found`；未收尾 ⇒ 200 空数组）与 `GET /api/runs/{id}/evidence` 同形：`{job_id, evidence:[…]}`，每条含 `kind`（`skill`）、`subject_kind`（`skill_job`）/ `subject_id`（= job id）、`payload` / `payload_hash`、`created_at`，**不含 `run_id`**（主体不是回测 run）。`payload` 是七项坐标：`skill_name` / `skill_version` / `locked_params_raw`（**字符串**，原字节）/ `locked_params_hash` / `submitted_by` / `attempts` + `max_attempts` / `status` + `result_status` + `error_code` + `failure_kind` / `core_run_id`（+ `replayed`）。证据表合并后**一次查全，不要求调用方拼 `run.skill_jobs`**。

**执行与失败分类**（宿主 `queue.SkillHost`）：

| 情形 | 结果 |
|---|---|
| core 2xx 且带 `id` | `status=completed`，`result_status` 取 core 的 `status`（`invalid` → `invalid`），写 `core_run_id` |
| 传输层失败 / 408 / 429 / 5xx | 可重试：`attempts+1`；未超 `max_attempts` 回 `pending`，超预算 `failed` + `failure_kind=attempts_exhausted` + 告警 |
| 其余 4xx（含 core 的三种锁定码） | 不可重试：立即 `failed` + `failure_kind=non_retryable`，`error_code` 原样保留 + 告警 |
| 2xx 但无 `id` | 不可重试 `core_response_invalid`（重试可能再造一个 core run，而结论无处可挂） |

**幂等**（core `c05784a` 起）：宿主每次调用都带 `Idempotency-Key: skill-job:<job_id>`，重试之间恒定。同键同口径 ⇒ core 回**同一个 run**（响应头 `Idempotent-Replay: true`，宿主记日志）；同键不同口径 ⇒ 409 `idempotency_conflict`（本仓按不可重试落 `failed`，码原样保留）。因此「第一次失败、第二次成功」不会变成两条 core run——判据 `go test ./internal/coreskill -run TestHostRetryCreatesSingleCoreRun`。

> 边界：core **同步腿**的幂等表只在进程内存（24h TTL），core 重启 / 多副本时同键仍会再跑一次；本仓的重试窗口由 `max_attempts` + 宿主租约界定，行上的 `attempts` 与告警是这种残余的识别面（ADR 0005「代价」）。

> `CORE_BACKTEST_URL` 未配置时这**两条路由都不注册**（404）——没有执行端就没有任务面。

### 算力

| 方法 | 路径 | 用途 |
|---|---|---|
| POST | `/api/runs/workers` | 注册 worker（幂等） |
| POST | `/api/runs/workers/{id}/heartbeat` | 心跳（存活证明） |
| POST | `/api/runs/workers/{id}/claim` | 按声明内核领取一条 run → `{job}` / `{job:null}` |
| POST | `/api/runs/workers/{id}/drain` | 摘除 worker（滚动升级） |
| GET | `/api/runs/workers` | worker 池状态 |

**worker 协议（X5c，施工 ⑪）**：

```json
// POST /api/runs/workers
{"worker_id": "host-pid-1700000000", "kernels": ["go"]}
// → 200 {"worker_id":"…","status":"active","kernels":["go"]}

// POST /api/runs/workers/{id}/claim   （无 body）
// → 200 {"job": {"run_id":"…","run_spec":{…完整 RunSpec…},"attempts":0,
//               "max_attempts":3,"lease_until":"…","cancel_requested":false,
//               "parent_job_id":"…"}}
// → 200 {"job": null}   无活（不是 404）

// POST /api/runs/jobs/{id}/result
{"worker_id":"…","status":"completed","result_status":"completed|invalid","result_uri":"backtest:…","shadow_spec":{…}}
{"worker_id":"…","status":"failed","result_status":"failed","error":"engine boom"}
```

- **`shadow_spec`（V-25.P2，2026-12-01，加字段 = MINOR）**：core worker 在 run 启动时用**实际生效值**锁出的五项口径（`tellurion-contracts/shadow.Spec`：时间窗 / 标的池 / 成本 / 撮合 / 换手 + 指纹）。合格即落一条 `kind=shadow_spec` 证据（同 kind 同载荷幂等，worker 重试不追加）；不合格（缺项、未表态、`not_attached` 还带 cap、`attached` 无正有限 cap）⇒ 400 `invalid_params` 且**不写终态**。缺省 = 该内核不产锁档（非回测内核），不影响完成结论。

- **`kernels` 空数组归一成 NULL**：空数组在 PG 的 `= ANY('{}')` 里是「什么都不能干」，而「未声明能力」的语义是**不过滤**。空名字（`""`）→ 400 `invalid_params`。
- **领取只认已注册的 worker**（未知 → 404 `worker_not_found`）；`draining` / `offline` → 409 `worker_draining`。
- **声明了 `kernels` 就必须按内核过滤**：队列实现不支持 `KernelAwareJobQueue` 时 → 503 `kernel_filter_unavailable`，**不**静默退回不过滤（那会把 nautilus 的活派给 go worker）。
- **租约由服务端决定**（部署参数 `-worker-lease`，默认 60s）；worker 在到期前续租（`POST /jobs/{id}/lease`）：不是 owner / 已过期 / 已终态 → 409 `lease_lost`，worker 必须立即停止写入。
- **`result` 写完后服务端立即重算父汇总**：`status=completed` 要求 `result_status ∈ {completed, invalid}` 且 `result_uri` 非空；`failed` 要求 `error` 非空。父汇总写不进去 → 500 `parent_summary_failed`（子 run 状态已写成功，重放同一上报即可，终态 + 同载荷是幂等的）。
- **取消**：`cancel_requested` 可经 `GET /jobs/{id}` 或 claim 响应读到；worker 中止后调 `cancel-ack`（owner 才能确认），服务端随后把该子 run 计入父汇总（`cancelled` 按 failed 计——它是终态但不是 K9 结论，不映射会让父记录永远停在 running）。
- `GET /api/runs/workers` 的 `kernels` 恒为数组（未声明 = `[]`）；`GET /api/runs/jobs/{id}` 新增 `cancel_requested`（加字段 = MINOR）。
- **`run_spec`（2026-11-09，SVC-ORCH-G3 收尾腿，加字段 = MINOR）**：`GET /api/runs/jobs/{id}` 恒返回该 run 的 canonical `run_spec`（= 入队时保存的 `request_json`，不是从 hash 反推）。`GET /api/runs/jobs`（列表）**默认省略**、`?include_spec=1` 时逐行返回 —— 单条 spec 上限 `MaxBodyBytes`（1 MiB），100 行列表不设护栏就是 100 MiB 的响应放大面。消费方是 core analysis 的作业列表：pending / running 的 run 只有任务面有策略元数据，结果面要跑完才有载荷。

### 结果坐标（X0）

| 方法 | 路径 | 用途 |
|---|---|---|
| POST | `/api/runs/jobs/{id}/artifacts` | **X0 生产者**：core worker 回传三 hash（唯一写路径，**不直写库**）；R5 最小面 = service 角色 |
| GET | `/api/runs/{id}/provenance` | 三 hash + 引擎名 + seed |

**`GET /api/runs/{id}/provenance` 响应形状**（`ProvenanceResponse`，独立 DTO，**不扩**冻结的 `BacktestResponse`）：

```json
{
  "run_id": "…",
  "run_spec_hash": "…64 hex…",
  "dataset_snapshot_hash": "…",
  "risk_rules_hash": "",
  "strategy_ref": "momentum@deadbeef",
  "artifact_uri": "…",
  "artifact_hash": "…",
  "version_hash": "…",
  "params_hash": "…",
  "seed": 7,
  "kernel": "go",
  "engine_version": "engine-1.0",
  "fill_timing": "next_open",
  "result_status": "invalid",
  "created_at": "…"
}
```

- `result_status` **只从 `backtest_jobs` 取**（`run_artifacts` 没有 status 列）；`completed` / `invalid` 是跑完的两个结论，响应里都如实呈现——`invalid` **不是** `failed`。
- `artifact_uri` / `artifact_hash` / `version_hash` / `seed` 无值时出 **`null`**（内置策略没有独立 artifact；不省略键，读侧不用猜「没有」与「空串」的区别）。
- `risk_rules_hash` 空串 = **未登记**（QT-42 X3b 之前），不是「无规则」。
- 错误：非终态 → **409 `provenance_not_ready`**；终态 `failed` / `cancelled` 且无留痕 → **404 `provenance_not_found`**；终态 `completed` / `invalid` 却查不到 `run_artifacts` → **500 `provenance_missing`**（数据完整性，不得当成功使用）；未知 run → **404 `job_not_found`**。
- 三 hash 是 run **开始后**的产物，**不是入队门槛**（§2 fail-closed ④）。写入路径 = `queue.ArtifactStore`（内存 + PG 两个实现）；本仓没有 worker 进程，生产者在 core 的 `cmd/worker`（2026-11-10 真 run 取证，`QT-44`）。

**`POST /api/runs/jobs/{id}/artifacts` 请求 / 响应（2026-11-07，SVC-ORCH-G2 ③）**：

- 请求体 = **本地 DTO** `queue.ArtifactRecord`（`run_id` 可省略；出现且与路径不一致 = `400 invalid_params`）。字段形状见 [`ARCHITECTURE.md`](ARCHITECTURE.md) §9.5 与 `internal/queue/artifacts.go`；**契约化**已由 `tellurion-contracts:CT-04` 收编（`contracts/run` v0.9.0，2026-11-09）；线上请求体仍按本地 `queue.ArtifactRecord`，跨仓冻结以 contracts 发布为准。
- `created_at` 由服务端盖戳（请求体里的值被忽略）——它是留痕时间，不是调用方可填的身份。
- 响应：首次 `201` + 落库行；同身份重放 `200` + **原行**（`created_at` 不刷新）；身份漂移 `409 artifact_conflict`（原行不被覆盖）；run 不存在 `404 job_not_found`；未装配鉴权闸 `503 auth_unavailable`；无凭证 `401`；非 service 角色 `403`。
- 幂等与冲突判定**只在 `ArtifactStore` 一处**：HTTP 层先查 `GetArtifact` 只为选 201 / 200，最终以 `SaveArtifact` 的 `ON CONFLICT … WHERE 身份全等` 为准。

### 重放与证据（v2 P1a / P1c，2026-11-30）

| 方法 | 路径 | 用途 |
|---|---|---|
| POST | `/api/runs/replays` | **重放提交**（`ORCH-V2-P1A-REPLAY-JOB`）：既有 `run_spec` + 数据集身份 → 一条子 run + 一条 `kind=replay` 证据（202） |
| POST | `/api/runs/jobs/{id}/correlation-evidence` | **相关性证据**（`ORCH-V2-P1C-CORRELATION-EVIDENCE`）：调 analytics 并把响应原文落成 `kind=correlation` 证据（201） |
| GET | `/api/runs/{id}/evidence` | **证据只读面**（两种 kind 共用）：按 run_id 取回坐标与上游原文（200） |
| GET | `/api/runs/{id}/evidence-attempts` | **失败尝试只读面**：按 run_id 取回「做了校验但上游失败」的留痕（200；证据表保持纯净） |
| POST | `/api/runs/jobs/{id}/shadow-comparison` | **影子对照结论入账**（B1，2026-12-01；`kind=shadow_comparison`：201 新建 / 200 幂等 / 400 半成品） |
| POST | `/api/runs/jobs/{id}/oos-evidence` | **样本外结论入账**（B1，2026-12-01；`kind=oos`：201 / 200 / 400，`completed=false` 拒） |
| POST | `/api/runs/jobs/{id}/batch-event-diff` | **Batch/Event 差异归因结论入账**（M2 T2，2026-12-07；`kind=batch_event_diff`：201 / 200 / 400 / 409 `strategy_definition_mismatch` / 409 `definition_unbound`；写入前做定义归属闸） |
| POST | `/api/runs/jobs/{id}/investment-validation` | **投资验证报告入账**（M2 T2；`kind=investment_validation`：同上，结论闭集 = 复核四态） |
| POST | `/api/runs/jobs/{id}/technical-validation` | **技术验证报告入账**（M2 T2；`kind=technical_validation`：同上） |
| GET | `/api/evidence-bundles/{definition_hash}?strategy_ref=&protocol_id=&protocol_version=` | **策略级证据聚合读面**（M2 T2，实时聚合、不落表）：7 类逐类 `present`/`absent`/`unavailable` + trial 计数 + `coverage` + `unresolved`；非协议 run ⇒ 200 全类 `unavailable + not_protocol_run`；协议不存在 ⇒ 404 `protocol_not_found` |
| GET | `/api/runs/{id}/evidence-pack` | **证据包三态读面**（B2，2026-12-01）：逐类 `present` / `absent` / `unavailable`；任一类读不到 ⇒ **503 `evidence_unavailable`**。B4 起 `present` 带结论本体（`shadow` / `oos`）与版本绑定；结论缺字段 ⇒ 该类 `unavailable` 并点名 |

**`POST /api/runs/replays` 请求体**（本地 DTO `plan.ReplayRequest`，严格解码、未知字段 = 400）：

```json
{
  "parent_run_id": "原 run id（重放对象，必填）",
  "run_spec": { "……既有 RunSpec，原样不改一个字段……": true },
  "dataset": {
    "snapshot_hash": "…",
    "data_version": "1d:2026-11-29+1250=987654#c=3f2a59d1",
    "identity": { "universe": ["600000.SH"], "frequency": "1d" }
  },
  "risk_rules_hash": "",
  "params": { "window": 20 }
}
```

- **没有 `idempotency_key`**：重放的意义就是「同参数可被再次提交」——服务端按 `replay:<随机>` 派生唯一键，同一份 `run_spec` 提交两次必得**两条 run + 两条证据**（§3）。
- 子 run 的 `max_attempts` 恒为 **1**：失败 / 超时由 K9 状态机判定并 `failed`，**不静默重投**（工单 ③）。
- `dataset.snapshot_hash` 与 `dataset.data_version` 必填；`dataset.identity` / `params` 缺省归一成 `{}`，非对象 = 400。`risk_rules_hash` 可为空串（= 未登记，与 `run_artifacts` 同口径）。
- `data_version` 的语义归 `tellurion-data`（内容派生文本，改行即变）；本仓**只原样存**，不解析、不参与判定。
- 响应 `202`：`{run_id, parent_run_id, evidence_id, status, run_spec_hash, dataset_snapshot_hash, data_version}`。
- 本仓**不比较结果、不下「逐位一致」结论**：是否同一冻结输入由 `(run_spec_hash, dataset_snapshot_hash, seed)` 判定，结论由调用方拿两份证据比对。

**`POST /api/runs/jobs/{id}/correlation-evidence` 请求体**（`id` = 候选 run）：

```json
{ "baseline_run_ids": ["run-v1", "run-v2"], "window": 60, "threshold": 0.5 }
```

- 上游 = analytics `POST /api/analysis/correlation`（目标契约见 ODR-075 D3）；本仓把 `candidate_run_id` 显式传过去。
- 成功 `201`：`{evidence_id, run_id, kind:"correlation", method_version, response_hash}`。**证据只追加**：同一 run 复核两次 = 两条证据。
- `method_version` 取自**上游响应**（口径标识归 analytics）；2xx 却缺它 ⇒ `502 correlation_upstream_invalid`，不落证据（fail-closed）。
- 上游非 2xx / 传输失败 ⇒ `502 correlation_upstream_failed`，报文带 `upstream_status` / `upstream_code`（上游原文只进日志且截断 512 字节）与 `attempt_id`；**不写任何证据**，尤其不写「默认通过」。
- **失败也留痕**：每次上游失败（传输层 / 非 2xx / 2xx 缺 `method_version`）都往 `run.evidence_attempts` 追加一行（`status=failed` + 本仓错误码 + 上游码 + 调用坐标），响应里的 `attempt_id` 就是它的 id；留痕写不进去 ⇒ `500 evidence_attempt_not_stored`（不静默回 502，否则门禁会以为留痕在）。证据表仍只装上游原文，见下一小节。
- 上游的结论字段只随 `response_text` 原文存在；本仓代码**不出现该字段、不据此分支**（守卫测试 `TestCorrelationEvidence_DoesNotInterpretUpstreamVerdict` 扫描源码）。

**`GET /api/runs/{id}/evidence` 响应形状**：

```json
{
  "run_id": "…",
  "evidence": [
    {
      "evidence_id": "…", "kind": "replay", "run_id": "…", "parent_run_id": "…",
      "subject_kind": "run", "subject_id": "…（= run_id）",
      "payload": { "……canonical 坐标……": true },
      "payload_hash": "…64 hex…",
      "response": { "……上游原文（仅 correlation）……": true },
      "response_hash": "…64 hex…",
      "created_at": "…"
    }
  ]
}
```

- `subject_kind` / `subject_id` 是主体坐标（`run` / `skill_job`）；主体是 run 时 `run_id` 同时给出，技能证据没有 `run_id`（omitempty）。旧行（迁移前落库）回填成 `subject_kind='run'`、`subject_id=run_id`，本读面语义不变。
- 未知 run → **404 `job_not_found`**；已知 run 但没证据 → **200 + 空数组**（「没记过」是可观测事实，不是错误）。
- 证据**只追加、按写入顺序**返回；`response` 是上游原文（逐字节可回读），`response_hash = sha256(原文)` 供调用方校验。
- 未装配证据门时本路由不注册（404）：不把「未装配」伪装成「这个 run 没有证据」。

**`GET /api/runs/{id}/evidence-attempts` 响应形状**（失败尝试，**不是证据**）：

```json
{
  "run_id": "…",
  "attempts": [
    {
      "attempt_id": "…", "kind": "correlation", "run_id": "…",
      "status": "failed",
      "error_code": "correlation_upstream_failed",
      "upstream_status": 409,
      "upstream_code": "run_result_incomplete",
      "payload": { "……发出去的调用坐标（无 method_version）……": true },
      "payload_hash": "…64 hex…",
      "created_at": "…"
    }
  ]
}
```

- **门禁三态（互斥）**：`evidence` 非空 = 做过校验且有上游原文；`attempts` 非空 = 做过但上游失败；两者皆空 = 没做。**不靠日志推断**。
- `run.run_evidence` 里**查不到任何非上游返回的行**：传输层失败（没有上游原文）只出现在本端点；4xx 的原文也只进日志与尝试码，不写证据。
- 未知 run → 404 `job_not_found`；没失败过 → 200 + 空数组；未装配证据门 → 本子资源不注册（404）。

**`GET /api/runs/{id}/evidence-pack` 响应形状（三态 + 结论，B2/B4）**：

```json
{
  "run_id": "…",
  "items": [
    { "class": "shadow_comparison", "status": "present",
      "ref": "analytics://shadow-reports/reg-1", "hash": "…64 hex…",
      "shadow": { "candidate_run_id": "…", "baseline_run_id": "…",
                  "candidate_version_hash": "…", "baseline_version_hash": "…",
                  "report_ref": "analytics://shadow-reports/reg-1", "report_hash": "…",
                  "basis": "out_of_sample", "complete": true,
                  "metrics_total": 5, "metrics_failed": 1, "…": "…" } },
    { "class": "oos_conclusion", "status": "absent",
      "reason": "账本中该 run 没有这一类证据" }
  ]
}
```

- **三态互斥**（形状由 `tellurion-contracts v0.19.0 evidence.Pack` 钉住）：`present` 必带 `ref`
  （`scheme://`）+ `hash`；`absent` / `unavailable` **不得**带 `ref`/`hash`，且必须带
  `reason`。`absent` = 查询成功、确实没有；`unavailable` = 这次读不到（账本失败 / 行存在
  但坐标或**结论**残缺）。
- **B4：`present` 必须带结论本体**（`shadow` / `oos`），且结论的 `report_ref`/`report_hash`
  与条目 `ref`/`hash` 一致、过 `Validate(run_id)`。只有坐标的条目不成立 —— 闸门要
  `complete` / `basis` / `metrics_total` / `metrics_failed` / `passed` 与版本绑定才能判
  「做完且通过」。行存在但结论缺字段 ⇒ `unavailable` 并点名缺哪项（例如
  `candidate_version_hash`），**不补默认值**。
- **任一 `unavailable` ⇒ 整个请求 503**（`code=evidence_unavailable`），响应体仍带全部
  `items` + `error` 点名读不到的类。**禁止** 200 + 空数组表示「没有」：`items` 恒非空，
  不在包里的类 = 本仓账本不拥有（`strategy_identity` / `v1_elements` 归 core 合并，B3）。
- 未知 run → 404 `job_not_found`；未装配证据门 → 本子资源不注册（404）。
- 同一类有多行时取**最后一条**（账本只追加，最后一条是最新结论），不把两次结论拼成一条。

### port（给内核用，不是 HTTP）

`JobQueue` / `WorkerRegistry` 的**方法集、签名、错误语义**见 [`ARCHITECTURE.md`](ARCHITECTURE.md) §9.2；本文件不重复，避免两份签名漂移。

> ⚠️ **`RunStateStore` 已作废**（2026-10-21 H5 裁决）：`strategy_state` 归 strategy-runtime 模块，core 写 `quant.strategy_state`，**不迁 `run`**、不经本仓 port。这里曾经写过 `Save/Load` 两方法，是旧方案的残留；不要再按它编码。

## 2. 错误码与 fail-closed 语义

> **状态两轴**（`ARCHITECTURE.md` §9.1 F8）：`status` 是**队列生命周期**（`pending|running|cancelling|completed|failed|cancelled`），`result_status` 是 **K9 三值**（`completed|invalid|failed`）。`invalid` **不是** HTTP 错误——它是跑完的结果结论（`result_status=invalid`，`error` 为空）。

| code | HTTP | 触发 | 调用方行为 |
|---|---|---|---|
| `unauthenticated` | 401 | 缺凭证 / 凭证失效 | 重新认证，不重试业务 |
| `forbidden` | 403 | 有身份无权限（含非运维调 `drain`） | 不重试；找授权 |
| `invalid_params` | 400 | 请求体 / 区间 / 窗口参数 / 未知枚举值 | 修请求，原样重试无意义 |
| `missing_idempotency_key` | 400 | 提交类端点缺 `idempotency_key` | 补键重试；**不**由服务端代生成 |
| `idempotency_conflict` | 409 | 同键 + 不同 `request_hash`（job）/ 不同 `plan_hash`（父作业） | 换键或确认意图；**不得**静默复用旧 job |
| `job_not_found` | 404 | `GET`/`DELETE` 未知 run id | 不重试 |
| `parent_not_found` | 404 | 未知 `parent_job_id`（batch / walkforward 共用） | 不重试 |
| `worker_not_found` | 404 | 心跳 / 领取 / `drain` 未知 worker | 不重试 |
| `worker_draining` | 409 | `draining` / `offline` worker 领取新活 | 停止领取；等 `offline` 回收或换 worker |
| `lease_lost` | 409 | 续租 / 上报时租约已过期、已被回收或行已终态 | **立即停止**；不得再写结果（写不进去） |
| `kernel_filter_unavailable` | 503 | worker 声明了 `kernels`，但队列实现不支持按内核过滤 | 不重试领取；换部署 / 修装配（**不**静默不过滤） |
| `parent_summary_failed` | 500 | 子 run 状态已写，但父汇总重算 / 写回失败 | 幂等重放同一上报（终态 + 同载荷是 no-op） |
| `invalid_transition` | 409 | 对终态 job / worker 做非法迁移（如 terminal job 再 `Complete`、`offline` worker 再 drain） | 读当前状态再决定 |
| `provenance_not_ready` | 409 | job 非终态，provenance 尚未写 | 退避轮询 |
| `provenance_not_found` | 404 | job 终态 `failed` / `cancelled` 且从未写 provenance（如路由拒绝 / 从未跑到写留痕那一步） | 读 job 的 `error`；不重试读取 |
| `provenance_missing` | 500 | 终态为 `completed` / `invalid` 却查不到 `run_artifacts`（数据完整性破坏） | 告警；**不得**当成功使用 |
| `rate_limited` | 429 | 同一调用方身份的令牌桶耗尽（默认 50 rps / 突发 200；探针豁免） | 按 `Retry-After` 退避重试；不并发重打 |
| `queue_full` | 429 | 待领取深度达上限（含父作业逐条入队子 run 时）；**不含**影子车道 | 按 `Retry-After` 退避重试；父记录保留，重放同一请求按幂等键补齐；**不 silently 丢弃** |
| `shadow_lane_full` | 429 | 影子车道待领取达上限（`MaxShadowPending`，默认 64）。**主车道不受影响**，主车道满也不影响影子 | 退避后重试；不要把它当 `queue_full` 处理（主任务没有被挡住） |
| `budget_exceeded` | 422 | 网格搜索：`required = planned - reused` 超过声明的 `budget.max_evaluations`（硬闸，整单拒绝） | **不要原样重试**：缩网格 / 提预算 / 等既有结论变暖；报文带 `budget` 判决（`required` / `reused` / `conflicted` / `caliber_mismatches`） |
| `artifact_conflict` | 409 | artifact 写：同 `run_id` 但身份字段（`strategy_ref` / 三 hash / kernel / engine_version / fill_timing）不同 | 不重试；确认上游是否换了身份，换身份应换 run |
| `report_conflict` | 409 | 父作业已指向**另一份**报告（`PATCH /api/runs/parents/{id}/report` 换了 `report_ref` 或 `report_hash`），原值不被覆盖 | 不重试；重算出来的报告若真不同，说明口径变了——先查清为什么同一父作业会产出两份报告 |
| `artifact_not_found` | 404 | 读路径查不到 artifact 行（写路径首次写入**不**返回本码） | 先写 artifact；不重试读取 |
| `evidence_not_stored` | 500 | 重放：子 run **已入队**但证据坐标没写进去（`run.run_evidence` 写失败 / 坐标无法编码） | run 会照常执行但没有 P1a② 坐标；**凭报文/日志里的 run id 补证**，不得当成「已重放」 |
| `correlation_upstream_failed` | 502 | 相关性：analytics 传输失败或返回非 2xx；报文带 `upstream_status` / `upstream_code` / `attempt_id` | 按上游码决定是否修参；**没有证据落库**，不重试即成功；`attempt_id` 可在 `GET …/evidence-attempts` 查到留痕 |
| `correlation_upstream_invalid` | 502 | 相关性：analytics 返回 2xx 但缺 `method_version`（上游未按契约扩展）；同样留一条失败尝试 | 联系 analytics；本仓 fail-closed，不回填默认口径 |
| `evidence_attempt_not_stored` | 500 | 相关性：上游失败**且**失败尝试没写进 `run.evidence_attempts`（留痕丢失） | 告警；门禁侧此时**无法区分**「没做」与「做了但失败」，不得当成正常 502 |
| `evidence_unavailable` | 503 | 证据包读面（B2）：至少一类证据这次读不到（账本读取失败 / 行存在但 `report_ref`、`report_hash` 残缺）。报文逐类给 `reason`，`error` 点名读不到的类 | **不得**当成「没有证据」放行或补做；按可重试错误处理（账本恢复后重读）；只有 `status=absent` 才是「确实没有」 |
| `auth_unavailable` | 503 | 受保护路由未装配鉴权闸，或无 `JWT_SECRET` 时访问写端点（第 2 态） | 联系运维；补 secret 或改用只读面，不重试业务 |
| `definition_hash_required` | 400 | research replay 缺 `definition_hash`（或为空） | 补 64 位小写 hex 的定义身份后重试；**不得**用空串 / 默认定义补齐 |
| `definition_hash_invalid` | 400 | `definition_hash` 非 64 位小写 hex（长度 / 大写 / 非 hex 字符） | 修正取值；本仓只记账、不重算（算法归 strategy） |
| `strategy_definition_mismatch` | 409 | 同 `(protocol_hash, trial_id)` 已有非 NULL `definition_hash`，新 attempt 换了定义；或注入的解析器与行内值不一致；或报告证据声明的定义 ≠ run 绑定的定义（M2 T2） | **不重试**：换策略定义 = 换了实验，应开新 trial；复核客户端带错定义身份 |
| `definition_unbound` | 409 | run 没有 research trial 行（或最新行 `definition_hash` 是 M0 遗留 NULL）——报告证据找不到绑定定义（M2 T2） | **不重试**：先走协议 replay 建立绑定；不得用空串补身份 |
| `definition_reader_unavailable` | 503 | 研究账本读不到 / store 无坐标查询能力 / 未装配——**查不了**不是「未绑定」（M2 T2） | 稍后重试；修复账本或装配 |
| `protocol_not_found` | 404 | bundle 读面查不到 `(protocol_id, protocol_version)`（M2 T2） | 修正协议坐标 |
| `role_separation_violation` | 409 | 复核声明：同一 reviewer 在同一 `definition_hash` 下占两个身份（investment reviewer / technical reviewer / approver 三元组），且未带**未过期的有限期例外**（M2 T3） | 换人或补有效例外（`exception.reason` + `exception.expires_at`）；例外事实已留痕 |
| `agent_cannot_approve` | 400 | 复核声明：`agent:` 前缀身份签 `approved`（agent 只能 proposed / challenged，M2 T3） | 改由人类签批；agent 只能写非 approved 决策 |
| `stage_mismatch` | 409 | 晋级迁移：请求的 `from` 不等于账本派生的当前态（同内容历史行命中时是幂等 200，不是本码） | 读 `GET /api/promotions/{definition_hash}` 取当前态再重发 |
| `skip_level` | 409 | 晋级迁移：目标既不是 `Next(from)` 也不是 `Prev(from)`（跳级 / 多级回退）；阶梯无破例 | 按相邻一步走；该级准入不齐就补证据 |
| `missing_evidence` | 409 | 晋级迁移：目标阶段的准入行不齐；报文**逐项点名**缺什么（bundle 类目 / 账本载荷结论 / 复核账本声明） | 按点名补齐证据与复核声明后重试；不存在「默认允许」 |
| `forward_paper_spec_missing` | 409 | 晋级迁移：`→ forward_paper` 查不到 definition_hash 相符且 state ∈ {registered, running} 的 FP spec（或 FP 控制面未接线，T7）；`→ champion_candidate` 无该定义的 FP spec | 先走 FP 控制面注册预注册 spec（§13）再重试；不得绕道跳级（会被 `skip_level` 拒） |
| `forward_paper_not_finished` | 409 | 晋级迁移：`→ champion_candidate` 时 FP 最新态未终结（registered/running 未完成；aborted 是中止，不得据此晋级）（M2 T7） | 等 FP 完成（completed）或按预注册停止（stopped）再重试；状态见 `GET /api/forward-paper/{paper_id}` |
| `paper_id_conflict` | 409 | FP spec 登记：同 `paper_id` 不同载荷（spec 一经 registered 不可改，改 = 新 paper_id，M2 T7） | 换新 paper_id 重发；不得复用旧身份换内容 |
| `spec_hash_conflict` | 409 | FP spec 登记：同 spec_hash 不同 paper_id（同一份预注册指纹只能有一个身份，M2 T7） | 确认是否重复提交；换内容 = 换指纹 = 新身份 |
| `paper_not_found` | 404 | FP 读面 / start / run-day / complete / abort 查无此 paper（M2 T7） | 核对 paper_id；先 `POST /api/forward-paper/specs` 注册 |
| `forward_paper_not_running` | 409 | FP run-day 时 paper 不在 running（含停止条件已触发后的重复执行：**停止只触发一次**，M2 T7） | 读当前态再决定；停止后的收尾走 complete / abort |
| `forward_paper_runner_unwired` | 503 | FP start / run-day 时 runner 端口未装配（`CORE_PAPER_URL` 未配置，M2 T7，fail-closed：不启动一个没人执行的 FP） | 联系运维配置 runner（日循环本体归 core T8）；不得绕过闸直接写库 |
| `forward_paper_runner_unavailable` | 503 | FP run-day：runner 上游网络失败 / 5xx（不落行，M2 T7） | 退避重试；「跑失败」与「跑成功但无成交」可区分（失败日无行） |
| `forward_paper_runner_rejected` | 502 | FP run-day：runner 上游 4xx / 响应不可解析（M2 T7） | 查 runner 侧日志；接线 / 口径问题，不是数据问题 |
| `abort_reason_missing` | 400 | FP abort 缺 reason（「为什么中止」是审计事实，M2 T7） | 补 reason 重试 |
| `dual_run_spec_conflict` | 409 | 双跑 spec 登记：同 `dual_run_id` 不同载荷，或同 `spec_hash` 不同 `dual_run_id`（spec 一经 registered 不可改，改 = 新 `dual_run_id`，M3a T2） | 换新 `dual_run_id` 重发；同一份预注册指纹只能有一个身份 |
| `dual_run_not_found` | 404 | 双跑读面 / start / days / complete / abort / switches 查无此 `dual_run_id`（M3a T2） | 核对 id；先 `POST /api/dual-runs/specs` 注册 |
| `dual_run_not_running` | 409 | 日账上报时双跑不在 running（含候选链失败后已 `stopped`：**停止只发生一次**，M3a T2） | 读当前态；`stopped` 后不再收日账，收尾走 complete / abort |
| `day_outside_window` | 409 | 日账的 `trading_day` 不在预注册窗口 `[window_start, window_end]` 内（M3a T2） | 修 `trading_day`；越窗行会让「两链比的是同一段」不再成立 |
| `day_ledger_incomplete` | 409 | complete 时没有日账 / 最后一行日账不到 `window_end`（窗口没走完，M3a T2） | 补齐到窗口末端再 complete；不得用「零件齐了」顶替「窗口跑完了」 |
| `dual_run_not_completed` | 409 | 提交切换时双跑不是 `completed`（M3a T2） | 先走 complete；未完成的双跑产不出可复核结论 |
| `conclusion_not_admissible` | 409 | 提交切换时最后一日结论不是 `consistent` / `inconsistent_attributed`（`inconclusive` / `unavailable`，M3a T2） | 补做当日或重跑双跑；容差内不等于批准，未归因的差异连候选都不算 |
| `authority_mismatch` | 409 | 切换记录的 `from` / `to` / `from_freeze_id` 与 spec 上的当前权威 / 候选 / 旧链冻结点不一致（M3a T2） | 按 `GET /api/dual-runs/{id}` 的 spec 身份重发；from 必须是当前权威 |
| `switch_already_recorded` | 409 | 该双跑已经产生过一条切换记录（一轮双跑只产一次裁决，M3a T2） | 不重试；再换一次权威是另一次双跑的结论 |
| `switch_conflict` | 409 | 同 `switch_id` 不同 `switch_hash`（M3a T2） | 换 `switch_id`；同一身份不得承载两份裁决 |
| `monitor_snapshot_not_found` | 404 | 监控读面查无该 `(definition_hash, period_start, period_end)` 的证据行（M3b T10） | 核对定义与周期；先 `POST /api/monitor/actual-vs-expected` 触发一次（或等调度跑过），无行**不等于**「没有差异」 |
| `monitor_reporter_unwired` | 503 | 监控触发时 core 只读端点未装配（`CORE_PAPER_URL` 空，M3b T10，fail-closed：不伪造一份「看起来跑过」的快照） | 联系运维配 `CORE_PAPER_URL`；读面（既有证据）不受影响，照常可用 |
| `monitor_reporter_unavailable` | 503 | 监控触发：core 传输失败 / 超时 / 5xx（**一行证据都不写**，M3b T10） | 退避重试；「读不到」不得当成「没差异」 |
| `monitor_reporter_rejected` | 502 | 监控触发：core 回 4xx（`invalid_params` / `spec_hash_mismatch` / `baseline_result_unusable`，M3b T10） | 修 spec / tolerance / 周期口径；接线问题，不是数据问题 |
| `monitor_snapshot_mismatch` | 502 | 监控触发：core 回 200 但快照过不了 `monitor.ParseActualVsExpected`（未知字段 / 派生指纹不符），或快照的定义 / 周期不是本次 target（M3b T10） | 查 core 侧版本与 spec 口径；**不重试**，先对齐两边契约 |
| `monitor_evidence_unwired` | 503 | 监控触发 / 读面：证据账本未装配（M3b T10） | 装配问题，联系运维 |
| `monitor_evidence_unreadable` | 500 | 监控读回：既有证据行的载荷读不出来（账本里的行坏了，M3b T10） | 告警；不得猜「它大概说了什么」，按数据完整性问题处理 |
| `revalidation_source_unwired` | 503 | 再验证触发：core 只读触发源未装配（`CORE_PAPER_URL` 空，M3c T13，fail-closed：不伪造一份「看起来查过」的触发） | 联系运维配 `CORE_PAPER_URL`；读面（既有触发行）不受影响 |
| `revalidation_source_unavailable` | 503 | 再验证触发：core 传输失败 / 超时 / 5xx（**一行证据都不写**，M3c T13） | 退避重试；「读不到」不得当成「没触发」 |
| `revalidation_source_rejected` | 502 | 再验证触发：core 回 4xx（`invalid_params`，M3c T13） | 修 `definition_hash` / `observed_at` / `baseline` 口径；接线问题，不是数据问题 |
| `revalidation_source_mismatch` | 502 | 再验证触发：core 回 200 但响应过不了复核（未知字段 / 不是恰好 8 条 / 顺序不符 / 身份或时刻不一致 / 三态与坐标自相矛盾），M3c T13 | 查 core 侧版本与口径；**不重试**，先对齐两边契约；一行都不写 |
| `revalidation_evidence_unwired` | 503 | 再验证触发 / 读面：证据账本未装配（M3c T13） | 装配问题，联系运维 |
| `revalidation_evidence_unreadable` | 500 | 再验证读回：既有触发行载荷读不出来（M3c T13） | 告警；按数据完整性问题处理，不猜载荷内容 |

**限流（ORCH-RATELIMIT，2026-11-12）**：与 data / risk / analytics / strategy 同口径，按调用方身份的**令牌桶**（`internal/httpapi/limit.go`，进程内、不跨副本，不引新依赖）。

- 分桶键 = `username` → `subject` → `open-access`（服务 token 只有 `sub`；无身份概念时全体共用一个开放桶）；默认 **50 rps / 突发 200**，部署可用 `-rate-limit` / `-rate-limit-burst` 覆盖（默认值与兄弟仓一致，<=0 关闭）。
- **鉴权先于限流**：401 / 403 永远不会被 429 顶替；超限 = `429` + `code:"rate_limited"` + `Retry-After: 1`。
- **所有 429 都带 `Retry-After`**：除 `rate_limited` 外，`queue_full` 同样带该头，调用方据此区分「限流 / 队列满」与「服务坏」。
- **探针豁免**：`/healthz` / `/readyz` 挂在进程入口的 mux 上（不进业务路由表），不占限流桶。

**非错误语义**：同幂等键重复提交 → **200 + 原 `job_id` + `idempotent_replay:true`**（视为成功，不重复跑）；取消 `running` → **202 + `cancelling`**（轮询确认终态）；取消 `pending` → **200 + `cancelled`**；取消终态 → 200 原状态（幂等）。

> **「没有 worker」不是提交错误**：任务照常入队（202，durable），`GET /api/runs/workers` 返回空列表供运维扩容。旧契约里的 `no_worker` 503 会让调用方误以为没入队而重试/放弃——**已从错误码集移除**（2026-10-22 对表裁决）。真正需要 worker 的同步面在本仓不存在（红线：所有 run 异步）。

**fail-closed 四条**：
1. **未注册内核 / 未登记 market** → 提交期拒绝（`invalid_params`），job 行都不落（`EngineRegistry` / `MarketRouter` 的现有语义，零静默回退）。
2. **幂等键缺失** → 拒绝；服务端**不**从请求内容派生**调用方提交的**幂等键（派生会把两个不同意图静默合并）。子 run 的键是另一回事：由父记录 id + 计划序号派生（施工 ⑩，见 §3）。
3. **`request_hash` 算不出**（canonical 编码失败）→ 拒绝。
4. **三 hash 不是入队门槛**：它们是 run 开始后才算出的**产物**（QT-63）。入队只校验三份引用可解析；终态 `result_status ∈ {completed, invalid}` 必须能在 `/provenance` 取到三 hash，取不到 → `provenance_missing`（数据完整性，不是正常路径）。

## 3. 幂等性与重试

- **提交类端点**（`POST /jobs`、`POST /parents`）**必须**带客户端提供的 `idempotency_key`；服务端**不派生**（见 §2 fail-closed ②）。
- job：同键 + 同 `request_hash` → 返回**原 id**（200，`idempotent_replay:true`）；同键 + 不同 `request_hash` → 409 `idempotency_conflict`。`request_hash = sha256(canonical request_json)`，canonical 规则随 RunSpec（QT-03）冻结，改规则 = MAJOR。
- 父作业：身份是 **`plan_hash = sha256(plan_canonical)`**，不是幂等键——**同一份计划（即使换了 `idempotency_key`）返回同一 `parent_job_id`**（200，`idempotent_replay:true`）；同键但计划不同 → 409 `idempotency_conflict`。数据库侧由 `parent_jobs(plan_hash)` 唯一索引兜底（`db-schema.md` §5）。
- 子 run（施工 ⑩）：幂等键 = `parent:<parent_job_id>:<child_index>`（**stable**；改规则 = MAJOR）。同一计划重放派生出同一批键，因此「父行已写、子 run 未入完」可以靠重放同一 POST 补齐：父行按 `plan_hash` 返回原行，子 run 按键逐条命中原行。入队中途遇 429 `queue_full` 时**父记录不回滚**（两步没有跨表事务），调用方退避后重放即可。
- **取消幂等**：已取消再取消 → 同终态；`pending` 直接 `cancelled`，`running` 先 `cancelling` 再由 worker 确认。
- **`drain` 幂等**：重复 drain → `nil`；`offline` 再 drain → `invalid_transition`。
- **租约与重试**：`running` 的租约过期 → 回 `pending` 且 `attempts+1`；超过 `max_attempts` → `failed`（`attempts_exhausted`）。租约丢失的 worker **禁止**再写结果（`ErrLeaseLost`），否则两个 worker 会各写一份终态。
- 三 hash 相同 + 参数相同 → 可复用已完成结果（可选优化，但必须由 hash 决定，不能猜）；复用不改变「每次提交仍是一个有身份的 run 行」这一审计事实。
- **artifact 写（2026-11-07，G2 ③）**：身份 = `run_artifacts` 的身份字段全集（`db-schema.md` §1 + `ARCHITECTURE.md` §9.5，13 项）。首次 → `201`；同身份重放 → `200` + 原行且 **`created_at` 不刷新**；同 `run_id` 不同身份 → `409 artifact_conflict` 且原行不被覆盖。判定唯一入口是 `ArtifactStore.SaveArtifact`（PG `ON CONFLICT (run_id) DO UPDATE … WHERE 身份全等`；0 行受影响 = 冲突）。HTTP 层的 `GetArtifact` 只用于选 201/200，不参与冲突判定。
- **重放（2026-11-30，P1a）刻意不幂等**：`POST /api/runs/replays` 不接受客户端幂等键，服务端按 `replay:<随机>` 派生唯一键——同一份冻结输入重放两次得到两条独立 run 与两条证据。这是与 `POST /jobs` 相反的取舍：门禁要看的是「同一输入的多次执行」，把第二次压成幂等命中就把证据抹掉了一次。子 run `max_attempts=1`，失败不重投（§3 通用租约重试**不适用于**重放任务）。
- **证据只追加（2026-11-30，P1c）**：`run.run_evidence` 没有 upsert 语义；同一次相关性复核两次就是两条证据，`evidence_id` 唯一（PG 主键 / 内存实现显式查）。

## 4. 版本与兼容

- **状态机**：job 的 `status` 是队列生命周期，K9 `result_status` 是结果结论（两轴，不合并）。新增**非终态** = MINOR（旧客户端按"未完成"处理）；新增**终态** = MAJOR（旧客户端可能永远等待）；改终态语义 = MAJOR。`result_status` 只允许 K9 三值，第四值 = 契约变更（SPEC 评审）。
- **三 hash 的算法变更** = MAJOR（历史 run 的坐标会变；`run_artifacts` 是冻结面）。
- **端点只增不删**；取消从「`pending` 删行」改「取消保留」是语义变更 = MAJOR，必须给旧消费方切换窗口（`ARCHITECTURE.md` §9.7 R1）。
- **X5c worker 端点（施工 ⑪）**：新增端点 / 新增 wire code / `GET /jobs/{id}` 加 `cancel_requested` 都是 **MINOR**（旧客户端不读新键即可）；`kernels` 空数组归一成 NULL 是**修复**既有实现的语义，不改变 wire 形状。
- 详细版本矩阵见 [`ARCHITECTURE.md`](ARCHITECTURE.md) §9.6；不在本文件重复。

## 5. 不提供什么（边界）

- 不做策略执行（引擎在 core）
- 不做结果分析（那是 analytics）
- 不做数据准备（那是 data）
- 不做风控裁决（那是 risk / core）
- 不做调度 UI（ui 自己画）
- **不存结果内容**：`run` 只存 `result_uri` 指针 + 三 hash；结果明细归 core 的 state store / artifact 服务（`ARCHITECTURE.md` §9.7 R2）。
- **不接管 core 的旧端点**：`/api/backtest`、`/api/batch`、`/api/walkforward` 在 O0 切换前仍归 core；本仓的 `/api/runs/*` 是目标面，不反向代理旧路径（双真相见 §9.7 R1）。
- **不解析 `backtest_jobs.result` 的错误串**、不重算 `status`：K9 的 `status` 由引擎产出，本仓原样透传。

## 6. 鉴权现状（全量 R5，2026-11-09）

- **代码登记**：`internal/httpapi/policy.go` 的 `AuthStatus = "all-endpoints-authenticated"`（2026-12-08 由 `all-endpoints-service` 改名：五维监控与再验证触发的读面允许 viewer、写面允许 trader·admin 或 service，`/api/*` 仍**全部要凭证**）与策略表（`/api/*` 全部 **56** 条路由；除监控两条与再验证读取面外 → `service` 角色；含 2026-12-01 新增的网格 1 / 影子 1 / 技能 3、2026-12-06 起的协议主账 7、M2 T2 的报告证据 3 + bundle 读面 1、M2 T3 的晋级账本 3、M2 T7 的 FP 控制面 6、M3a T2 的双跑控制面 8、M3b T10 的监控 2、**M3c T13 的再验证触发 2**）。
- **全量 R5（2026-11-09，`SVC-ORCH-G1`）**：每一条 `/api/*` 路由都过 `requireAuth`——未装配鉴权 → 503 `auth_unavailable`，无凭证 → 401，角色不足 → 403。公开面只有进程入口的 `/healthz`（进程活着）与 `/readyz`（装配齐）。`service` 是**服务间**角色：core worker（领取 / 续租 / 上报 / artifact）与 analytics（父作业提交 / 查询）持同一档；真人今天走 core 入口，不直连本仓（**例外**：M3b T10 的监控两条，读写面允许 trader / admin，读面再加 viewer；M3c T13 的再验证 `POST` 只有 service——评估是服务间动作，`GET` 允许 viewer / trader / admin / service）。
- **wire 形状归 contracts（2026-11-09）**：claim / provenance / 父作业提交三类形状已统一为 `contracts/run`（`ClaimView` / `ProvenanceView` / `ParentSubmitRequest` 族），本仓与 core 不再各写一份；§1 的字段表仍是对外行为描述，形状的唯一 Go 实现在契约包。
- **fail-closed 与三态（2026-11-12 收紧）**：受保护路由未装配 Authorizer → `503 auth_unavailable`；无凭证 → `401 unauthenticated`；非 service → `403 forbidden`。启动/运行分三态：
  1. **有 `JWT_SECRET`** → 全闸；
  2. **无 secret + 无显式声明** → **回环绑定**：进程能起，读端点公开，写端点（含 `POST /api/runs/jobs`、worker claim/lease/result、artifact 写）一律 `503 auth_unavailable`；
     **非回环绑定**：拒绝启动（与兄弟仓统一）。
  3. **无 secret + 显式声明**（`AUTH_INSECURE_EXPOSURE=loopback-published`，或显式 `AUTH_ALLOW_INSECURE=true` / `-allow-insecure=true`）→
     **任何绑定都放开**（写面无鉴权），启动 WARN 同时写出「写面无鉴权」与绑定地址；非回环绑定额外点名「已对外暴露」。
     未知声明值 / `AUTH_ALLOW_INSECURE=false` 且无 secret → 拒绝启动。
  锚点 = `TestAuthPostureThreeStates`（三态状态码 + code）、`TestResolveAuthMode`（启动裁决与拒绝条件）、
  `TestLogAuthPosture`（第 3 态 WARN 两件事齐）、`TestAuthState3NonLoopbackServesWrites`（非回环 + 显式声明 → 能起且写面 202）。
## 9. 协议化研究（V3 M0-01，2026-12-06）

> 形状归 **`tellurion-contracts/research`（`v0.26.1` 已发布）**：本仓不复制第二份 wire 形状，canonical/hash 与 Validate 全部调用契约实现（`internal/research` 只保留存储、replay 折装、预算与三态映射）。全部路由 `service` 角色。

| 方法 / 路径 | 用途 | 状态码 |
|---|---|---|
| `POST /api/research/specs` | 登记 ResearchSpec（校验 + 重算 hash，幂等） | 201 新建 / 200 幂等 / 400 `invalid_params` / 400 `hash_mismatch` |
| `GET /api/research/specs/{id}/{version}` | 读回 identity + canonical | 200 / 404 `research_not_found` |
| `POST /api/research/protocols` | 登记协议（创建即冻结；校验全部 refs） | 201 / 200 / 400 / 404 `ref_not_found` / 409 `ref_hash_mismatch` / 409 `research_conflict` |
| `GET /api/research/protocols/{id}/{version}` | 读回 identity + canonical + 冻结身份 | 200 / 404 |
| `POST /api/research/protocols/{id}/{version}/replay` | 按冻结协议启动 replay（`definition_hash` **必填**） | 202 新建 attempt / 200 幂等重放 / 400 `definition_hash_required` / 400 `definition_hash_invalid` / 409 `strategy_definition_mismatch` / 400 `invalid_params` / 409 `trial_budget_exhausted` / 503 `calendar_unavailable` / 503 `walkforward_unavailable` / 503 `universe_resolver_unavailable` / 409 `universe_unavailable` / 409 `universe_not_research_only` |
| `GET /api/research/protocols/{id}/{version}/trials` | trial / attempt 列表 + 计数 | 200 / 404 |
| `GET /api/research/trials/{trial_id}` | 单 trial 全部 attempt + 三态结论 | 200 / 404 |
| `POST /api/research/trials/{trial_id}/oos-evidence` | **生产**该 trial 最新 attempt 的 OOS 证据（**无入参**） | 201 新建 / 200 同载荷幂等 / 409 `replay_not_ready` / 409 `window_lock_incomplete` / 409 `run_not_ready` / 409 `run_not_found` / 409 `version_hash_unavailable` / 502 `core_rejected` / 503 `core_unavailable` / 503 `oos_producer_unavailable` |

**OOS 证据生产端点（C3，2026-12-07）**：`POST /api/research/trials/{trial_id}/oos-evidence` 与 `POST /api/runs/jobs/{id}/oos-evidence`（调用方自报）**分工不同**：前者**不接受任何字段**（调用方传字段即 400），载荷每一项都由生产者从既有坐标取——折边界取父记录上 core 签发的窗锁、逐窗四指标取 core 报告、`overall_pass` 取 core metrics 响应、`candidate_version_hash` 取 `run.run_artifacts.version_hash`，`report_ref = core://walkforward/metrics/<parent_job_id>`、`report_hash = sha256(core 响应原字节)`。主体坐标取该 trial **最新 attempt** 的 `parent_job_id`（重试后旧 attempt 的父作业仍可另行取证，本端点只认最新一次执行）。201 = 新写入一行；200 = 同载荷幂等重放（**不追加第二行**）。

**C3 错误码补充（OOS 生产者侧，2026-12-07）**：core 读不到 / 拒绝是依赖面问题（`503 core_unavailable` / `502 core_rejected`）；「子 run 还没跑完」「锁没复判」「缺 version_hash」是状态问题（`409 run_not_ready` / `409 window_lock_incomplete` / `409 version_hash_unavailable`）；trial 还没有 `parent_job_id` ⇒ `409 replay_not_ready`；生产端点未装配 ⇒ `503 oos_producer_unavailable`。

**入参纪律**：`replay` 只接受 `{idempotency_key, definition_hash, trial_id?}`——`definition_hash` 是**必填**的 64 位小写 hex（T6，2026-12-07；空 ⇒ 400 `definition_hash_required`，坏 hex ⇒ 400 `definition_hash_invalid`）；**没有**日期 / 票池 / 成本 / 参数；未知字段由 `DisallowUnknownFields` 直接 400（「传个日期想覆盖冻结值」在传输层就失败）。同 `(protocol_hash, trial_id)` 换定义 ⇒ 409 `strategy_definition_mismatch`（换定义 = 换实验，不是重试）；读回 NULL 的 M0 遗留行只能报 `unbound_legacy`，**绝不**报 verified。`GET trial` 的结论**不接受**调用方自报成交数或环境故障：`overall_pass` 来自 core 指标、逐折成交数来自 core 逐窗 `total_trades`（`research.TradeCountSource`），读不到 ⇒ `inconclusive`（`trade_count_unavailable`）。

**三态优先级**：依赖不可用（core / data / DB / 账本连接失败 / 门未装配）⇒ `environment_failed`，高于 `inconclusive`；账本可达但该类证据缺失或坐标残缺 ⇒ `inconclusive`；未执行 ⇒ `uncovered`；`failed` 一旦成立不被后续环境故障改判。M0 的 `passed` 也只是 `research_only`，**不产生 champion 资格**（`legacy/unfrozen` 与 `retrospective_replay` 均不可晋级）。

**真实 owner 联调（C1，2026-12-07）**：协议登记与 replay 不再只做形状校验，而是真的去 owner 那里对拍 / 解析。

- **登记时对拍 refs**（`research.HTTPResolver.Resolve`）：`universe_ref` 打 data 的 `GET /internal/research/universes/{id}/{version}`，`label_ref` 打 analytics 的 `GET /internal/research/labels/{id}/{version}`。身份键按 owner 真实 wire 取——data 回 `universe_id`、analytics 回 `label_id`（**不是** `id`）；owner 回的身份与请求不符 ⇒ `404 ref_not_found`（拒绝「最新版本」式的隐式解析），`content_hash` 不符 ⇒ `409 ref_hash_mismatch`。该 owner 基地址未配置 ⇒ **跳过对拍**（显式的「未装配」，不声称已对拍）；传输层失败 / 非 2xx / 载荷不是引用形状 ⇒ 一律 `ref_not_found`（fail-closed，不因读不到而放行未核实的引用）。
- **replay 前解析票池**（`ResolveMembers` → `validateResearchResolution`）：以冻结协议的 `base_run_spec.start_date` 为 `as_of` 调 data 的 `POST /internal/research/universes/{id}/{version}/resolve`。研究旗标闸四条同时成立才放行——`pit_eligible=false`、`pit_assertion=not_asserted`、`registration_mode=retrospective_replay`、`evidence_eligibility=research_only`，任一漂移 ⇒ `409 universe_not_research_only`；`status != ok` / `unavailable_count > 0` / 成员为空 ⇒ `409 universe_unavailable`（**缺上市数据不默认放行**）；解析门的身份 / 版本 / `as_of` 漂移 ⇒ `404 ref_not_found`，hash 漂移 ⇒ `409 ref_hash_mismatch`；解析门未装配或上游不可达 ⇒ `503 universe_resolver_unavailable`。**这条腿只用研究专用端点**，不走 data 的 `ResolveUniverse` 显式符号路径（那条恒 `pit_eligible=true`）。
- **成员注入**：解析出的符号按字典序注入下发给 worker 的 base RunSpec 的 `stock_pool` 字段（契约 `BaseRunSpec` 无此字段，经 map 往返加键，其余字段字节不变）；幂等重放不再重新解析。
- **依赖失败不记账**：日历 / 提交器 / 票池解析门在**提交前**失败时返回错误且**不落 attempt**（预算不被环境故障吃掉）。
- **装配**（`cmd/orchestrationservice`）：`-data-url` / `DATA_URL`、`-data-token` / `DATA_SERVICE_TOKEN`（退回 `SERVICE_TOKEN`）、`-analytics-url` / `ANALYTICS_URL`、`-analytics-token` / `ANALYTICS_SERVICE_TOKEN`。`DATA_URL` 同时供交易日历读回（`GET /api/v1/trading/calendar`，空日历 / 非 2xx / 形状不符 ⇒ `503 calendar_unavailable`，不猜交易日）。两个基地址都空 ⇒ resolver 为 nil（登记只做形状校验），但 replay 的成员解析**恒 fail-closed**。
- **service token 的签发 / 分发不在本仓**：归 `tellurion:QT-77`；本仓只校验。

**真实 core WFA replay（C3，2026-12-07）**：`internal/researche2e` 保留原骨架（httptest 夹具 + 桩，无 skip 的接缝证明），另加**真栈腿** `TestRealReplayAgainstStack`（`real_replay_test.go`）——登记 → replay → 父作业收敛 → OOS 证据 → 三态结论 → 重试计数，全程打真实 orchestration / core / PG。缺 `C3_REAL_ORCHESTRATION_URL` 时 **skip**（不是通过）；坐标（universe / label / snapshot）走环境变量带默认值，**缺坐标 `t.Fatalf`**，不许用占位值跑假绿。坐标变量：`C3_E2E_UNIVERSE_ID|_VERSION|_HASH`、`C3_E2E_LABEL_ID|_VERSION|_HASH`、`C3_E2E_SNAPSHOT_IDENTITY`、`C3_E2E_DATA_VERSION`、`C3_E2E_PROTOCOL_ID`、`C3_REAL_TIMEOUT`。

- **协议身份默认每次运行新开**（`c3-real-replay-e2e-<UTC>`）：预算按 attempt 计且 `MaxTrials` 冻结为 3，固定 ID 跑三次就撞 `409 trial_budget_exhausted`。新身份**不改变任何冻结参数**。
- **重试不重新执行**：父作业身份是 `plan_hash`（内容寻址，见 §1「批量 / 前向」），所以同一份冻结计划即使换 `idempotency_key` 也返回**同一 `parent_job_id`**（`created:false`）。重试记录的是**新 attempt**（旧 attempt 保留、计数 +1），不重跑 WFA。这是文档化行为，不是缺陷；需要真正重跑必须换计划内容（新协议版本 / 新窗口）。
- **成本口径的如实边界**：core worker 的 `specEnvelope`（`tellurion:internal/orchestrationworker/spec.go`）**不读** `commission_rate` / `slippage_rate` / `seed`——协议冻结的三个字段在下发时被 `json.Unmarshal` 静默丢弃，引擎实际取值来自部署配置 `config/analysis-service.yaml` 的 `backtest.commission_rate`（当前显式 `0.0003`）与 contracts `fees.DefaultSlippageRate`（当前 `0.001`，YAML 刻意不覆盖）。C3 本次真跑**数值恰好等于协议冻结值，但靠的是部署配置巧合，协议并未强制**。要真正锁定成本口径，须由 core 侧接住这三个字段（或由编排下发 `kind=shadow_spec` 证据复核），属 C4 / core 侧后续项。
- **`environment_failed` 的可达边界（2026-12-07 真栈实测）**：`GET /api/research/trials/{id}` 的结论仍是 HTTP 200 + `conclusion.status=environment_failed`（core 不可达 ⇒ `walkforward_result_unreachable`；账本读不到 ⇒ `evidence_ledger_unreachable`，两者都**优先于**已成立的 `failed`，故障解除后回到 `failed`）。但**整库不可达**时该端点先崩在 trial 行读取 ⇒ `500 internal`（同时 `/readyz` 503），**不返回结论**——读面整体不可用时不假装「有结论」。流向与失败表见 `dataflow.md` §9.1。

## 10. 旧读面的 registration 标记（M0 出口 #4，2026-12-07）

> 判据来源：`tellurion-docs:docs/V3-HANDOFF/source/02-v3-0-m0-implementation-design.md` §10.1
> 「旧 run/artifact/evidence 永久可读；**新增** `legacy`/`unfrozen` 标记，不改旧字段语义」
> 与 §9.2 第 5 条「旧探索/旧报告读面：标 `legacy/unfrozen`，不可晋级」。
> 主任 2026-12-07 裁决：**补实现**（不是改验收口径）。

**判据只有一条**：这条对象是不是**研究协议路径**产生的 —— 研究账本 `run.research_trials`
里有没有一行命中它的坐标（`run_id` 或 `parent_job_id`）。trial 行是唯一权威；不靠
`kind=oos` 之类的证据形状猜（自报写入口也能写 oos），也不靠时间先后猜。

| 覆盖的旧读面 | 标记位置 |
|---|---|
| `GET /api/runs/jobs/{id}` | 响应体新增 `registration` |
| `GET /api/runs/jobs`（列表） | **逐行** `jobs[].registration`（一次批量查账本，不逐行打） |
| `GET /api/runs/{id}/provenance` | 契约 `ProvenanceView` **原样内嵌** + 新增 `registration`（旧字段与顺序一个不动） |
| `GET /api/runs/{id}/evidence` | 响应体新增 `registration` |
| `GET /api/runs/{id}/evidence-attempts` | 响应体新增 `registration` |
| `GET /api/runs/{id}/evidence-pack` | 响应体新增 `registration`（200 与 503 两条分支都带） |
| `GET /api/runs/parents/{id}` | 响应体新增 `registration`（逐子 run 的标记在 `GET /api/runs/jobs/{id}`） |

```json
"registration": {
  "registration_mode": "legacy_unfrozen",   // 或研究对象的冻结原值，如 retrospective_replay
  "evidence_eligibility": "research_only",  // 旧对象省略该键（不发明契约词表之外的值）
  "legacy": true,                           // 旧对象 true / research 对象 false
  "unfrozen": true,                         // 同上
  "promotion_eligible": false,              // 由 CheckPromotionEligibility 现算
  "trial_id": "…",                          // research 对象指向命中的 trial（取最新 attempt）
  "reason": "no_research_registration"      // 见下表
}
```

**判定边界（`reason` 词表）**

| reason | 何时 | 标记 |
|---|---|---|
| `no_research_registration` | 账本读得到、这条坐标上没有研究 trial | `legacy` / `unfrozen` |
| `research_ledger_unconfigured` | store 未实现坐标查询能力 / research service 未装配 | 保守 legacy |
| `research_ledger_unreachable` | 账本读失败（连接 / 扫描） | 保守 legacy |
| `research_protocol_unreachable` | trial 命中但冻结协议读不回 | 保守 legacy |
| `research_registered` | research 对象且**可**晋级（未来版本才有） | 非 legacy |
| `not_promotion_eligible` | research 对象但按 M0 判据不可晋级（`research_only` / `retrospective_replay`） | 非 legacy |

**三条硬纪律**

1. **additive**：旧字段一个不动、语义不改、状态码不变；`ProvenanceView` 的 wire 字节由
   `TestProvenanceWireShapeUnchanged` 继续钉住（内嵌不改字段顺序）。
2. **旧读面必须永久可读**：判定**不返回 error** —— 账本坏了 / 未装配时读面仍 200，
   只把标记保守落成 `legacy` + 可区分的 `reason`（绝不把旧对象说成预注册）。
   代价如实登记：账本不可达期间，research 对象会被**误标成 legacy**（保守方向，
   `reason` 可区分），不会反向洗白。
3. **晋级资格不另写一份**：`promotion_eligible` 由 `research.CheckPromotionEligibility`
   现算 —— 这条判据此前只有单测、没有生产调用方，读面把它接上之后 409 `legacy_unfrozen`
   的语义与读面标记同源。

**不覆盖（边界）**：worker 打活面（claim）与技能读面（`/api/runs/skills/*`）不是 M0 的
「旧 run / artifact / evidence」集合，本次不加标记；写入口（`POST …/artifacts`、
`POST …/oos-evidence` 等）也不改。

## 11. 策略级证据聚合与报告证据（V3 M2 T2，2026-12-07）

**三类报告证据**（`run.run_evidence` 新 kind，只追加）：`batch_event_diff`（差异归因三态：`consistent` / `inconsistent_attributed` / `inconclusive`）、`investment_validation` / `technical_validation`（复核四态：`approved` / `rejected` / `challenged` / `incomplete`）。载荷四要件：`report_ref`（`scheme://` 可寻址）、`report_hash`（64 hex）、`conclusion`（闭集）、`definition_hash`（64 hex）+ `completed=true`（半成品不得入账）。**定义归属闸**：写入前 `research.AssertReportDefinition` 校验「报告声明的定义 == run 在 `research_trials` 绑定的定义」，不等 ⇒ 409 `strategy_definition_mismatch`，查不到 ⇒ 409 `definition_unbound`，查不了 ⇒ 503 `definition_reader_unavailable`（三者互斥，不互相冒充）。

**EvidenceBundle 读面**（`GET /api/evidence-bundles/{definition_hash}`）：策略级实时聚合，**不落表、不重算指标**（ADR-053 D10）。聚合口径：按 `(protocol_id, protocol_version)` 定位协议 → 取该协议下 `definition_hash` 逐字相符的 trial → 逐 run 读证据账本，每类取 `created_at` 最新一行；有行但结论不可读（含绑定别人的定义）⇒ 该类 `unavailable`；部分 run 可读且无该类 ⇒ `absent`；全部 run 读不到 ⇒ `unavailable`。`strategy_identity` 走 strategy 定义读面（`DefinitionReader` 端口注入；未装配 ⇒ `unavailable + definition_reader_unwired`，不伪造 present）。`trial_counts` 口径：`attempts`=全部 attempt 行数；failed/inconclusive/environment_failed/uncovered 按**每 trial 最新 attempt** 的状态计 trial 数；`amendments` = 行数 − 不同 trial 数。响应含 `evidence_id`（稳定身份）与 `content_hash`（内容指纹，算法归 contracts，本仓不复制）；`coverage` 与 `unresolved` 由 items 机械派生。**C-2 边界**：非协议 run 整体 `unavailable + not_protocol_run`，不得造空 bundle。

## 12. 策略晋级账本与双重复核（V3 M2 T3，2026-12-07）

> 形状归 **`tellurion-contracts/promotion` + `tellurion-contracts/review`（`v0.27.0` / `v0.28.0`）**：迁移行与复核声明的 wire 形状、内容指纹（`transition_hash` 域标签 `tellurion.promotion.transition/v1`）与声明身份（`review_id` 域标签 `tellurion.review.attestation_id/v1`）全部调用契约实现，本仓只记账与判准入（C-1：策略晋级账本归 orchestration）。全部路由 `service` 角色。

| 方法 / 路径 | 用途 | 状态码 |
|---|---|---|
| `POST /api/promotions/reviews` | 入账一条复核声明（`review.Attestation` JSON + 可选 `exception{reason, expires_at}`）；review_id 由内容派生，服务端复算 | 201 新建 / 200 幂等（同 review_id 同载荷）/ 400 `invalid_params`、`agent_cannot_approve` / 409 `role_separation_violation`、`idempotency_conflict`（同 id 不同载荷） |
| `POST /api/promotions/transitions` | 执行一次晋级迁移（先判相邻边与目标级准入，再落 `run.strategy_promotions`） | 201 新建 / 200 幂等（同 transition_hash）/ 400 `invalid_params` / 404 `protocol_not_found` / 409 `stage_mismatch`、`skip_level`、`missing_evidence`、`forward_paper_spec_missing` |
| `GET /api/promotions/{definition_hash}` | 当前态（由最新迁移行派生，无行 = `draft`）+ 全部迁移历史 + 各身份最新复核摘要 | 200（未知定义不是 404：`draft` 是真实状态）/ 400 `invalid_params` |

**三条硬纪律**

1. **只追加、不物化**：两张账本表（`run.strategy_promotions` / `run.promotion_reviews`）没有 UPDATE / DELETE；回退是新增一行；当前态 = 定义下 `id` 最大迁移行的 `to`，永不落成状态列。`evidence_id` / `evidence_hash` 一律来自 T2 的 EvidenceBundle，本仓不自算第二套指纹。
2. **准入读账本载荷**：bundle 条目只带坐标；`batch_event_diff` 的结论闭集（`consistent` / `inconsistent_attributed`，`inconclusive` 可入账不得晋级）、`shadow_comparison` 的 `basis=out_of_sample && complete && metrics_failed=0`、`oos` 的 `passed` 都从 `run.run_evidence` 最新行解出；复核账本（`run.promotion_reviews`）每身份最新声明参与 `independently_challenged` / `champion_candidate` / `frozen_champion` 判定。缺一即拒 409 `missing_evidence`，报文逐项点名。
3. **C-3 / C-4**：`event_validated` 的迁移行 reason 固定追加 `event_kernel=registered_not_authoritative`（core 已注册该内核、K3 权威切换未完成；本级只是装配层一致性结论，不宣称事件权威）；角色分离（同人不得占 investment reviewer / technical reviewer / approver 两个身份）破例必须**有限期**（reason + expires_at，过期即拒，沿用 `domain.SignOff` 口径）且例外事实落账留痕（`exception_reason` / `exception_expires_at`）；`agent:` 身份不得签 `approved`。

**不可达级（T7 施工后的现状，2026-12-07）**：`forward_paper` 与 `champion_candidate` 的 FP 判据已接入 T7 控制面（见 §13）——FP 控制面未接线、或查不到 definition_hash 相符且 state ∈ {registered, running} 的 spec 时，`forward_paper` 恒 409 `forward_paper_spec_missing`；FP 最新态未终结（registered/running/aborted）时 `champion_candidate` 409 `forward_paper_not_finished`。frozen_champion 的回退必须在 reason 里带解冻审计坐标（`scheme://`）；解冻执行归 strategy（T4），本仓只留痕。

**装配边界**：三条路由只在「研究账本 + 证据门 + 晋级账本」三件装配齐时注册（同 T2 风格）——迁移门禁聚 EvidenceBundle，少一半装配就会把「读不到」伪装成「没有证据」。strategy 定义读面（T4）未接入不影响前五级迁移（bundle 的 `strategy_identity` 如实 `unavailable`），但 champion 级的 `coverage != unavailable` 判据会被该类挡住（fail-closed 方向正确）。

## 13. ForwardPaper 控制面（V3 M2 T7，2026-12-07）

> 形状归 **`tellurion-contracts/forwardpaper`（`v0.28.0`）**：预注册 spec 的 wire 形状与指纹（`ComputeSpecHash`，域标签 `tellurion.forwardpaper.spec/v1`）、停止条件六值闭集与日循环行的 `Validate` 全部调用契约实现，本仓只做控制面（C-5：**日循环 runner 本体归 core T8 的 `cmd/paperday`**；本仓留 `Runner` 端口 + `HTTPRunner` 客户端）。全部路由 `service` 角色。生命周期与 fail-closed 流向见 [`dataflow.md`](dataflow.md) §13。

| 方法 / 路径 | 用途 | 状态码 |
|---|---|---|
| `POST /api/forward-paper/specs` | 登记一份预注册 spec（body = Spec JSON；`spec_hash` 由服务端复算，调用方传值不一致即 400） | 201 新建 / 200 幂等（同 paper_id 同载荷）/ 400 `invalid_params`（形状 / 停止条件）/ 409 `paper_id_conflict`、`spec_hash_conflict` |
| `POST /api/forward-paper/{paper_id}/start` | `registered → running`（body `{actor}`） | 200 `{paper_id, state:"running"}` / 400 `invalid_params` / 404 `paper_not_found` / **503 `forward_paper_runner_unwired`（runner 未装配，fail-closed）** / 409 `invalid_transition` |
| `POST /api/forward-paper/{paper_id}/run-day` | 执行一个交易日（body `{trading_day:"YYYY-MM-DD"}`；幂等：该日已有行 ⇒ 200 读回） | 201 新日行 / 200 幂等读回 / 400 `invalid_params` / 404 `paper_not_found` / 409 `forward_paper_not_running`、`invalid_transition` / 503 `forward_paper_runner_unwired`、`forward_paper_runner_unavailable` / 502 `forward_paper_runner_rejected` |
| `POST /api/forward-paper/{paper_id}/complete` | `stopped / running → completed`（body `{actor}`） | 200 `{paper_id, state:"completed"}` / 400 `invalid_params` / 404 / 409 `invalid_transition`（aborted / registered 不可 complete） |
| `POST /api/forward-paper/{paper_id}/abort` | 任意非终态 → `aborted`（body `{actor, reason}`；reason 必填） | 200 `{paper_id, state:"aborted"}` / **400 `abort_reason_missing`** / 400 `invalid_params` / 404 / 409 `invalid_transition`（终态不可中止） |
| `GET /api/forward-paper/{paper_id}` | 读面：spec + 全部日循环行 + 当前态（含 `state_reason` 留痕） | 200 / 404 `paper_not_found` |

**停止条件评估（只消费 runner 上报值，本仓不重算策略指标）**：`max_drawdown` / `tracking_error` / `cost_drift` 比率类**超过**阈值即触发、`data_gap_days` 天数类**达到**阈值即触发；缺测的指标**如实不触发**并在判词点名；`manual`（人工停止，无阈值）与 `max_calendar_days`（由 runner 侧按 end_date 自然停）不由控制面评估。任一触发 ⇒ 当日行 `state=stopped` + `error_code=stop_condition` + `error_message` 点名 kind+threshold+实测值，paper `running→stopped`（**停止只触发一次**：stopped 后再 run-day ⇒ 409 `forward_paper_not_running`）。

**runner 端口的 wire（T8 落地侧）**：`HTTPRunner` 打 `POST {CORE_PAPER_URL}/api/paper/run-day`，body `{"spec": {…预注册 Spec 原文…}, "trading_day": "YYYY-MM-DD"}`，200 响应 = contracts RunRecord 字段 + `metrics` 对象（停止条件的唯一输入）。spec 原文由控制面下发（core 不持有 spec store）；runner 5xx/网络 ⇒ 503 `forward_paper_runner_unavailable`、4xx/解析失败 ⇒ 502 `forward_paper_runner_rejected`，均**不落行**。

**晋级接线（单向只读）**：promotion 通过 `ForwardPaperAdmission(definitionHash)` 查 FP——`→forward_paper`：存在定义相符且 state ∈ {registered, running} 的 spec ⇒ 放行；`→champion_candidate` / `→frozen_champion`：FP 最新态 ∈ {completed, stopped} ⇒ 满足。**FP 的任何状态迁移都不写 promotion 账本**（不自动晋级、不自动放量）。

**装配边界**：六条路由只在 FP store 装配时注册（`pgstore.Store.ForwardPaper()` 恒装配，两张表随启动迁移建）；runner 由 `CORE_PAPER_URL` 决定（未配 ⇒ Start/RunDay 503，读面照常可用）。strategy 定义读面（T2 留的 `DefinitionReader` 端口）由 `STRATEGY_SERVICE_URL` 接线（`internal/strategyclient` 打 T4 的 `GET /api/strategy-definitions/{strategy_id}?definition_hash=...`，200 且身份逐字相等才返回；否则 error ⇒ bundle 如实 unavailable，不降级 absent）；未配置 ⇒ bundle 如实 `definition_reader_unwired`。

**FP 与 Shadow 分开**：这组端点不读也不写影子车道；`baseline_ref` 只是坐标，不触发任何对照执行。

## 14. 双跑控制面（V3 M3a T2，2026-12-08）

> 形状归 **`tellurion-contracts/dualrun`（形状自 `v0.29.0`，当前 pin `v0.30.0`）**：预注册 spec / 日账行 / 差异结论 / 权威切换的 wire 形状与三个指纹（`ComputeSpecHash`·域标签 `tellurion.dualrun.spec/v1`、`DailyRecord.ComputeHash`·`tellurion.dualrun.daily/v1`、`ComputeSwitchHash`·`tellurion.dualrun.authority_switch/v1`）、容差形状与 `Validate` 全部调用契约实现，本仓只做控制面。全部路由 `service` 角色。设计见 `tellurion-docs:docs/design/v3-0-m3-implementation-design.md` §3 D-1 / §8.1 / §8.2。

| 方法 / 路径 | 用途 | 状态码 |
|---|---|---|
| `POST /api/dual-runs/specs` | 登记一份预注册 spec（body = contracts `Spec`；严格解码，`spec_hash` 必须与复算值一致；服务端**不**替调用方补 hash） | 201 新建 / 200 幂等（同 id 同指纹）/ 400 `invalid_params`（形状 / 缺 `authority_freeze_id` / 缺 `tolerance_ref` / 未知字段 / hash 不自洽）/ 409 `dual_run_spec_conflict` |
| `POST /api/dual-runs/{id}/start` | `registered → running`（body `{actor}`） | 200 `{dual_run_id, state:"running"}` / 400 `invalid_params` / 404 `dual_run_not_found` / 409 `invalid_transition` |
| `POST /api/dual-runs/{id}/days` | 落一行日账（body = contracts `DailyRecord`；路径 id 必须与报文 `dual_run_id` 一致；**同日幂等**） | 201 新行（附 `day_hash` / `conclusion`）/ 200 幂等读回既有行（`created:false`）/ 400 `invalid_params` / 404 `dual_run_not_found` / 409 `dual_run_not_running`、`day_outside_window` |
| `POST /api/dual-runs/{id}/complete` | `running → completed`（body `{actor}`；日账非空且最后一行到 `window_end`） | 200 `{dual_run_id, state:"completed"}` / 400 `invalid_params` / 404 / 409 `invalid_transition`、`day_ledger_incomplete` |
| `POST /api/dual-runs/{id}/abort` | 任意非终态 → `aborted`（body `{actor, reason}`；reason 必填） | 200 `{dual_run_id, state:"aborted"}` / 400 `invalid_params` / 404 / 409 `invalid_transition` |
| `GET /api/dual-runs/{id}` | 读面：spec + 当前态（含 `state_reason`）+ **权威链**日账 + 切换记录 | 200 / 404 `dual_run_not_found` |
| `GET /api/dual-runs/{id}/chains/{role}` | 按角色读一条链（`authority` / `candidate`）；**候选链每一行都带 `authority:"candidate"`** | 200 / 400 `invalid_params`（角色不在两值内）/ 404 `dual_run_not_found` |
| `POST /api/dual-runs/{id}/switches` | 提交一条权威切换记录（body = contracts `AuthoritySwitch`；路径 id 必须与报文一致） | 201 新建 / 200 幂等（同 `switch_id` 同指纹）/ 400 `invalid_params`、`agent_cannot_approve` / 404 / 409 `dual_run_not_completed`、`conclusion_not_admissible`、`authority_mismatch`、`switch_already_recorded`、`switch_conflict` |

**状态机（读面直接回答，不猜）**：`registered → running → completed`；候选链当日失败 ⇒ `stopped`（`state_reason` 前缀 `candidate_failed`，点名哪一天与原因），**旧链日账与读面一个字不动**；旧链当日不可用 ⇒ `aborted`（前缀 `authority_unavailable`）；人工中止 ⇒ `aborted`（前缀 `manual`，必须写 reason）。`stopped` 之后不再收日账（停止只发生一次），`completed` / `aborted` 是历史事实不可再迁移。

**读面隔离（设计 D-1 的硬判据）**：默认读面只有 `authority_chain`；候选链必须显式请求且逐行自带 `authority:"candidate"`——候选数据在形状上不存在「被当成权威读数」的路径。

**切换 ≠ 自动动作**：`SubmitSwitch` 只追加一条记录，**不改双跑状态、不写 promotion 账本、不触发任何下游**（「双跑完成事件直接写 switch」是禁止项）。准入五条：人类批准人（`agent:` 前缀拒，库侧另有 `approver NOT LIKE 'agent:%'` 兜底）、spec 存在且 `completed`、`from` = 当前权威 / `to` = 本轮候选 / `from_freeze_id` = 旧链冻结点、最后一日结论 ∈ {`consistent`, `inconsistent_attributed`}、该双跑尚未有裁决。`rollback_to` 必须等于 `from_freeze_id`（契约 + 库侧双保险）。

**边界**：不重算 core 指标、不建第二本账（`run_evidence(kind=dual_run_diff)` 的证据本体归 core T3 写，本仓只记日账）；不写 `risk.*`；M3b / M3c 的调度与触发不在本组端点里。

**装配边界**：八条路由只在双跑 store 装配时注册（`pgstore.Store.DualRun()` 恒装配，三张表随启动迁移建）；没有 runner 端口——两链的执行与逐日对比归 core T3。

## 15. 五维监控：实际 vs 预期（V3 M3b T10，2026-12-08）

> 形状归 **`tellurion-contracts/monitor`（`v0.30.0`）**：快照 `ActualVsExpected`、五维 / 三态词表与 `ParseActualVsExpected`（严格解码 + 两个派生指纹复算）全部调用契约实现；本仓**不重算指标**（快照由 core `POST /api/paper/actual-vs-expected` 计算，见 `tellurion:cmd/paperday/monitor.go`）。证据落在既有 `run.run_evidence`（`kind=actual_vs_expected`，主体 `subject_kind=definition` / `subject_id=definition_hash`），**不建第二张证据表、不存快照全量**。设计见 `tellurion-docs:docs/design/v3-0-m3-implementation-design.md` §4.2 / §4.4 / §9.2 T10。

| 方法 / 路径 | 用途 | 角色 | 状态码 |
|---|---|---|---|
| `POST /api/monitor/actual-vs-expected` | 立即触发一次快照并落一行证据（body `{spec, tolerance, period_start, period_end, report_ref?, report_hash?}`，全部严格解码） | trader / admin / service | 201 新建 / 200 幂等读回（`created:false`）/ 400 `invalid_params` / 502 `monitor_snapshot_mismatch`、`monitor_reporter_rejected` / 503 `monitor_reporter_unwired`、`monitor_reporter_unavailable`、`monitor_evidence_unwired` |
| `GET /api/monitor/actual-vs-expected?definition_hash=&period_start=&period_end=` | 只读回既有证据摘要 | viewer / trader / admin / service | 200 / 400 `invalid_params` / 404 `monitor_snapshot_not_found` / 500 `monitor_evidence_unreadable` / 503 `monitor_evidence_unwired` |

**请求（POST）**：`spec` = contracts `forwardpaper.Spec` 原文（`Validate` + 指纹自查）；`tolerance` = contracts `dualrun.Tolerance` **内联**（v1 控制面没有容差表存储，配置直接内联契约对象，含 `content_hash`）；`period_start` / `period_end` 是规范 `YYYY-MM-DD` 闭区间（不得反向）；`report_ref` / `report_hash` 可选且**同生共死**（analytics 报告坐标，本仓只透传，不校验报告内容）。

**响应（POST）**：
```json
{
  "created": true,
  "evidence_id": "…",
  "payload_hash": "…64 hex…",
  "snapshot": { "…contracts monitor.ActualVsExpected 全量…": "仅在本次真的算出新快照时出现" },
  "evidence": {
    "snapshot_id": "…32 hex…", "content_hash": "…64 hex…", "definition_hash": "…64 hex…",
    "period_start": "2026-12-01", "period_end": "2026-12-05",
    "coverage": "complete|incomplete|unavailable",
    "dimensions": [{"name": "exposure", "status": "present|absent|unavailable"}, "…共 5 条，按 name 升序…"],
    "reason": "coverage=unavailable 时必填（缺输入必须说明为什么）",
    "report_ref": "analytics://…", "report_hash": "…64 hex…"
  }
}
```

**幂等（写死，不靠 tick 频率）**：键 = `(definition_hash, period_start, period_end)`。重复 `Report` / 重复 tick / 重启 / 多副本 ⇒ 先查既有行，命中即返回既有证据（`created:false`、**不调 core、不写第二行**）；键里**没有时钟、没有随机数**。并发首写（两个请求同时都没看到行）是已知边界——治它要另立「证据唯一索引」，本单不建表。

**GET 响应**：`{evidence_id, created_at, payload_hash, evidence:{…同上摘要…}}`。没有行 ⇒ 404 `monitor_snapshot_not_found`（**不是**「没有差异」）。

**三态不折叠（硬判据）**：core 5xx / 传输错误 ⇒ 503 且**一行证据都不写**（读不到 ≠ 看过且没问题）；core 回 200 且 `coverage=unavailable` ⇒ **照实入账**（那是合法快照，`reason` 必填）。

**调度触发（不在 HTTP 面）**：`-monitor-schedule-file`（`MONITOR_SCHEDULE_FILE`）+ `-monitor-tick`（默认 1m）装配 `internal/monitor.Scheduler`，配置是 JSON 数组（`name` / `definition_hash` / `paper_id` / `spec` / `tolerance` / `window`（`daily` 或 `explicit` + `start`/`end`）/ `interval_seconds` / `enabled`）。默认关闭（不配文件即不启动）；配了文件但 `CORE_PAPER_URL` 空 ⇒ **拒绝启动**。

**边界**：不算指标、不判容差、不做归因、不调 analytics（报告坐标只透传）；不做任何状态迁移（不碰 `dual_run_specs.state`、不写 promotion、不写 `authority_switches`）；`revalidation_trigger` 属 M3c（§16，2026-12-08 已进词表）。

## 16. 八类再验证触发（V3 M3c T13，2026-12-08）

> 形状归 **`tellurion-contracts/lifecycle`（`v0.31.0`）**：`Trigger` / 八类 `TriggerKind` / 三态 `TriggerStatus` / `ComputeHash` / `Validate` / `ParseTrigger`（严格解码，**未知字段一律拒，含 `to`**）全部调用契约实现；本仓**不判判据、不自报观测值**——八类源由 core 只读端点 `POST /api/paper/revalidation-sources` 观测（`tellurion:pkg/revalidation` + `cmd/paperday`）。证据落在既有 `run.run_evidence`（`kind=revalidation_trigger`，主体 `subject_kind=definition` / `subject_id=definition_hash`），**不建第二张证据表**。设计见 `tellurion-docs:docs/design/v3-0-m3-implementation-design.md` §4.3 / §4.4 / §8.4 / §9.3 T13（D-5 / D-7）。

| 方法 / 路径 | 用途 | 角色 | 状态码 |
|---|---|---|---|
| `POST /api/revalidation/triggers` | 立即评估一次八类源，并把八条触发逐条入账 | service | 201 新建 / 200 全幂等读回（`created:false` ×8）/ 400 `invalid_params` / 502 `revalidation_source_mismatch`、`revalidation_source_rejected` / 503 `revalidation_source_unwired`、`revalidation_source_unavailable`、`revalidation_evidence_unwired` / 500 `revalidation_evidence_unreadable` |
| `GET /api/revalidation/triggers?definition_hash=<64hex>` | 按定义主体读回全部触发行（写入顺序升序） | viewer / trader / admin / service | 200（无行 = 空数组，**不是** 404）/ 400 `invalid_params` / 503 `revalidation_evidence_unwired` |

**请求（POST）**：`definition_hash` 64 位小写 hex；`observed_at` 可缺省（给了必须 UTC 秒级 `Z`，如 `2026-12-08T09:00:00Z`）；`baseline` 与 core wire 逐字段同名、**全部字段可缺省**（`dataset_snapshot_hash` / `label_version` / `execution_semantics_hash` / `cost_model_ref` / `engine_version` / `contracts_version` / `last_activity_at` / `dormant_after_days` ≥ 0；缺哪类即该类 `unavailable`，`dormant_after_days=0` 表示不判休眠）。请求体严格解码，未知字段 400。

**响应（POST）**：
```json
{
  "definition_hash": "…64 hex…",
  "observed_at": "2026-12-08T09:00:00Z",
  "triggers": [
    {
      "evidence_id": "…",
      "created": true,
      "trigger": {
        "trigger_id": "…32 hex…", "definition_hash": "…64 hex…",
        "kind": "snapshot_changed|label_changed|definition_changed|execution_semantics_changed|drift_detected|cost_capacity_invalid|dependency_upgraded|dormant_restart",
        "state": "fired|not_fired|unavailable",
        "source_ref": "scheme://…", "observed_at": "…", "reason": "state=unavailable 时非空",
        "trigger_hash": "…64 hex…"
      }
    }
  ]
}
```
`sources` 八条**顺序冻结**（上表顺序），`triggers` 与之一一对应；`created` 表示本次是否新落一行。

**GET 响应**：`{"definition_hash","triggers":[{"evidence_id","created_at","payload_hash","trigger":{…}}]}`（写入顺序升序；无行 = `triggers: []`，200）。

**幂等（写死）**：键 = `(definition_hash, kind, source_ref, observed_at)`。固定 `observed_at` 的同一输入命中读回 ⇒ **不调 core、`created:false`、不写第二行**；键里没有时钟、没有随机数。并发首写（两个请求同时都没看到行）是已知边界——治它要另立「证据唯一索引」，本单不建表。

**三态不折叠（硬判据）**：core 5xx / 传输错误 ⇒ 503 且**一行证据都不写**（读不到 ≠ 比过且相同）；core 回 `state=unavailable` ⇒ **照实入账**（state + 非空 `reason`），**不得**折成 `not_fired`。`unavailable` 行的 `source_ref` 在 wire 上是空串，而契约要求可寻址，故填**被查询源**坐标 `revalidation://core/paper-sources/<definition_hash>/<kind>`（不是观测值坐标，是「问了哪个源却读不到」的坐标）。

**只产事件、不改状态（硬判据）**：不写 `strategy.lifecycle_transitions`、不碰 `dual_run_specs.state` / promotion / `authority_switches`；载荷形状上没有 `to`（`ParseTrigger` 会拒）。退役 / 休眠 / 降权归 strategy（D-6）。

**装配（不在 HTTP 面）**：复用 `CORE_PAPER_URL`（与 FP / 监控同一个 core paper 服务，60s 超时）。未配置 ⇒ 服务照建、POST 运行期 503 `revalidation_source_unwired`、GET 可用。**没有后台调度**（本单只做显式触发）。

