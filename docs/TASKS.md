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
> - `ORCH-V2-P2D-SKILL-EXEC`（`I-V40.P3`）⏸ 挂起 2026-12-01：前置全在别仓，见下节「挂起」。

#### `ORCH-V2-P2D-SKILL-EXEC` ⏸ 挂起（`I-V40.P3`，2026-12-01 立单）

> **设计原文**（`tellurion-docs:docs/design/v2-0-implementation-design.md` §V-40 表第 3 行）：落点 `orch:internal/queue/worker.go` + core API 执行；失败/降级「宿主失败重试并告警」；证据行 `E-V40-3`（判据「宿主执行带方法版本、失败重试并告警」，现状记为**门禁未建**，建成前不得声称通过）；判据命令 `go test ./internal/queue -run TestSkillExecution -v`。波次 W5，且 `I-V40.P3 → I-V43.P2`（参数包执行宿主）在等它。

**为什么挂起**：本单要排的对象是「技能宿主执行」，它的输入是 `SkillSpec`/`SkillRun`（agent 契约）与 `locked_params`（core 锁定参数），执行对端是 core 的执行 API。**这三样实测都不存在**：

1. `tellurion-agent` 无 `pkg/ai/skill`——`SkillSpec` / `SkillRun` 全仓零命中（`I-V40.P1` 未做）；
2. `tellurion`（core）全仓 0 处 `locked_params` / `LockedParams`，`cmd/analysis` 的回测入口未强制锁定参数（`I-V40.P2` 未做）；
3. `tellurion-contracts` 0 处 `SkillSpec` / `SkillRun`，技能执行的 wire 不存在——`tellurion-agent:pkg/ai/mcp/server.go` 的注释也自述在等 P1/P2 落地。

在 orch 侧自造这三个契约、再用 mock 上游跑绿灯，就是**造假实现**：判据变绿只证明 mock 的行为，不证明链路上任何真实能力，且会把 `E-V40-3` 从「门禁未建」伪装成「已建成」。故本单不硬做。

**三条前置（缺一不可，全部在别仓，本仓不代做）**：

| # | 前置 | 归属仓 | 判据（在各自仓真跑为绿） |
|---|---|---|---|
| 1 | `SkillSpec` / `SkillRun` 契约落 `pkg/ai/skill/spec.go`（`I-V40.P1`） | `tellurion-agent` | `go test ./pkg/ai/skill -run TestSkillSpec -v` |
| 2 | 回测入口强制 `locked_params` + agent 侧校验（`I-V40.P2`） | `tellurion`（core，`cmd/analysis`）+ `tellurion-agent` | `go test ./cmd/analysis -run TestLockedParams -v` |
| 3 | 技能执行的 wire（请求/响应 + **方法版本**字段）pin 进 `go.mod` | `tellurion-contracts` → 本仓 | contracts 升版并合入本仓 `go.mod`；`go build ./...` 通过 |

**重开条件**：上表 1、2 的判据命令在各自仓真跑为绿，且 3 的 contracts 版本已 pin 进本仓 `go.mod`（走既有 contracts 升版流程）。三者齐备后本单的第一个切片 = 在 `internal/queue/worker.go` 的「领取 → 执行 → 写回」回路上加技能宿主执行分支（携带方法版本、失败按 `max_attempts` 重试、重试耗尽告警），判据 `go test ./internal/queue -run TestSkillExecution -v`。

**明确不做**：本仓不建 `SkillSpec` 的镜像类型、不 mock agent / core、不以「占位实现 + TODO」充数。

#### 2026-11-30 v2.0 门禁任务单（已收口）

> 来源：`tellurion-docs:docs/design/v2-0-target-architecture.md` §4/§6。本仓目标增量 = 按门禁调度重放、样本外、影子与前瞻 paper 对照，保留任务与证据坐标。
>
> `ORCH-V2-P1A-REPLAY-JOB` 与 `ORCH-V2-P1C-CORRELATION-EVIDENCE` 均 ✅（2026-11-30）：原文与施工记录在归档「2026-11-30 收口」节，索引见归档顶部检索表。
>
> **自动影子 / 前瞻 paper 对照仍不立项**：属 P2b，未触发（需 P2a 通过 + 动态选包 ADR Accepted）。2026-12-01 起**机制**（显式提交的影子任务）另立 `ORCH-V2-P2B-SHADOW-JOB`，**开关仍关**——不因机制存在就自动产生影子任务。

#### 2026-11-13 五角审查 · 档 4（已收口）

> `ORCH-CI-GATES` 已 ✅（2026-11-13），原文与施工记录在归档「2026-11-13 收口」节，索引见归档顶部检索表。

**挂起 / 外部依赖只剩一条**（`ORCH-V2-P2D-SKILL-EXEC`，`I-V40.P3`，前置在 agent / core / contracts 三仓，见上节）；**其余无未做项**（截至 2026-12-01：`ORCH-V2-P1D-GRID-BUDGET` 与 `ORCH-V2-P2B-SHADOW-JOB` 同日收口并移入 2026-12 归档；此前 ORCH-V2 的 P1A / P1C、`X-CI-RACE-STATICCHECK`、ORCH-RATELIMIT、`ORCH-CI-GATES` 均已收口归档）。已收口单的正文与施工记录全部在归档文件里；新增工作一律另立单。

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
