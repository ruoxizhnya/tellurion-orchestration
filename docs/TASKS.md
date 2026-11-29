---
status: active
last-verified: 2026-11-30
verified-by: 2026-11-30 ODR-075 落账（C-2 已裁「入 hash」⇒ `ORCH-V2-P1A-REPLAY-JOB` ⛔→⬜，重放判据定为同 dataset hash + 同 run_spec hash + 同 seed；P1c 相关性只调用 analytics 端点并存证、不解释 `pass`；影子 / 前瞻 paper 不立项——P2b 未触发）；此前：2026-11-13 `ORCH-CI-GATES` 收口 ✅——CI 起 `postgres:16` service + `pg_isready`、job 级注入 `ORCHESTRATION_TEST_DSN`（临时库 `tellurion_orchestration_test`，非部署库），库侧 **15 条**用例由 SKIP 转 PASS（带 DSN 168 PASS/0 SKIP，无 DSN 153 PASS/15 SKIP；单内「4 条」为旧口径，已按实测改正），迁移走 `internal/pgstore` 内嵌 DDL（CI 不另设迁移步）；覆盖率门 **51%** = 隔离 PG 实测 **56.4%** 取整 56 - 5，漏配 DSN 时实测 43.0% < 51 直接红，单文件最大影响 3.4 点（`internal/httpapi/workers_test.go` ⇒ 53.0%）故 5 点余量按防累计漂移定位；此前：2026-11-13 五角审查档 4 立单（只立单不施工）——新立 `ORCH-CI-GATES`；此前：2026-11-12 `X-DEP-BUMP-CONSUMERS` 回补 `govulncheck` 门（首轮 `d093481` 只升 pin 未加门，`4a7112c` 补 CI 步并真做降版破坏验证）；ORCH-RATELIMIT ✅（按调用方身份令牌桶 + 所有 429 带 Retry-After；鉴权先于限流、探针豁免；真做破坏验证后还原复绿；正文与施工记录已移入归档）；2026-11-11 全面审查 W7 台账立单（A5 授权）——新立 1 条六字段单（`ORCH-RATELIMIT`），证据坐标引 ODR-069（`tellurion-docs:docs/archive/odr/`）；本轮只立单不修复。此前 QT-44 ✅（2026-11-10：X0 生产者 `analysisartifact.identityBody` → `POST /api/runs/jobs/{id}/artifacts` 真 run 写入三 hash；R5 鉴权由 SVC-ORCH-G2 ④ 补齐；worker 生产装配以真引擎 + 真行情 batch/walkforward 跑通；本仓零 import core 实测零命中；⑤-2 计数分歧为已登记代裁，待主任追认）；SVC-ORCH-G3 ✅（2026-11-10 收口：真栈真引擎 + 真行情跑通 batch 2 子 run 与 walkforward 1 窗 2 段，父记录双 `completed`、子结果含真实 metrics/`portfolio_values`；同轮取证 ⑤-1/⑤-2；⑤-3 为已登记代裁，待主任追认）；SVC-ORCH-G3 ⑤-4 取证（2026-11-10：真 orchestration 进程 + 真 PG 的 batch 2 子 run 与 walkforward 3 窗 / 6 段同轮 PASS，`go test ./internal/orchestrationworker -count=1 -v` EXIT=0；破坏验证真做真还原；该腿 runner 为 echoRunner）；SVC-ORCH-G1 ✅（2026-11-09：`contracts v0.9.0` 远端可解析、claim/provenance/父作业请求改引 `contracts/run`、逐字节 golden 三条、core 客户端与 analytics 调用方同批收编、全量 R5 16 条路由 service 角色 + 路由普查守卫）；SVC-ORCH-G4 ✅；SVC-ORCH-G2 ✅
---

# TASKS — tellurion-orchestration 未完成项

> **归档说明（2026-11-11）**：本文件已瘦身为「只装未做的事」。2026-11-10 及以前已收口（✅）的任务原文、施工记录、验收输出与破坏验证，已逐字移入 [`docs/archive/tasks-archive-2026-11.md`](archive/tasks-archive-2026-11.md)；该文件顶部有「检索索引」表（ID / 标题 / 收口日期 / commit / 证据链接）。检索：`grep -n "<任务ID或commit>" docs/archive/tasks-archive-2026-11.md`。
>
> 状态：`⬜ 待做` / `🔶 进行中` / `⛔ 阻塞（有未解除前置）` / `⏸ 挂起（外部依赖或已裁决暂不实施；**不计入开放项**，重开须另立单并满足该条「重开条件」）` / `✅ 完成（附日期，随即移入归档）`

## 一、未做 / 挂起 / 外部依赖

#### 2026-11-30 v2.0 门禁任务单（只立单不施工）

> 来源：`tellurion-docs:docs/design/v2-0-target-architecture.md` §4/§6。本仓目标增量 = 按门禁调度重放、样本外、影子与前瞻 paper 对照，保留任务与证据坐标。

### ORCH-V2-P1A-REPLAY-JOB · 门禁驱动的「重放 / 样本外」任务与证据坐标 [P1] ⬜ 可开工（C-2 已裁：入 hash）

> 档 5（v2 门禁）· 来源：v2 目标 §6 P1a②/P1c · 裁决：ODR-075 D2 / D3 · 依赖：`tellurion:CORE-V2-P1A-REPLAY-BITWISE` 与 `tellurion-data:DATA-V2-DATA-VERSION-SEMANTICS` 的落地（判据口径已定，施工可并行）

- **① 目标**：让「重放」成为可调度的任务类型，并把三 hash 证据坐标落库，使 P1a② 的重放一致性有可执行载体；同时承担 P1c 相关性证据的**调度与留痕**。
- **② 上下文（实测）**：现有调度只有 walkforward 窗口展开（`internal/plan/walkforward.go:62,110`），`shadow|paper|out_of_sample` 在 Go 代码**零业务命中**；证据坐标已能落（`internal/httpapi/artifacts.go:3-27`、`run.run_artifacts`）。
- **③ 裁决结论（2026-11-30，ODR-075 D2/D3）**：
  - **重放判据（C-2 已裁）**：同一 `dataset_snapshot_hash` + 同一 `run_spec_hash` + 同一 seed ⇒ 结果逐位一致；`dataset_snapshot_hash` 相同即代表数据版本相同。**任务只按此口径登记父子关系，不自行解释一致性结论**。
  - **P1c 分工（D3 已裁）**：本仓**只调用** `tellurion-analytics` 的 `POST /api/analysis/correlation`（滚动窗口 + `pass`），把请求与响应写进证据坐标；**不解释 `pass` 的业务含义**、不重算相关性、不做选包决定（`internal/plan/plan.go:3-12`）。
  - **要求**：① 新增「重放」任务类型（同 `run_spec` + 同数据集身份，登记父子关系）；② 证据坐标带三 hash、数据集身份与调用参数；③ 失败与超时按现有状态机分类，不静默重试。
  - **明确不做**：影子 / 前瞻 paper（P2b 未触发）；统计口径与阈值（归 analytics）；hash 语义（归 core）。
- **④ 约束与非目标**：不解释结果、不重算权威指标（`internal/plan/plan.go:3-12`）；不做风控裁决；不引入新消息队列。
- **⑤ 验收**：同一 `run_spec` 重放任务可提交并产出可比证据对；破坏验证 = 改一个输入字段 ⇒ 证据坐标变化、不再判定为「同一冻结输入」；P1c 腿的证据坐标含 analytics 的 `method_version`。
- **⑥ 边界**：任务与状态机在本仓；hash 语义归 `tellurion`；相关性口径与 `pass` 归 `tellurion-analytics`；采用/拒绝归门禁记录。

> **不立项**：影子 / 前瞻 paper 对照 —— 属 P2b，未触发（需 P2a 通过 + 动态选包 ADR Accepted）；今天立单只能造空壳调度。

#### 2026-11-13 五角审查 · 档 4（已收口）

> `ORCH-CI-GATES` 已 ✅（2026-11-13），原文与施工记录在归档「2026-11-13 收口」节，索引见归档顶部检索表。

**其余无未做 / 挂起 / 外部依赖项**（截至 2026-11-13：ORCH-RATELIMIT 已收口并移入归档；`ORCH-CI-GATES` 同日收口并移入归档）。已收口单的正文与施工记录全部在归档文件里；新增工作一律另立单。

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
