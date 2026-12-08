---
status: active
last-verified: 2026-12-07
verified-by: 2026-12-07 `ORCH-V3-M0-EXIT4-LEGACY-UNFROZEN-MARK` 落账（旧读面 registration 标记：七处读面 + 保守 legacy + reason 词表）；同日 `ORCH-V3-M0-C3-REAL-REPLAY` 落账（真实 core WFA replay：OOS 证据生产端点 + 真栈 e2e 腿 + 四条破坏验证；M0 条目「剩余 ②」转已落，并登记成本口径缺口）；此前：2026-12-07 `ORCH-V3-M0-C1-OWNER-INTEGRATION` 落账（真实 owner 联调：cmd 装配补齐、登记对拍、replay 票池解析门 + `stock_pool` 注入；M0 条目「剩余 ①」转已落）；此前：2026-12-04 `ORCH-V2-P2D-SKILL-EXEC`（`I-V40.P3`）收口 ✅（技能宿主执行全套判据真跑：`internal/queue` / `internal/coreskill` / `internal/httpapi` 技能用例 + 7 条真库 PG 技能用例 + 全量 `go build ./... && go vet ./... && go test ./...` 全绿；两条破坏验证：禁用重试耗尽分支 ⇒ `attempts_exhausted` 子用例红、移除耗尽告警 ⇒ `alarm events = 0` 红，还原后复绿；原文 / 判据输出 / 收口记录移入 [`archive/tasks-archive-2026-12.md`](archive/tasks-archive-2026-12.md)）；此前：2026-12-01 `ORCH-V2-P1D-GRID-BUDGET`（`I-V24.P6`）收口 ✅（新增 `POST /api/runs/grid` + `plan.PlanGrid` 预算硬闸 + `queue.ReuseIndex` / `CacheCompleter` 结果复用；判据 `go test ./internal/plan -run TestPlateauBudget -v` 真跑；原文与施工记录移入 [`archive/tasks-archive-2026-12.md`](archive/tasks-archive-2026-12.md)）；此前：2026-11-30 `X-CI-RACE-STATICCHECK` 收口 ✅（CI `-race` 存量红：自 2026-11-13 `ORCH-CI-GATES` 起连续 9 次 push 红在同一处——`TestConcurrentClaimsNeverHandOutTheSameRowTwice` 的 `close(seen)` 与在飞 `seen <-` 并发；修同步逻辑 = `WaitGroup` 收齐发送方后再 close、并以 `close(start)` 闸门替掉 2ms sleep 错峰，断言未动；同批核对 `Staticcheck` 步这 9 次均 `skipped`，独立实跑 v0.8.2 为 0 finding ⇒ 未掩盖静态问题；证据见归档「2026-11-30 收口」节）；此前：2026-11-30 `ORCH-V2-P1C-CORRELATION-EVIDENCE` 收口 ✅ + 同日口径澄清补记（上游失败也留痕：新增第八张表 `run.evidence_attempts` + `GET /api/runs/{id}/evidence-attempts`，证据表只装上游原文；502 报文带 `attempt_id`，留痕写不进去 ⇒ 500 `evidence_attempt_not_stored`；理由见 ADR 0002 补记）；此前：2026-11-30 `ORCH-V2-P1C-CORRELATION-EVIDENCE` 收口 ✅（新增 `POST /api/runs/jobs/{id}/correlation-evidence` + `internal/correlation` 薄客户端；证据 `kind=correlation` 原样存请求参数与上游响应原字节；上游失败 / 4xx / 缺 `method_version` ⇒ 502 + 上游码、不写证据、不落默认通过；`pass` 仅作原始字段存，代码无采纳/淘汰分支；原文与施工记录已移入归档「2026-11-30 收口」节）；此前：2026-11-30 `ORCH-V2-P1A-REPLAY-JOB` 收口 ✅（新增重放任务类型 `POST /api/runs/replays` + 证据表 `run.run_evidence` + `GET /api/runs/{id}/evidence`；判据 = `run_spec_hash` + `dataset_snapshot_hash` + `seed`，`data_version` 只原样存；子 run `max_attempts=1` 不静默重试；原文与施工记录已移入归档「2026-11-30 收口」节）；此前：2026-11-30 ODR-075 落账并细化（C-2 已裁「入 hash」⇒ `ORCH-V2-P1A-REPLAY-JOB` ⬜；P1c 拆出 `ORCH-V2-P1C-CORRELATION-EVIDENCE` ⬜（只调用 analytics 端点并存证、不解释 `pass`）；影子 / 前瞻 paper 不立项——P2b 未触发）；此前：2026-11-13 `ORCH-CI-GATES` 收口 ✅——CI 起 `postgres:16` service + `pg_isready`、job 级注入 `ORCHESTRATION_TEST_DSN`（临时库 `tellurion_orchestration_test`，非部署库），库侧 **15 条**用例由 SKIP 转 PASS（带 DSN 168 PASS/0 SKIP，无 DSN 153 PASS/15 SKIP；单内「4 条」为旧口径，已按实测改正），迁移走 `internal/pgstore` 内嵌 DDL（CI 不另设迁移步）；覆盖率门 **51%** = 隔离 PG 实测 **56.4%** 取整 56 - 5，漏配 DSN 时实测 43.0% < 51 直接红，单文件最大影响 3.4 点（`internal/httpapi/workers_test.go` ⇒ 53.0%）故 5 点余量按防累计漂移定位；此前：2026-11-13 五角审查档 4 立单（只立单不施工）——新立 `ORCH-CI-GATES`；此前：2026-11-12 `X-DEP-BUMP-CONSUMERS` 回补 `govulncheck` 门（首轮 `d093481` 只升 pin 未加门，`4a7112c` 补 CI 步并真做降版破坏验证）；ORCH-RATELIMIT ✅（按调用方身份令牌桶 + 所有 429 带 Retry-After；鉴权先于限流、探针豁免；真做破坏验证后还原复绿；正文与施工记录已移入归档）；2026-11-11 全面审查 W7 台账立单（A5 授权）——新立 1 条六字段单（`ORCH-RATELIMIT`），证据坐标引 ODR-069（`tellurion-docs:docs/archive/odr/`）；本轮只立单不修复。此前 QT-44 ✅（2026-11-10：X0 生产者 `analysisartifact.identityBody` → `POST /api/runs/jobs/{id}/artifacts` 真 run 写入三 hash；R5 鉴权由 SVC-ORCH-G2 ④ 补齐；worker 生产装配以真引擎 + 真行情 batch/walkforward 跑通；本仓零 import core 实测零命中；⑤-2 计数分歧为已登记代裁，待主任追认）；SVC-ORCH-G3 ✅（2026-11-10 收口：真栈真引擎 + 真行情跑通 batch 2 子 run 与 walkforward 1 窗 2 段，父记录双 `completed`、子结果含真实 metrics/`portfolio_values`；同轮取证 ⑤-1/⑤-2；⑤-3 为已登记代裁，待主任追认）；SVC-ORCH-G3 ⑤-4 取证（2026-11-10：真 orchestration 进程 + 真 PG 的 batch 2 子 run 与 walkforward 3 窗 / 6 段同轮 PASS，`go test ./internal/orchestrationworker -count=1 -v` EXIT=0；破坏验证真做真还原；该腿 runner 为 echoRunner）；SVC-ORCH-G1 ✅（2026-11-09：`contracts v0.9.0` 远端可解析、claim/provenance/父作业请求改引 `contracts/run`、逐字节 golden 三条、core 客户端与 analytics 调用方同批收编、全量 R5 16 条路由 service 角色 + 路由普查守卫）；SVC-ORCH-G4 ✅；SVC-ORCH-G2 ✅
---

# TASKS — tellurion-orchestration 未完成项

> **归档说明（2026-11-11）**：本文件已瘦身为「只装未做的事」。2026-11-10 及以前已收口（✅）的任务原文、施工记录、验收输出与破坏验证，已逐字移入 [`docs/archive/tasks-archive-2026-11.md`](archive/tasks-archive-2026-11.md)；2026-12 收口的移入 [`docs/archive/tasks-archive-2026-12.md`](archive/tasks-archive-2026-12.md)。两份归档顶部都有「检索索引」表（ID / 标题 / 收口日期 / commit / 证据链接）。检索：`grep -n "<任务ID或commit>" docs/archive/tasks-archive-2026-*.md`。
>
> 状态：`⬜ 待做` / `🔶 进行中` / `⛔ 阻塞（有未解除前置）` / `⏸ 挂起（外部依赖或已裁决暂不实施；**不计入开放项**，重开须另立单并满足该条「重开条件」）` / `✅ 完成（附日期，随即移入归档）`

## 一、未做 / 挂起 / 外部依赖

#### `ORCH-V27-WFA-SPLIT-SINGLE-SOURCE` ⏸ 挂起（设计项，2026-12-01 立单）

> **来源**：2026-12-01 异步 walk-forward 端到端真跑（父作业 `a634a204…`）发现 orchestration 与 core 各有一份切窗实现，`purge_days>0` 时折边界必然分叉（orchestration 把隔离带全压在测试段前、core 从训练段尾部切 purge），父作业只能 500 `window_lock_mismatch`。已按裁决「以 core 语义为准」对齐 orchestration，并在两仓各加同一份 `testdata/window_parity.json` 对拍基准（`TestWindowParityWithCore` / `TestWindowParityWithOrchestration`）。
>
> **为什么仍是设计项**：对拍基准是静态向量，「两份副本必须同批改」靠纪律而不是机制；两边一起改口径时不会自动红。算法是否该只有一份（编排改为调用 core 的算法面端点，或在 contracts 层收敛为共享实现）牵涉 wire 形状、端点鉴权与版本 pin，需单独裁决，不与验证/修复混做。
>
> **重开条件**：v2 设计对「切窗算法归属」给出明确裁决（单一实现放哪一侧、编排是否新增出网依赖、是否进 contracts）后另立实施单；在此之前两仓的基准副本必须同批修改，改一侧不改另一侧视为回归。

#### 2026-12-01 v2 实现设计任务单（`V-24` / `V-25` / `V-40`）

> 来源：`tellurion-docs:docs/design/v2-0-implementation-design.md` §V-24 `I-V24.P6`、§V-25 `I-V25.P4`、§V-40 `I-V40.P3`（落点在 orch 的三条）。
>
> - `ORCH-V2-P1D-GRID-BUDGET`（`I-V24.P6`）✅ 2026-12-01：原文、施工记录、判据输出与破坏验证在 [`archive/tasks-archive-2026-12.md`](archive/tasks-archive-2026-12.md)。
> - `ORCH-V2-P2B-SHADOW-JOB`（`I-V25.P4`）✅ 2026-12-01：同上（显式提交才生成影子任务；**不做**自动影子，开关仍关）。
> - `ORCH-V2-P2D-SKILL-EXEC`（`I-V40.P3`）✅ 2026-12-04：技能车道全套判据真跑全绿、破坏验证真做真还原；原文 / 施工记录 / 判据输出与收口记录在 [`archive/tasks-archive-2026-12.md`](archive/tasks-archive-2026-12.md)。

#### 自 `ORCH-V2-P2D-SKILL-EXEC` 拆出的后续另立单（2026-12-04 收口）

> 技能宿主执行（`I-V40.P3`）已 ✅ 2026-12-04：技能车道全套判据真跑全绿、破坏验证真做真还原；收口记录与判据输出在 [`archive/tasks-archive-2026-12.md`](archive/tasks-archive-2026-12.md)，设计取向与代价见 [`adr/0005`](adr/0005-skill-host-execution.md) 与 [`adr/0006`](adr/0006-skill-schedule-triggers.md)。下面三条**不在本单**，要做须另立单并先写判据。

- **事件触发技能（门禁 / 外部事件）挂起**：v2 设计没有定义事件源、事件身份与去重窗口，本仓不发明。重开条件：`tellurion-docs` 给出三件东西（投递语义、事件去重键、门禁结论→技能的映射）后再立单；在此之前只有调度触发与显式提交。
- 参数包执行宿主 `I-V43.P2`（等本单收口后另立单）。
- **core 同步腿的幂等落库**（`run.idempotency_keys` 唯一键）：本仓已按 core 的幂等入口发键，但同步腿的幂等表仍是 core 进程内存，core 重启后紧接着的那次重试仍可能建出第二个 run——**归属 core**（触发条件见 core `docs/SPEC.md`「幂等入口」），本仓不代做；重开条件 = core 落库且本仓 pin 的版本包含它。

**明确不做**：本仓不建 `SkillSpec` 的镜像类型、不 mock agent / core、不在本仓补锁定参数默认值。

#### 2026-12-08 V3.0 M3 编排三单（已授权施工）

> 来源：`tellurion-docs:docs/design/v3-0-m3-implementation-design.md` §4 / §7 / §8 / §9（T2 / T10 / T13 编排腿）；用户 2026-12-08 授权 M3（D-1 控制面归本仓、D-7 不扩 bundle v1）。三单可分别收口，但段门按 M3a → M3b → M3c 顺序。

##### `ORCH-V3-M3A-DUAL-RUN-CONTROL` ｜ 双跑控制面与权威切换记录 [P0] ✅

- **① 目标**：新增双跑控制面（spec / 日账 / 权威切换记录）与读面，候选链输出与权威链读面隔离；切换只写记录，不自动执行（设计 §4.1、§7、§8.1–8.2）。
- **已落（2026-12-08，单提交）**：
  - 契约 pin `tellurion-contracts` → **`v0.29.0`**（`dualrun` 形状 T1 冻结版；无 `replace` / 无 `go.work`）。
  - DDL（`internal/queue/ddl.go`）：`run.dual_run_specs`（PK `dual_run_id` + `spec_json` + `spec_hash` UNIQUE + 物化五态 `state` / `state_reason`，**spec 字段只追加**）、`run.dual_run_days`（PK `(dual_run_id, trading_day)` = 同日幂等键；两链分列）+ 索引、`run.authority_switches`（append-only；库侧三条 CHECK：`from <> to` / `rollback_to = from_freeze_id` / `approver NOT LIKE 'agent:%'`）+ 两条索引。`run_evidence` 词表**只加** `dual_run_diff`（`actual_vs_expected` / `revalidation_trigger` 留给 M3b / M3c，见 ③ 的口径收窄）；`ddl_test.go` 白名单断言同批加宽。
  - 新包 `internal/dualrun`（service + `Store` 接口 + 内存实现 + 11 个具名错误）；`internal/pgstore/dualrun.go`（`DualRun`）与 `internal/httpapi/dualrun.go`（八条路由，全部 `service` 角色，已进 `policy.go` 与 `g2_test.go` 的路由普查）；`cmd/orchestrationservice` 恒装配（`store.DualRun()`）。
  - 状态机：`registered → running → completed`；候选链当日 `failed` ⇒ `stopped(candidate_failed: day=… reason=…)`，**旧链日账与读面不改不删**；旧链当日非 ok ⇒ `aborted(authority_unavailable: …)`；人工 ⇒ `aborted(manual: …)`，reason 必填。`stopped` 后不再收日账。
  - 读面隔离：`GET /api/dual-runs/{id}` 只含 `authority_chain`；`GET /api/dual-runs/{id}/chains/candidate` 逐行 `authority:"candidate"`。
  - 切换准入（`SubmitSwitch`，写完之后**什么都不触发**）：人类批准人（`agent:` 拒）、spec `completed`、`from` = 当前权威 / `to` = 本轮候选 / `from_freeze_id` = 旧链冻结点、最后一日结论 ∈ {`consistent`, `inconsistent_attributed`}、该双跑尚无裁决。
  - 用例：`internal/dualrun/service_test.go`（注册校验 / 同日幂等 / 候选失败隔离 / 读面隔离 / `TestDualRunCompletionDoesNotSwitch` / `TestAuthoritySwitchRequiresHumanApproval` / `TestCandidateFailureDoesNotAffectAuthority` / 越窗与窗口未走完 / abort 守卫 / spec 冲突）、`internal/httpapi/dualrun_test.go`（4 条 wire 面）、`internal/pgstore/dualrun_test.go`（真库：往返 / 幂等 / CAS / 库侧约束 / 迁移幂等）。
  - 破坏验证 3 条（独立 worktree）：候选混入权威读面 → 隔离用例红；双跑完成自动写 switch → `TestDualRunCompletionDoesNotSwitch` 红；去掉 `ON CONFLICT`/幂等读回 → 幂等用例红；三条均还原后复绿。
- **⚠️ 已知边界（如实登记）**：`complete` 目前只判「日账非空 + 最后一行 = `window_end` + 无越窗行」，**不判窗口内逐日缺口**——缺口检测依赖交易日历（owner = data 仓 `GET /api/v1/trading/calendar`），本单未接；重开条件 = 双跑 worker（core T3）落地时接日历，一并补「窗口内每个交易日都有行」的判据。
- **口径收窄（相对 ③ 原文）**：本单只加 `dual_run_diff` 一个 kind；`actual_vs_expected` / `revalidation_trigger` 属 M3b / M3c 的写入面，提前进词表会让存量库在重放时把中间态当成最终形态（见 `ddl.go` 注释）。
- **② 上下文**：M2 已有 `internal/forwardpaper`（`run.forward_paper_specs` / `forward_paper_runs`）与 `run.run_evidence`（`internal/queue/ddl.go:190`，kind 白名单在 `:264` 起）；DDL 唯一入口 `internal/queue/ddl.go`；候选链执行归 core（`cmd/paperday`）。
- **③ 要求**：① 追加幂等 DDL：`run.dual_run_specs`（`dual_run_id` 主键，`spec_json + spec_hash`）、`run.dual_run_days`（`(dual_run_id, trading_day)` 主键，append-only，重复触发幂等返回既有行）、`run.authority_switches`（append-only）；② `run_evidence` kind 白名单加 `dual_run_diff` / `actual_vs_expected` / `revalidation_trigger`（同批改 `internal/queue/ddl_test.go`）；③ 路由与服务：注册 / 启动 / 日账上报 / 读面 / switch 提交；`switch` 需人类批准、校验 `dual_run_id` 已完成且结论为 `consistent` 或 `inconsistent_attributed`、`rollback_to == from_freeze_id`；④ 候选链失败只标 `stopped(candidate_failed)`，旧链读面不受影响；⑤ 默认读面只读权威链，候选输出必须标 `authority=candidate`。
- **④ 约束与非目标**：不重算 core 指标；不建第二本账（日账只追加）；双跑完成事件**不得**写 switch（D-2）；不自动改策略状态；不写 `risk.*`。
- **⑤ 验收**：`go build ./...` / `go vet ./...` / `gofmt -l .` 空 / `go test ./... -count=1 -p 1` 全绿；真库腿 `TEST_DATABASE_DSN=…tellurion_orch_m3_test` 实跑迁移幂等与三类行；`TestDualRunCompletionDoesNotSwitch`、`TestAuthoritySwitchRequiresHumanApproval`、`TestCandidateFailureDoesNotAffectAuthority`。破坏验证 3 条（候选混入权威读面 / 双跑完成自动切换 / 同日写两行），独立 worktree 真做。
- **⑥ 边界**：控制面与读面在本仓；执行与对比归 core；报告归 analytics；契约形状 pin 待 `CT-V3-M3-DUALRUN-SHAPES` 发 tag 后升级。

##### `ORCH-V3-M3B-MONITOR-SCHEDULE` ｜ 五维监控调度接线 [P1] ✅ 2026-12-08（`a1ff08f`）

- **① 目标**：按日 / 按窗口触发五维实际 vs 预期快照，证据写既有 `run.run_evidence`，读不到输入落 `unavailable`（设计 §4.2、§9.2 T10）。
- **已落（2026-12-08，实现 `a1ff08f` + 收口本笔）**：
  - 契约 pin `tellurion-contracts` → **`v0.30.0`**（`monitor` 形状 + `ParseActualVsExpected`；无 `replace` / 无 `go.work`）。
  - DDL（`internal/queue/ddl.go`，**只改幂等约束替换块**，不动历史 `CREATE TABLE` 文本）：`run_evidence` kind 词表加 `actual_vs_expected`；**主体词表加 `definition`**（`subject_id=definition_hash`、`run_id` 为空）——与 kind 同一条存量库盲区，替换块先 `pg_get_constraintdef` 读定义、缺 `'definition'` 才 `DROP CONSTRAINT IF EXISTS`，再由守卫 `ADD` 成三值版。`internal/queue/ddl_test.go` 与 `internal/pgstore/dualrun_test.go` 的「尚未入词表」断言**反转为「已在词表」**，并保留 `revalidation_trigger` **不得**提前进词表的反证腿。`revalidation_trigger` 仍留 M3c。
  - 证据 kind：`EvidenceKindActualVsExpected` + `SubjectKindDefinition`（`internal/queue/evidence.go`）；载荷形状与校验在 `internal/queue/evidence_monitor.go`（`snapshot_id` 32 hex / `content_hash`·`definition_hash` 64 hex / 周期规范且不反向 / `coverage` 三值 / `dimensions` **恰好 5 条按 name 升序** / `coverage=unavailable` 必带 `reason` / `report_ref`+`report_hash` 同生共死且 ref 可寻址）。**不新增证据表**。
  - 新包 `internal/monitor`（分层照 `internal/dualrun`）：
    - `service.go`：`Report(ctx, Target)` —— 校验 target（`forwardpaper.Spec.Validate` → `dualrun.Tolerance.Validate` → 周期 → 报告坐标）→ **先查幂等键** → 调 core → `monitor.ParseActualVsExpected` 复核 + 定义/周期一致性 → 折摘要落账；`Lookup` 按 `(definition_hash, period_start, period_end)` 回读。
    - 幂等键 = `(definition_hash, period_start, period_end)`，**不含时钟 / 随机数**；命中即返回既有证据（`created:false`）、**不调 core、不写第二行**。
    - `scheduler.go`：`MonitorSchedule`（`name` / `definition_hash` / `paper_id` / `spec` / **内联** `tolerance` / `window`（`daily` 或 `explicit`+`start`/`end`）/ `interval_seconds` / `enabled`）+ `Tick` / `Run`；注入时钟；逐条失败 `OnError` + 日志 + `Tick` 返回值（不吞）。
    - `reporter_http.go`：`HTTPReporter` 打 `POST {CORE_PAPER_URL}/api/paper/actual-vs-expected`（60s 超时；5xx/传输 ⇒ `ErrReporterUnavailable`，4xx ⇒ `ErrReporterRejected`，错误体截一行）。
    - `memory.go`：`MemoryEvidence`（走 `queue.PrepareEvidence` 同口径校验）。
  - HTTP（`internal/httpapi/monitor.go`）：`POST /api/monitor/actual-vs-expected`（201 新建 / 200 幂等读回）与 `GET /api/monitor/actual-vs-expected?definition_hash=&period_start=&period_end=`（200 / 404 `monitor_snapshot_not_found`）；`policy.go` 角色白名单（POST `trader`/`admin`/`service`，GET 再加 `viewer`），`AuthStatus` 由 `all-endpoints-service` 改名 **`all-endpoints-authenticated`**（仍然全量要凭证），路由普查 `g2_test.go` 同步（52 → 54 条）。
  - 装配（`cmd/orchestrationservice`）：`-monitor-schedule-file`（`MONITOR_SCHEDULE_FILE`）+ `-monitor-tick`（默认 1m），复用 `CORE_PAPER_URL`；**默认关闭**（不配文件不启动，既有行为不变）；配了文件但无 `CORE_PAPER_URL` ⇒ **拒绝启动**；`Reporter` 缺省时 POST 503 `monitor_reporter_unwired`、GET 照常。
  - 文档同批：`docs/db-schema.md`（kind / 主体词表）、`docs/dataflow.md` §14（调度 → core → 证据摘要 + 三态表）、`docs/api-schema.md` §15（两条端点 / 请求响应 / 错误码）+ §2 七个新码 + §6 鉴权现状、`docs/ARCHITECTURE.md` §10.5、`AGENTS.md` pin 账。
- **⚠️ 已知边界（如实登记）**：
  1. **并发首写**：两个 Report 同时都没看到既有行时理论上可各写一行（幂等键只在应用层查重）。治它要另立「证据唯一索引」（改表约束，本单非目标）。
  2. **`window=daily` 用 UTC 日期**：不接交易日历（owner = data 仓），非交易日 tick 仍会触发一次，由 core 如实回 `unavailable` / `absent`（**不**在本仓猜「今天不该跑」）。
  3. **幂等读回不带快照全量**：`created=false` 时 `snapshot` 为 null、只回摘要（本仓不存快照副本，D-7）。
- **② 上下文**：core 提供成对计算与只读端点（`CORE-V3-M3B-ACTUAL-EXPECTED`）；调度复用既有调度，不新增出网 / 超时语义；analytics 出内容寻址报告（`ANA-V3-M3B-FIVE-DIM-REPORT`）。
- **③ 要求**：① 复用既有调度按日 / 窗口触发；② 同 `(definition_hash, period_start, period_end)` 幂等；③ 证据写 `run.run_evidence(kind=actual_vs_expected)`，不建第二张证据表；④ 读不到或 core 5xx ⇒ 该维 `unavailable` 并带 reason，不得当 `absent` 或 0。
- **④ 约束与非目标**：不算指标、不做归因（归 analytics）；不新增第二本账；不改 core 计算。
- **⑤ 验收**：`go build ./...` / `go vet ./...` / `gofmt -l .` 空 / `go test ./... -count=1 -p 1` 全绿（本机带 `ORCHESTRATION_TEST_DSN` 实跑亦全绿）；真库腿 `internal/pgstore/monitor_test.go`（词表含 `actual_vs_expected` / 主体含 `definition`、重复 `Report` 只一行、`ListEvidenceBySubject` 与 `Lookup` 可读回）。破坏验证 2 条（独立 worktree）：M1 调度失败吞掉 ⇒ `TestSchedulerSurfacesPerScheduleFailures` 红；M2 去掉幂等读回 ⇒ `TestReportRecordsEvidenceOncePerPeriod` + `TestSchedulerRepeatedTickIsIdempotent` 红；两条均还原后复绿。
- **⑥ 边界**：调度与入账在本仓；计算归 core；报告归 analytics。**不做任何状态迁移**（不碰 `dual_run_specs.state`、不写 promotion / `authority_switches`）。

##### `ORCH-V3-M3C-REVALIDATION` ｜ 再验证触发评估器（八类）[P1] ✅ 2026-12-08

- **① 目标**：实现八类再验证触发评估，只产 `revalidation_trigger` 事件与证据坐标，不自动改状态（设计 §4.3、§8.4；D-5）。
- **已落（2026-12-08，实现 `4e97148` + 收口本笔）**：
  - 契约 pin `tellurion-contracts` → **`v0.31.0`**（`lifecycle` 形状 + `Trigger` / `ParseTrigger`；无 `replace` / 无 `go.work`）。
  - 证据词表同批加宽（D-7）：`internal/queue/ddl.go` 的 `run_evidence_kind_vocab` 追加 `revalidation_trigger`（十五值 = 最终形态），沿用两步守卫（读定义 → 缺值才 `DROP` → 守卫 `ADD`）；不动历史 `CREATE TABLE` 文本。`internal/queue/ddl_test.go` 冻结词表断言与 `internal/pgstore/dualrun_test.go` 的「M3c 不得提前进词表」反证腿同批反转。**不新增第二张证据表**。
  - 证据 kind：`EvidenceKindRevalidationTrigger`（`internal/queue/evidence.go`）——主体必须 `subject_kind=definition` + `subject_id=definition_hash`、**不得带 `run_id`**，`SubjectKindRun` 分支显式拒该 kind。载荷校验 `internal/queue/evidence_revalidation.go`：走 `lifecycle.ParseTrigger`（严格解码 / 拒绝未知字段含 `to` / 复算指纹）+ `definition_hash == subject_id`。
  - 新包 `internal/revalidation`（分层照 `internal/monitor`）：
    - `service.go`：`Evaluate(ctx, Target)` —— 校验 target（`definition_hash` 64 小写 hex / `observed_at` UTC 秒 Z / `dormant_after_days ≥ 0`）→ 按主体读既有行 → 固定 `observed_at` 八类齐 ⇒ 幂等读回 → 调 core → **fail-closed 复核**（身份 / 时刻 / 恰好 8 条 / 冻结顺序 / 三态与坐标自洽）→ 逐条映射 `lifecycle.Trigger` 按 `(definition_hash, kind, source_ref, observed_at)` 查重后入账；`List(ctx, definition_hash)` 按写入顺序回读。
    - `source_http.go`：`HTTPSourceReader` 打 `POST {CORE_PAPER_URL}/api/paper/revalidation-sources`（60s 超时；5xx / 传输 ⇒ `ErrSourceUnavailable`、4xx ⇒ `ErrSourceRejected`、严格解码失败 ⇒ `ErrSourceMismatch`）。
    - `memory.go`：`MemoryEvidence`（走 `queue.PrepareEvidence` 同口径校验）。
  - HTTP（`internal/httpapi/revalidation.go`）：`POST /api/revalidation/triggers`（201 新建 / 200 全幂等读回）与 `GET /api/revalidation/triggers?definition_hash=`（200；无行 = 空数组，**不是** 404）；`policy.go` 角色（POST 仅 `service`；GET `viewer`/`trader`/`admin`/`service`），路由普查 `g2_test.go` 同步（54 → 56 条）。
  - 装配（`cmd/orchestrationservice`）：复用 `CORE_PAPER_URL`（与 FP / 监控同一个 core paper 服务）；未配置 ⇒ `SourceReader` 为 nil、POST 503 `revalidation_source_unwired`、GET 照常。**不加后台调度**。
  - 用例：`internal/revalidation/revalidation_test.go`（八类冻结顺序 / `unavailable` 保留 reason / fired·not_fired 透传 / 幂等不调 core / 不迁移状态 / 坏响应零写入 / 坏 target / 未装配 / 读面）、`internal/revalidation/source_http_test.go`（状态码分类 + 严格解码）、`internal/queue/evidence_revalidation_test.go`（主体规则 + 带 `to` 拒）、`internal/httpapi/revalidation_test.go`（401 / 403 / 400 / 503 / 201→200 / GET 空数组）、`internal/pgstore/revalidation_test.go`（真库：存量库词表升级 / 八行入账 / 重复只读回 / 按主体可读）。
  - 破坏验证 3 条（独立 worktree `.wt-m3c`，改坏 → 红 → 逐字节还原 + SHA256 一致 → 复绿）：M1 `not_fired` 当 `fired` ⇒ `TestRevalidationFiredAndNotFiredPassthrough` 红；M2 三值外 state（`suspended`）被洗成 `not_fired` ⇒ `TestRevalidationRejectsMalformedSources/lifecycle_state_as_trigger_state` 红；M3 `unavailable` 折 `not_fired` ⇒ `TestRevalidationUnavailableKeepsReason` 红。
- **⚠️ 已知边界（如实登记）**：
  1. **无后台调度**：本单只做显式 `POST`；按日 / 按窗口的自动再验证评估未接（重开条件 = 与监控调度同一套 `Scheduler` 模式落地）。
  2. **并发首写**：两个 `Evaluate` 同时都没看到既有行时理论上可各写一行（幂等键只在应用层查重）。治它要另立「证据唯一索引」（本单不改表、不加约束）。
  3. **4 类结构性 unavailable 透传**：`snapshot_changed` / `label_changed` / `definition_changed` / `execution_semantics_changed` 等依赖上游 owner 的源，本仓读不到就有读不到的原因，一律照实入账为 `unavailable` + reason，**不**在本仓补观测值。
- **② 上下文**：可观测源由 core 提供（`CORE-V3-M3C-REVALIDATION-SOURCES`）；触发形状来自 `CT-V3-M3-LIFECYCLE-SHAPES`；退役迁移归 strategy（D-6），本仓不写 `strategy.lifecycle_transitions`。
- **③ 要求**：① 八类闭集（snapshot_changed / label_changed / definition_changed / execution_semantics_changed / drift_detected / cost_capacity_invalid / dependency_upgraded / dormant_restart），每类绑定可观测源与判据（源与判据归 core）；② 同 `(definition_hash, kind, source_ref, observed_at)` 幂等；③ 读不到源 ⇒ `state=unavailable` + reason，不得当 `not_fired`；④ 触发永不携带 `to`、永不调用迁移写入面。
- **④ 约束与非目标**：不自动休眠 / 降权 / 退役；不定义判据阈值之外的业务策略；不建第二本账。
- **⑤ 验收**：`go build ./...` / `go vet ./...` / `gofmt -l .` 空 / `go test ./... -count=1 -p 1` 全绿（带 `ORCHESTRATION_TEST_DSN=…tellurion_orch_m3c_test` 实跑亦全绿，迁移连跑两遍幂等）；八类各有正例 + 反例；`TestRevalidationTriggerDoesNotChangeState`；破坏验证 3 条（未触发当触发 / 触发直接 suspended / 读不到当未触发），独立 worktree 真做。
- **⑥ 边界**：评估器在本仓；源归 core；状态迁移归 strategy；报告归 analytics（T14 只读 `run.run_evidence(kind=revalidation_trigger)`）。

#### 2026-12-08 V3.0 M4 编排一单（已授权施工）

> 来源：`tellurion-docs:docs/design/v3-0-m4-implementation-design.md` §2.1 / §5.4 / §7 / §8.2 / §10 的 T3 行、D-3、D-7、§4.0 第 3 条（kind 名 `model_evaluation`）；用户 2026-12-08 授权 M4。

##### `ORCH-V3-M4-MODEL-EVAL` ｜ 预注册对照 + 评估调度 + 证据 kind `model_evaluation` [P1] ✅ 2026-12-08

- **① 目标**：模型评估的预注册闸、试验计数与结论证据全部落在**既有**主账上（`run.research_protocols` / `run.research_trials` / `run.run_evidence`），不新建第二本账、不重算任何指标。
- **已落（2026-12-08，单提交）**：
  - 契约 pin `tellurion-contracts` → **`v0.32.0`**（`model` 包 `ModelEvaluation` + `Validate` / `ComputeContentHash` / `ParseModelEvaluation`；无 `replace` / 无 `go.work`）。
  - 证据 kind 同批加宽（D-7）：`EvidenceKindModelEvaluation = "model_evaluation"`（`internal/queue/evidence.go`）+ `run_evidence_kind_vocab` 十六值（`internal/queue/ddl.go`，共用两步守卫：`pg_get_constraintdef` 读定义 → 缺值才 `DROP CONSTRAINT IF EXISTS` → 守卫 `ADD`），历史 `CREATE TABLE` 文本一字未动；`internal/queue/ddl_test.go` 冻结词表断言与「缺值即红」反证腿同批加宽。**不建第二张证据表**、**不扩** `contracts/evidence/bundle.go` 的 7 类。
  - 主体口径：`kind=model_evaluation` 必须 `subject_kind=definition` + `subject_id=definition_hash`（64 位小写 hex）、**`run_id` 为空**；`SubjectKindRun` 分支与 `run_id` 旧写法显式拒该 kind。
  - 载荷校验 `internal/queue/evidence_model_evaluation.go`：走 `model.ParseModelEvaluation`（严格解码 / 未知字段拒 / 复算指纹）+ 主体形状判据。`passed` 缺扣费后增量、`unavailable` 带数值、未知裁决值在**契约门**被拒，本仓不复刻阈值。
  - 新包 `internal/modeleval`：`Service.Evaluate(ctx, Request)` = 协议坐标 → 冻结协议读回（`ErrProtocolNotPreregistered`）→ 基线坐标（`ErrBaselineRefRequired`）→ 定义身份（复用 `research.ValidateDefinitionHash`）→ 组装 + 契约 `Validate`（`ErrInvalidEvaluation`）→ 预算（`CountAttempts+1 > max_trials` ⇒ `ErrTrialBudgetExhausted`）→ 落证据（`evidence_id = eval_id`，主体 definition）→ 追加 trial 行（`attempt = 既有 + 1`；`passed/failed/inconclusive/unavailable` → `passed/failed/inconclusive/environment_failed`）。**证据先写、计数随后**：证据失败不占预算，计数失败不补写第二条 attempt。
  - 不重算指标（ADR-048）：OOS 指标与扣费后增量是**调用方注入**的 core / analytics 产物；协议里的 `baseline_ref`（版本化口径引用）与评估载荷里的 `baseline_ref`（可寻址坐标）是两件事，不互相顶替。
  - 用例：`internal/queue/evidence_model_evaluation_test.go`（合法入账 / 无协议或无基线载荷 / 未知裁决 / `passed` 缺增量 / `unavailable` 带数值 / 未知字段 / 主体规则（run 主体与 `run_id` 写法）/ 未知 kind 仍拒 / 旧 kind 行为不变）、`internal/modeleval/service_test.go`（无协议零写入 / 无基线 / 计数 1→2 且预算耗尽即拒 / 证据 kind + 主体 + 载荷严格回读 / 裁决耦合拒 / 定义身份拒）、`internal/pgstore/modeleval_test.go`（真库：词表含 `model_evaluation` / 两行证据 / trial 计数 2 / 预算耗尽后计数与证据均不增）。
  - 破坏验证 3 条（独立 worktree，改坏 → 红 → 逐字节还原 + SHA256 一致 → 复绿）：① 无协议放行 ⇒ `TestEvaluationRequiresPreregisteredProtocol` 红；② 试验计数归零（`CountAttempts` 恒 0 / attempt 恒 1）⇒ `TestTrialCountingOnlyIncreases` 红；③ 建第二张证据表（新增 `run.model_evaluations` DDL）⇒ `TestMigrationsCoverAllRunTables` 红。
- **⚠️ 已知边界（如实登记）**：
  1. **无后台调度**：本单只有显式入口 `Evaluate`（设计 T3 的「评估调度」= 这条编排入口）。按协议批量自动评估要等 analytics 的扣费后增量报告端点（T5）与 core 基线/实际指标读面（T4）发布后另立单；在此之前编一个取不到数的客户端只会造出无法验证的路径。
  2. **并发首写**：两次 `Evaluate` 同时读到同一 `attempts` 会各写一条 attempt 相同的 trial 行（PK 含 `trial_id`，不冲突）⇒ 预算可被并发挤过一格。治它要另立「协议级计数唯一索引」单（本单不改表）。
  3. **无幂等键**：证据是审计流水，重复提交同一条结论会各写一行（换 `eval_id`）；重放同一 `eval_id` 被证据主键拒，错误可见、不静默。
- **② 上下文**：协议 / 计数 / 证据三处既有落点见 `internal/research/store.go` 与 `internal/queue/ddl.go` 的 `run.run_evidence`；`model` 形状来自 `CT-V3-M4-MODEL-SHAPES`（contracts `v0.32.0`）；制品与校准归 strategy（T2）、确定性基线归 core（T4）、扣费后增量报告归 analytics（T5）。
- **③ 要求**：① 预注册复用 `run.research_protocols`（不新建第二本账）；② 计数复用 `run.research_trials` 且只增不减；③ 结论落既有 `run.run_evidence` 新 kind `model_evaluation`，同批扩库侧词表；④ 无协议 / 无基线 ⇒ 拒。
- **④ 约束与非目标**：不重算指标；不建第二本证据账 / 计数账；不改 `contracts/evidence/bundle.go` 的 7 类；不写 `lifecycle` 状态、不碰 promotion / FP / 双跑账本；不接 core / analytics 出网。
- **⑤ 验收**：`go build ./...` / `go vet ./...` / `gofmt -l .` 空 / 受影响包 `go test ./internal/queue ./internal/modeleval ./internal/pgstore -count=1`（带 `ORCHESTRATION_TEST_DSN` 时真库腿实跑）；破坏验证 3 条独立 worktree 真做真还原。
- **⑥ 边界**：预注册 / 计数 / 证据在本仓；制品与校准归 strategy；基线与实际指标归 core；扣费后增量报告归 analytics。


#### 2026-12-06 V3.0 M0 研究协议主账（`ORCH-V3-M0-RESEARCH-LEDGER`）🔶

> 来源：`tellurion-docs:docs/design/v3-0-m0-implementation-design.md`（`f435309`，orchestration 行）。契约形状 `tellurion-contracts/research v0.25.1`。

- **已落（2026-12-06，单提交）**：`run.research_specs` / `research_protocols` / `research_trials`（十二张表，只插不改）+ `internal/research`（形状别名到契约、canonical/hash 调契约、预算按 attempt、三态映射 environ 优先）+ `pgstore.Research` + 七条 `/api/research/*`（登记 / 读回 / replay / trials / trial 结论）+ `internal/researche2e` 骨架。判据：`go test ./internal/research`、`go test ./internal/httpapi -run TestResearch`、`ORCHESTRATION_TEST_DSN=… go test ./internal/pgstore -run TestPGResearch`、`go test ./internal/researche2e`；破坏验证四条（hash 校验、预算闸、legacy 晋级、账本故障映射）各自红后还原。
- **已落（2026-12-07，`ORCH-V3-M0-C1-OWNER-INTEGRATION`，单提交）**：上条「剩余 ①」的真实 owner 联调——
  - `cmd/orchestrationservice` 装配 `researchStore` / owner resolver / 日历 / 票池解析门（`DATA_URL` / `DATA_SERVICE_TOKEN` / `ANALYTICS_URL` / `ANALYTICS_SERVICE_TOKEN`），此前生产二进制 `/api/research/*` 全 404 的装配缺口已补；
  - 协议登记对拍真实 owner 读回端点（data `universe_id` / analytics `label_id` wire，hash 不符 `409 ref_hash_mismatch`，身份漂移 / 读不到 `404 ref_not_found`）；
  - replay 前按冻结 `base_run_spec.start_date` 调 data 的研究解析端点取票池：研究旗标闸（`pit_eligible=false` ∧ `not_asserted` ∧ `retrospective_replay` ∧ `research_only`）与完整性闸（`status=ok` ∧ `unavailable_count=0` ∧ 成员非空），成员注入下发 base 的 `stock_pool`；**不走** `ResolveUniverse` 显式符号路径；
  - 判据：`go test ./internal/research`、`go test ./internal/httpapi -run TestResearch`、`go test ./internal/researche2e -run TestC1`、`go test ./cmd/orchestrationservice -run 'TestAPIOptions_Research|TestResearchAssemblyGates'`；验收腿 `TestC1UniverseMembershipMatchesFixture`（协议登记 → 引用解析 → 成员列表与 data 夹具 `universe_50.json` 一致，三个 `as_of` 窗口），失败腿 `TestC1UniverseFailurePaths`（ref 缺失 / hash 漂移 / 缺上市数据 / `as_of` 越界）。
- **已落（2026-12-07，`ORCH-V3-M0-C3-REAL-REPLAY`，单提交）**：上条「剩余 ②」的真实 core WFA 端到端 replay——
  - OOS 证据**生产端点** `POST /api/research/trials/{trial_id}/oos-evidence`（**无入参**，调用方传字段即 400）：折边界取父记录上 core 签发的窗锁、逐窗四指标取 core 报告、`overall_pass` 取 core metrics 响应、`candidate_version_hash` 取 `run.run_artifacts.version_hash`；写既有 `run.run_evidence(kind=oos)`，**不建第二证据账**；
  - `internal/researche2e` 增真栈腿 `TestRealReplayAgainstStack`（env-gated，缺 `C3_REAL_ORCHESTRATION_URL` 即 skip；坐标缺失 `t.Fatalf`）：登记 → replay → 父作业收敛 → OOS 证据 → 三态结论 → 重试计数，全程打真 orchestration / core / PG；原骨架（httptest + 桩）保留；
  - 真栈实跑证据（隔离栈 `tellurion-c3`，183xx 段）：trial `1549b9b5cb4027e24ed612371d43d745`、parent `6333e5fba38c2bbb04e75cf58918b140`（3 折 / purge 2 + embargo 2，窗锁 `oos_status=locked` `oos_valid=true`，digest `49c7eaf1…`）、耗时 5m51s、OOS 行 `evidence_id=d233a5a1…`（`payload_hash=63180ac1…`）、core 指标 `avg_test_sharpe=-1.7000084786585117` `pass_rate=0` `overall_pass=false` ⇒ 结论 `failed / overall_pass_false`（**合法 failed，平台侧通过，ADR-052**；未改参数、未放宽判据、未换窗口）；
  - 四条破坏验证（独立 worktree，改坏 → 红 → 逐字节还原 + SHA256 一致 → 复绿）：hash 校验短路（M1）、预算按 trial_id 去重（M2）、`legacy/unfrozen` 放行（M3）、成交数读不到仍判 passed（M4）。
  - **三态真实触发取证（真栈故障注入，不是代码分支）**：`failed` = 本次真跑（C3 attempt 1 + 3 条 a-priori 探针全部 `overall_pass=false`）；`inconclusive` = 探针取证前读结论 ⇒ `inconclusive / oos_evidence_absent`；`environment_failed` = 两条真实故障——停 core ⇒ `walkforward_result_unreachable`、把 `run.run_evidence` 改名（账本读不到、trial 行仍读得到）⇒ `evidence_ledger_unreachable`，两者都 HTTP 200 且**优先于**已成立的 `failed`，故障解除后结论回到 `failed / overall_pass_false`。**`passed` 未取得真实触发**：C3 + 3 条探针共 4 次真跑全 `overall_pass=false`，**不再继续搜策略**（继续搜等于把「通过」变成 p-hacking 的产物）；`passed` 分支由 core `overall_pass` 数据驱动、与 `failed` 同一条代码路径，另有 `TestConclusionMapping` 覆盖。
  - **重试取证**：换幂等键 + 同 `trial_id` ⇒ `attempt=2`、`created:false`、**同一** `parent_job_id`（父作业身份 = `plan_hash` 内容寻址 ⇒ 不重新执行）；读面 `attempts=2` 且 attempt 1 的 `parent_job_id` / `status` / `created_at` 逐字未改；`GET /api/research/protocols/{id}/{ver}/trials` 的 `trial_count=1` / `attempt_rows=2`；`docker restart` 编排进程后 attempts 与时间戳逐字节不变（**跨重启不归零**）。
  - **如实边界（读面）**：整库不可达（停 PG）时 `GET /api/research/trials/{id}` 先崩在 trial 行读取 ⇒ HTTP 500 `internal` + `/readyz` 503，**不是** `environment_failed`——「账本故障优先」只在 trial 行读得到、账本读不到时成立（流向见 `dataflow.md` §9.1）。
- **已落（2026-12-07，`ORCH-V3-M0-EXIT4-LEGACY-UNFROZEN-MARK`，单提交）**：M0 出口 #4 的**补实现**（主任裁决：补实现，不改验收口径）——旧读面新增 `registration` 标记（additive，旧字段与状态码一个不动）：
  - 判据只有一条：研究账本 `run.research_trials` 里有没有命中该坐标（`run_id` 或 `parent_job_id`）的 trial 行；命中 ⇒ research 对象（`registration_mode` / `evidence_eligibility` 取**冻结协议原值**、`legacy=false`），未命中 ⇒ `registration_mode=legacy_unfrozen` + `legacy`/`unfrozen` 为真（`evidence_eligibility` 省略，不发明契约词表外的值）；
  - 覆盖七处读面：`GET /api/runs/jobs`、`GET /api/runs/jobs/{id}`、`/{id}/provenance`（契约 `ProvenanceView` 原样内嵌 + 新键）、`/{id}/evidence`、`/{id}/evidence-attempts`、`/{id}/evidence-pack`（200 与 503 都带）、`GET /api/runs/parents/{id}`；列表读面逐行带（一次批量查账本）；
  - `promotion_eligible` 由 `research.CheckPromotionEligibility` **现算** —— 这条判据此前只有单测、没有生产调用方，读面接上后与 409 `legacy_unfrozen` 同源；
  - 判定**不返回 error**：store 未实现坐标查询 / research service 未装配 / 账本读失败 / 协议读不回，一律保守落 `legacy` + 可区分的 `reason`（`research_ledger_unconfigured` / `research_ledger_unreachable` / `research_protocol_unreachable`），**旧读面仍 200**；如实边界：账本不可达期间 research 对象会被误标成 legacy（保守方向，不反向洗白）；
  - 判据：`go test ./internal/research -run TestRegistration`、`go test ./internal/httpapi -run TestRegistration`、`ORCHESTRATION_TEST_DSN=… go test ./internal/pgstore -run TestPGResearchTrialsByCoordinates`（真库腿）；字段 / reason 词表 / 三条硬纪律见 `api-schema.md` §10，流向与失败表见 `dataflow.md` §10。
- **剩余（另立单 / 联调）**：③ agent 侧 `ResearchContext` 消费（他仓）。
- **已知缺口（2026-12-07 实测，归属 core / C4）**：协议冻结的 `commission_rate` / `slippage_rate` / `seed` 在下发时被 core worker 的 `specEnvelope`（`tellurion:internal/orchestrationworker/spec.go`）**静默丢弃**——该信封没有这三个字段，`json.Unmarshal` 忽略未知键。引擎实际成本来自部署配置（`config/analysis-service.yaml` 的 `backtest.commission_rate=0.0003` + contracts `fees.DefaultSlippageRate=0.001`）。C3 本次真跑数值恰好等于冻结值，但**靠部署配置巧合，协议并未强制**。重开条件：core 侧接住这三个字段（或编排下发 `kind=shadow_spec` 证据复核实际生效值）。本仓**不代做**、不 mock。 — **2026-12-09 已补齐（core `I-V40.P3` 执行期核对）**：core worker 的 `specEnvelope` 现解析 `commission_rate/slippage_rate/seed`（`CaliberFromSpec`），执行前用引擎实际读口 `EffectiveCostCaliber/EffectiveSeed` 比对——成本声明了且不等 ⇒ **拒跑**（`locked_params_drift`，写 failed 行、不落正常产物）；成本相等 ⇒ 结果面写 `locked_params_verification=verified`；`seed` 声明但引擎不同（引擎无随机路径，seed 只进 provenance/hash）⇒ 如实 `unverifiable`（不冒充 verified）。协议成本不再靠部署配置巧合。判据：`go test ./internal/orchestrationworker -run TestExecute_ -v`（3 条本缺口用例，含独立 worktree 破坏验证：关掉核对则 drift 用例红）。
- **明确不做**：M1 `StrategyDefinition` / `PortfolioPolicy`、M2 双重复核 / 自动晋级、组件化事件触发。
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

**挂起 / 外部依赖只剩一条**（core 同步腿的幂等落库，见上节「自 `ORCH-V2-P2D-SKILL-EXEC` 拆出的后续另立单」；`I-V40.P3` 已于 2026-12-04 收口）；**其余未做项只有 `ORCH-V2-V43-P5-REPORT-EVIDENCE` 的 B3**（B1 入账与 B2 证据包三态读面均已落，2026-12-01）；此前无未做项（截至 2026-12-04：`ORCH-V2-P2D-SKILL-EXEC` 全套判据收口并移入 2026-12 归档；2026-12-01：`ORCH-V2-P1D-GRID-BUDGET`、`ORCH-V2-P2B-SHADOW-JOB` 与 `ORCH-V2-P2D-SKILL-EXEC` 第一切片同日收口并移入 2026-12 归档；此前 ORCH-V2 的 P1A / P1C、`X-CI-RACE-STATICCHECK`、ORCH-RATELIMIT、`ORCH-CI-GATES` 均已收口归档）。已收口单的正文与施工记录全部在归档文件里；新增工作一律另立单。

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
