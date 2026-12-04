# 0005 · 技能宿主执行：独立车道、只经 core API、锁定参数原字节下发

- **状态**：已裁决（来源：`tellurion-docs:docs/design/v2-0-implementation-design.md` §V-40 `I-V40.P3`；工单 `ORCH-V2-P2D-SKILL-EXEC`，第一切片 2026-12-01；第二切片「证据表合并」2026-12-01 已销重开条件；2026-12-04 全套判据真跑收口 ✅）
- **场景**：技能（`tellurion-agent:pkg/ai/skill` 的 `SkillSpec` / `SkillRun`）需要一个**宿主**把它排出来、执行掉、留下可复核的痕迹。本仓是任务域，候选宿主位置就是这里；但本仓没有引擎，执行只能落到 core 的 `POST /api/backtest`。
- **决策**：
  1. **独立车道**：技能任务写 `run.skill_jobs`，不写 `run.backtest_jobs`。理由：后者的 `request_json` 必须是 `contracts.BacktestRequest`（worker 按它执行），技能请求是「技能身份 + 锁定参数 + 回测请求体」三件东西；塞进去只能伪造一个 run 并绕过冻结的 `JobQueue.Enqueue` 校验。独立表 ⇒ 外部 `Claim` 永远看不见技能行（外部 worker 不会拿到它不认识的请求体）。
  2. **执行只经 core 的既有 API**：`POST {CORE_BACKTEST_URL}/api/backtest`，请求体 = `contracts.BacktestRequest`（冻结）+ API 层 `market` + `locked_params`。**不在 contracts 里新增技能 wire**：`tellurion-contracts` 至今无该形状，本仓自造一份再自己消费，判据只能证明 mock 的行为（这是本单曾挂起的原因）。
  3. **锁定参数原字节下发**：`run.skill_jobs.locked_params_raw` 是 TEXT（不是 JSONB），执行端把这段字节**拼**进请求体，不重新编码。JSONB 会规范化数字文本（`0.00030` → `0.0003`），重新编码会让「原样下发」变成空话。本仓**不补默认值、不改值**：三键的语义与校验归 core（`cmd/analysis/backtest_locked_params.go` 的三种 400 code）。
  4. **行的形状即证据**：`skill_name` / `skill_version`（执行了什么）、`locked_params_raw` + `locked_params_hash`（什么口径，原字节可追）、`submitted_by`（谁提交的）、`attempts` + `max_attempts`（几次尝试）、`status` / `result_status` / `failure_kind` / `error_code` / `error_message`（终态与错误码）、`core_run_id`（对端落在哪个 run）。七项里少一项都不算证据。
  5. **技能证据与 run 证据落同一张表（2026-12-01 合并）**：`run.run_evidence` 增加主体两维 `subject_kind` / `subject_id`（`run` / `skill_job`），`run_id` 改为可空（只在主体是 run 时填外键）。技能行收尾时写一条 `kind=skill`、主体 `skill_job:<job_id>` 的证据，坐标即第 4 条的七项（`locked_params_raw` 以**字符串**承载原字节，`locked_params_hash` 必须等于它的 canonical sha256）。合并前曾按「`run_id` 是 `REFERENCES backtest_jobs` 的单一外键、写技能证据只能伪造主体」而不写证据行；重开条件（证据表支持主体类型）由本次表结构变更触发并销账。**两份账不分家**：`run.skill_jobs` 仍保留七项（读一行就够），`run_evidence` 那一行与回测证据同字段语义（`GET /api/runs/skills/{id}/evidence` 一次查全，不要求调用方拼表）。
  6. **入口是本仓任务面、鉴权与既有 runs 端点同级**：`POST /api/runs/skills` / `GET /api/runs/skills/{id}`，service 角色 + 限流（与 `POST /api/runs/shadow` 同一先例）。提交人取自鉴权闸放行时的身份，落到 `submitted_by`（开放装配归一成 `open-access`，不留空串）。
  7. **未配置执行端就不装任务面**：`CORE_BACKTEST_URL` 为空 ⇒ 两条路由都不注册、宿主不启动、回收跳过。注册一个没人执行的任务面，会把「未接通」伪装成「已排上」。
  8. **失败两分类**：可重试（传输层 / 408 / 429 / 5xx）→ attempts+1，未超预算回 pending，超预算 `failed` + `attempts_exhausted` + 告警；不可重试（其余 4xx，典型是 `params_unlocked` / `locked_params_invalid` / `locked_params_drift`）→ 立即 `failed` + `non_retryable` + 告警，对端 code 原样保留、不消耗预算。
  9. **每次调用都带幂等键**：`Idempotency-Key: skill-job:<job_id>`（core `c05784a` 起的入口）。键由 job id 派生而不是调用方声明值：重试之间键恒定，而调用方的 `idempotency_key` 只是提交面去重。重放由 core 的 `Idempotent-Replay: true` 头识别，宿主记一行日志（排障时能对上「attempts>0 却只有一个 core run」）。
- **理由**：把「技能」当成一条**任务车道**而不是一种「新 run」，能同时满足三件事：不碰冻结的 10 方法队列、证据不伪造主体、执行不复制引擎。锁定参数走字节拼接是唯一能让「原样下发」可断言的实现方式（`internal/coreskill` 的用例逐字节钉住）。
- **代价 / 后果**：
  - **重试不会重复建 run（2026-12-01 更新，core `c05784a`）**：core 的 `POST /api/backtest` 已认 `Idempotency-Key`（同键 + 同口径 ⇒ 同一个 run；同键 + 不同口径 ⇒ 409 `idempotency_conflict` 逐项点名；重放在响应头 `Idempotent-Replay: true`）。本仓的键是 **job id 的派生** `skill-job:<job_id>`：同一个 job 的每一次重试都是同一件事（行不换、锁定参数不换），故重试撞上的是**重放**而不是新建。
    - 判据：`go test ./internal/coreskill -run "TestExecuteSendsIdempotencyKeyDerivedFromJobID|TestHostRetryCreatesSingleCoreRun"`——用一个有状态的假 core 跑「第一次建出 run 后掐断连接、第二次同键」：断言服务端只建了 1 个 run、两次请求的键相同、任务落 `completed` 且 `core_run_id` 是那唯一的 run。
    - 前缀 `skill-job:` 与 core 异步腿的 `core-backtest:<key>` 同一风格：core 同一实例还接别的提交方，裸键会互撞（撞键 = 两次无关执行被判成重放）。
  - **残余（内存边界，不是本仓能补的）**：core 同步腿的幂等表只在进程内存（24h TTL），core 重启或多副本时同键会再跑一次。本仓的行为边界：重试窗口由 `max_attempts` + 宿主租约界定（默认 3 次 / 2 分钟租约），所以在 core 同步腿重启之后紧接着到来的那一次重试，仍可能建出第二个 run；行上的 `attempts`、告警以及两次 `core_run_id` 的差异能把这种情况认出来，但本仓无法自动去重。要消掉它，依赖 core 把同步腿的幂等落成库表（`run.idempotency_keys` 唯一键，core SPEC 已列触发条件）。
  - 异步腿的判重落在编排库表的 `idempotency_key` 唯一索引上（core 把键命名空间化为 `core-backtest:<key>` 透传），跨重启成立；那一条与本仓的技能车道是两条不同的键空间，不会互相顶掉。
  - **没有技能注册表**：本仓不校验 `skill_name` / `skill_version` 是否存在（agent 的 `SkillSpec` 不在本仓的数据面里）。版本由提交方声明；校验它等于「自造一份技能目录」。
  - **已合并（2026-12-01）**：技能证据与 run 证据在 `run.run_evidence` 同一张表、同一套字段语义（`subject_kind` / `subject_id` 区分主体）。存量行回填成 `subject_kind='run'`，旧读面 `ListEvidence(run_id)` 语义不变；技能证据按主体查（`ListEvidenceBySubject('skill_job', job_id)` / `GET /api/runs/skills/{id}/evidence`）。判据：`go test ./internal/queue ./internal/pgstore -run "EvidenceSubject|PGEvidence_Subject"`——同一查询分别取回一条技能证据与一条回测证据且字段不串；真库上直接插一条 subject 两列为 NULL 的存量行后重放迁移，回填成功且仍可查。
  - **无自动调度**：技能要显式提交（与影子任务同一条纪律）；按门禁自动触发属后续切片。
  - **告警只有进程日志**：`queue.SkillAlarm` 的默认实现写日志，本仓没有告警通道（与主队列 `attempts_exhausted` 的处置一致：可查即告警面）。
- **重开条件（已销，2026-12-01）**：原文是「当 `run.run_evidence` 支持主体类型时把技能证据合并回一张表」。该条件已由「证据表合并」工单满足：`subject_kind` / `subject_id` 落地、`kind=skill` 入词表、存量行回填、读写两面同表。`run.skill_jobs` 只保留队列字段（七项证据不再另立第二套字段语义）。
- **替代关系**：曾考虑「技能行写进 `run.backtest_jobs`」——需要伪造 `BacktestRequest` 或给冻结面加 kind 列（MAJOR），否决；「在 contracts 里新造技能执行 wire」——判据只能证明 mock，且与「不自造契约再自己消费」冲突，否决；「orch 直接调 agent 的 `Host.Invoke`」——`Host` 在 agent 进程内，跨进程只能靠 wire，而 wire 不存在，否决。
