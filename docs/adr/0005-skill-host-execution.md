# 0005 · 技能宿主执行：独立车道、只经 core API、锁定参数原字节下发

- **状态**：已裁决（来源：`tellurion-docs:docs/design/v2-0-implementation-design.md` §V-40 `I-V40.P3`；工单 `ORCH-V2-P2D-SKILL-EXEC`，第一切片 2026-12-01）
- **场景**：技能（`tellurion-agent:pkg/ai/skill` 的 `SkillSpec` / `SkillRun`）需要一个**宿主**把它排出来、执行掉、留下可复核的痕迹。本仓是任务域，候选宿主位置就是这里；但本仓没有引擎，执行只能落到 core 的 `POST /api/backtest`。
- **决策**：
  1. **独立车道**：技能任务写 `run.skill_jobs`，不写 `run.backtest_jobs`。理由：后者的 `request_json` 必须是 `contracts.BacktestRequest`（worker 按它执行），技能请求是「技能身份 + 锁定参数 + 回测请求体」三件东西；塞进去只能伪造一个 run 并绕过冻结的 `JobQueue.Enqueue` 校验。独立表 ⇒ 外部 `Claim` 永远看不见技能行（外部 worker 不会拿到它不认识的请求体）。
  2. **执行只经 core 的既有 API**：`POST {CORE_BACKTEST_URL}/api/backtest`，请求体 = `contracts.BacktestRequest`（冻结）+ API 层 `market` + `locked_params`。**不在 contracts 里新增技能 wire**：`tellurion-contracts` 至今无该形状，本仓自造一份再自己消费，判据只能证明 mock 的行为（这是本单曾挂起的原因）。
  3. **锁定参数原字节下发**：`run.skill_jobs.locked_params_raw` 是 TEXT（不是 JSONB），执行端把这段字节**拼**进请求体，不重新编码。JSONB 会规范化数字文本（`0.00030` → `0.0003`），重新编码会让「原样下发」变成空话。本仓**不补默认值、不改值**：三键的语义与校验归 core（`cmd/analysis/backtest_locked_params.go` 的三种 400 code）。
  4. **行的形状即证据**：`skill_name` / `skill_version`（执行了什么）、`locked_params_raw` + `locked_params_hash`（什么口径，原字节可追）、`submitted_by`（谁提交的）、`attempts` + `max_attempts`（几次尝试）、`status` / `result_status` / `failure_kind` / `error_code` / `error_message`（终态与错误码）、`core_run_id`（对端落在哪个 run）。七项里少一项都不算证据。
  5. **不新增 `kind=skill` 证据行**：`run.run_evidence.run_id` 是 `REFERENCES run.backtest_jobs(id)`。技能行不在那张表，要写证据只能先把技能 job 伪装成一个 backtest run —— 那是**伪造主体**，比两份账分家更糟。故技能行自带证据（见 4）。
  6. **入口是本仓任务面、鉴权与既有 runs 端点同级**：`POST /api/runs/skills` / `GET /api/runs/skills/{id}`，service 角色 + 限流（与 `POST /api/runs/shadow` 同一先例）。提交人取自鉴权闸放行时的身份，落到 `submitted_by`（开放装配归一成 `open-access`，不留空串）。
  7. **未配置执行端就不装任务面**：`CORE_BACKTEST_URL` 为空 ⇒ 两条路由都不注册、宿主不启动、回收跳过。注册一个没人执行的任务面，会把「未接通」伪装成「已排上」。
  8. **失败两分类**：可重试（传输层 / 408 / 429 / 5xx）→ attempts+1，未超预算回 pending，超预算 `failed` + `attempts_exhausted` + 告警；不可重试（其余 4xx，典型是 `params_unlocked` / `locked_params_invalid` / `locked_params_drift`）→ 立即 `failed` + `non_retryable` + 告警，对端 code 原样保留、不消耗预算。
- **理由**：把「技能」当成一条**任务车道**而不是一种「新 run」，能同时满足三件事：不碰冻结的 10 方法队列、证据不伪造主体、执行不复制引擎。锁定参数走字节拼接是唯一能让「原样下发」可断言的实现方式（`internal/coreskill` 的用例逐字节钉住）。
- **代价 / 后果**：
  - **重试可能重复创建 core run**：core 的 `POST /api/backtest` 不认 `Idempotency-Key`（实测 `cmd/analysis` 无该 header 处理）。所以只把「传输层失败 / 5xx」当可重试；那两种情况下对端多半没有完成。5xx 语义上的极端情形（core 已建 run 后崩溃）会留下两条 core run——行上的 `attempts` 与告警能查出来，但本仓无法自动去重。补齐需要 contracts / core 提供幂等入口。
  - **没有技能注册表**：本仓不校验 `skill_name` / `skill_version` 是否存在（agent 的 `SkillSpec` 不在本仓的数据面里）。版本由提交方声明；校验它等于「自造一份技能目录」。
  - **两份账**：技能证据在 `run.skill_jobs`，run 证据在 `run.run_evidence`。查询要分两处，且没有统一的 `kind` 视图。
  - **无自动调度**：技能要显式提交（与影子任务同一条纪律）；按门禁自动触发属后续切片。
  - **告警只有进程日志**：`queue.SkillAlarm` 的默认实现写日志，本仓没有告警通道（与主队列 `attempts_exhausted` 的处置一致：可查即告警面）。
- **重开条件（写清，别让两份账永久分家）**：当 `run.run_evidence` 支持**主体类型**（`subject_kind` / `subject_id`，即不再用指向 `backtest_jobs` 的单一 FK）时，把技能证据合并回一张表，`run.skill_jobs` 只保留队列字段。触发者应是那一次表结构变更的工单，不是本 ADR 的读者。
- **替代关系**：曾考虑「技能行写进 `run.backtest_jobs`」——需要伪造 `BacktestRequest` 或给冻结面加 kind 列（MAJOR），否决；「在 contracts 里新造技能执行 wire」——判据只能证明 mock，且与「不自造契约再自己消费」冲突，否决；「orch 直接调 agent 的 `Host.Invoke`」——`Host` 在 agent 进程内，跨进程只能靠 wire，而 wire 不存在，否决。
