# 0006 · 技能自动触发：先调度（窗口 + 幂等键），事件触发挂起

- **状态**：已裁决（来源：`tellurion-docs:docs/design/v2-0-implementation-design.md` §V-40 `I-V40.P3`；工单 `ORCH-V2-P2D-SKILL-SCHEDULE`，2026-12-01）
- **场景**：技能宿主已经能执行，但只有 `POST /api/runs/skills` 这一条显式提交入口——「按点自动跑一次技能」没有触发源。v2 设计只定义了「技能宿主执行」，**没有**定义事件触发（门禁通过 / 外部事件）的事件源、事件身份与去重窗口。
- **决策**：
  1. **触发源先只做调度**：`queue.SkillScheduler` 按**固定间隔窗口**把技能运行排进队列。事件触发**不实现**（见「挂起与重开条件」）——没有设计口径就不发明触发语义。
  2. **幂等键 = (技能名, 版本, 锁定参数 hash, 窗口起点) 的 sha256 摘要**。摘要而不是拼明文：`MaxIdempotencyKeyLen = 128`，而「技能 + 版本 + 64 位 hash + 窗口」很容易超。键**不含配置名**：判据是「同一 (技能, 版本, 锁定参数 hash, 触发窗口) 只入队一次」，两条名字不同但身份相同的配置不能各排一行（回测请求体不同则撞 `ErrIdempotencyConflict` 并告警——那是配置错误）。键落在 `run.skill_jobs.idempotency_key` 唯一索引上，因此：
     - 同一窗口重复 tick ⇒ 同键 ⇒ `EnqueueSkill` 返回既有行（`created=false`）；
     - 进程重启 / 多副本 ⇒ 键只由时钟与配置算出，不依赖进程内「上次跑过了」；
     - 多副本同时 tick ⇒ 唯一索引只有一个赢家，另一个读回同一行。
  3. **窗口 = `now.UTC().Truncate(interval)`**：窗口长度是每条配置的 `interval_seconds`。窗口前进一个间隔才产生新键；调度器**不补跑**错过的窗口（补跑需要「从哪开始补」的口径，设计里没有）。
  4. **保留低优先级车道**：`run.skill_jobs` 增加 `trigger_kind`（`explicit` / `schedule`）与 `priority`。显式提交恒为 `0`，调度触发恒为 `-1<<20`（与影子车道同一条先例，ADR 0004）。领取顺序改为 `priority DESC → created_at ASC → id ASC`：只要主车道还有 pending，自动任务就不会被领。两维由触发源填，提交面不接受调用方指定（`SkillJobInput.Validate` 关门）。
  5. **深度分开算**：`QueueDepth` 分别返回显式 / 调度的 pending 数。调度车道有 `MaxScheduledPending`（默认 1）：宿主没在跑时到上限就跳过本轮并记日志（含窗口与深度），不继续灌队列。主车道深度不受调度车道影响。
  6. **失败可见**：执行失败仍走既有 `max_attempts` + `SkillAlarm`（不静默重试到爆）；调度器入队失败 / 同键口径冲突发 `schedule_enqueue_failed` 告警，并作为 tick 错误上抛给 loop 日志。自动触发的行 `submitted_by = scheduler:<配置名>`，证据（`kind=skill`）随之落库，谁排的可追。
  7. **配置入口 fail-closed**：`-skill-schedule-file` / `SKILL_SCHEDULE_FILE`（JSON 数组）。文件缺失 / 解析失败 / 单条校验失败 / 重名都在**启动期**拒绝；配了调度但没有执行端（`CORE_BACKTEST_URL` 为空）同样拒绝启动——把活排给没人跑的队列比不排更难查。
- **理由**：自动触发最容易出错的不是「跑不跑」，而是「同一个窗口跑了几次」。把去重放在**键 + 唯一索引**上，重复 tick、重启、多副本三种场景共用一条判据；把车道隔离放在**行上的优先级**上，重启后领取顺序不依赖任何进程状态。两者都复用既有语义（幂等入队、保留优先级），不新增队列原语。
- **代价 / 后果**：
  - 固定间隔没有日历语义：做不到「交易日收盘后」「每月第一个工作日」这类表达。需要时再引 cron 解析（那是配置层增量，不改键与车道）。
  - 不补跑：进程停了三小时再启动，只排当前窗口那一行；中间窗口不会补（避免把「停机」翻译成「补跑一堆回测」）。
  - 调度器没有 leader election：多副本都会 tick，靠唯一索引去重；多出来的那次是读回既有行，代价是一次幂等查询。
  - 调度车道深度上限默认 1 意味着宿主长时间停摆时每个新窗口都会被跳过（日志可见）；恢复后只排恢复时刻的窗口，不追历史。
- **挂起与重开条件（事件触发）**：门禁通过 / 外部事件触发技能**未实现**。重开条件：`tellurion-docs` 的 v2 设计给出①事件源与投递语义（谁发、至少一次还是至多一次）、②事件身份（用什么做去重键）、③与门禁结果的关系（哪类门禁结论触发哪类技能）。三者缺一，事件触发就只能靠猜——猜出来的去重窗口会在事件重投时重复建 run。
- **判据**：`go test ./internal/queue -run "TestSkillScheduler"`（同一窗口三 tick 只入队一次、重启后仍不入队、窗口前进才新建、显式车道优先、车道满跳过、键冲突告警）；`go test ./internal/pgstore -run TestPGSkillScheduler`（真库跨实例去重 + 深度分开 + 领取顺序）；`go test ./internal/queue -run TestSkillHostEvidenceWriteFailureIsAlarmed`（证据写失败留告警）。破坏验证：把键从窗口改成时间戳 ⇒ 重复 tick 重复入队，用例必红。
