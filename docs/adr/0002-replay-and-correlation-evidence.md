# 0002 · 重放与相关性证据：只搬运坐标，不解释结论

- **状态**：已裁决（来源：ODR-075 D2/D3；`tellurion-docs:docs/design/v2-0-target-architecture.md` §4；工单 `ORCH-V2-P1A-REPLAY-JOB` / `ORCH-V2-P1C-CORRELATION-EVIDENCE`）
- **场景**：v2 门禁要求「同一冻结输入重放、结果逐位一致」与「滚动相关性判定」。两件事都需要**可复核的坐标**：重放要能证明两次跑的是同一份输入（三 hash + seed + 数据版本），相关性要能回放当时的窗口 / 阈值 / 口径版本与上游原文。把这些塞进 `run_artifacts` 会撞冻结面；把判定结论写进本仓会让控制面开始解释结果（违反 ADR-0001）。
- **决策**：
  1. **新开只追加表 `run.run_evidence`**，不改 `run_artifacts` 的冻结最小集。两种 kind：`replay`、`correlation`。
  2. **重放不改一个字段**：子 run 的请求就是既有 `run_spec` 的 canonical 字节；提交两次必得两条 run + 两条证据（重放不是幂等键，没有客户端幂等键）。子 run 的 `max_attempts = 1`，失败即失败，不静默重投。
  3. **判据只携带不裁决**：`FrozenInput = (run_spec_hash, dataset_snapshot_hash, seed)` 由 `internal/plan` 携带，是否「逐位一致」由调用方拿两份证据比对。`data_version`（tellurion-data 的内容派生文本）原样存、不解析、不参与判定。
  4. **相关性证据按原字节存**：`response_text` 是 analytics 响应原文，`response_hash = sha256(原字节)`；结论字段只随原文存在，本仓代码不出现该字段、不据此分支。上游失败（传输 / 非 2xx / 缺 `method_version`）⇒ 502 + 上游码，**不写任何证据**。
- **理由**：控制面只承担「派活 + 留痕」的故障域；证据可被任何下游按 hash 复核，但判定权留在门禁与 analytics。只追加保证历史不被覆写（同一 run 重放两次就是两条证据，抹掉一条等于抹掉一次调度）。
- **代价 / 后果**：① 证据表随调度线性增长，需按 run 保留期清理（当前与 `run_artifacts` 同策略：永久）；② 入队与证据是两张表、无跨表事务，证据写失败时 run 已入队——选择 fail-loud（`evidence_not_stored` + 报文点名 run id）而非伪造回滚；③ 相关性端点依赖 analytics 的 `method_version` 扩展，未实现前该端点会 fail-closed（502 `correlation_upstream_invalid`），这是预期行为。
- **替代关系**：曾考虑「给 `run_artifacts` 加列」——撞冻结面（评审成本高且语义不同）；「把证据写成 run 的 `result` 字段」——变成解释结果；均否决。

## 补记（2026-11-30）：失败尝试为什么不能进证据表

- **背景**：P1C 口径澄清——门禁侧必须能区分「没做相关性校验」与「做了但上游失败」，且不能只靠 502 与日志；同时 `run.run_evidence` 的语义是「上游说了什么」，读它的人会把每一行当原文读。
- **决策**：新开只追加表 `run.evidence_attempts`（第八张表），`status` 由 CHECK 限定为 `failed`，带本仓 `error_code`、上游 `upstream_status` / `upstream_code`（拿不到即 NULL）与调用坐标。证据表**只有上游返回的行**。
- **为什么不用现成的任务表 `run.backtest_jobs`**：那是**可被 worker 领取**的任务队列——`Enqueue` 强制 `pending`、`request_json` 必须是 `BacktestRequest`、行会被 `Claim` 派给执行进程。一条「校验尝试」没有可执行体，写进去只能伪造一个 run（`GET /api/runs/jobs` 会列出它、`/provenance` 会因无留痕报 500），且要绕过冻结的 10 方法队列语义（加方法 = MAJOR）。`parent_jobs` 的 `kind` 限定 `{batch, walkforward}`、`run_artifacts` 是冻结面，同样不合身。
- **为什么不把失败写成一条「response 为空的证据」**：传输层失败根本没有上游原文，4xx 的原文也只是拒绝原因；混进证据表会让「我们没打通」冒充「上游这么说」。证据表一旦出现非上游返回的行，就不能再按「原文逐字节」读。
- **代价**：多一张表与一对读写方法（`SaveAttempt` / `ListAttempts` 并进 `EvidenceStore`），`Ready` / `Reset` / 表数守卫 / 迁移指纹从七表同步到八表；失败腿多一次写库，写不进去时返回 `500 evidence_attempt_not_stored`（不静默回 502——留痕丢失必须响亮）。
