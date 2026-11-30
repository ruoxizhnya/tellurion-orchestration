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
