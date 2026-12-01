# 0007 · 晋级通路的证据由 orchestration 组装，core 只消费成品

- **状态**：已裁决（2026-12-01，用户裁决；记录：agent）
- **场景**：
  1. `E-V43-1` 要求的四类证据（`strategy_identity` / `shadow_comparison` / `oos_conclusion` / `v1_elements`）在 core 端到端跑不通：`cmd/analysis/champion_stage_source.go` 只投影阶段、证据恒空，真实 HTTP 晋升恒被拒为 `missing_evidence`。
  2. 只读调查（`tellurion:reports/v2/E-V43-1/evidence-surface-survey.md`）实测：
     - `strategy_identity`：有产出（`quant.run_provenance`）、有 HTTP 读面（`GET /api/backtest/{id}/provenance`）；
     - `shadow_comparison`：analytics 有 `EvaluateShadow`，但**只被自身测试调用**、无 HTTP 路由；`kind=shadow` 只存 run 身份，没有完成标志与指标条数；
     - `oos_conclusion`：core 的 walkforward 只回响应、**不落库**；证据账本无 `oos` kind，`oos_report_ref` 是不可解析的裸字符串；
     - `v1_elements`：只有 `E-V44-1` 两腿文件报告，`E-V44-2/3` 不存在。
  3. 两个候选：A = core 新建 `pkg/evidence` + 各仓客户端（4 仓）；B = orchestration 提供证据包端点、core 只消费成品（2 仓）。
- **决策**：
  1. **选 B**。证据的「组装 + 三态」归 orchestration，core 只做「消费 + 判定」。切三段施工：`B1 入账` → `B2 证据包端点` → `B3 core 消费`。
  2. **B1（本 ADR 同批落地）**：在既有 `run.run_evidence` 上加两种**结论证据** kind，各带完整坐标与完成判据：
     - `shadow_comparison`：候选/基线 run + 基线 `run_spec_hash` + 口径锁指纹 + `report_ref`（必须带 scheme）+ `report_hash`（报告规范 JSON 的 sha256）+ `complete`（必须为 true）+ `basis`（out_of_sample / in_sample）+ `metrics_total` / `metrics_failed`；
     - `oos`：`report_ref` + `report_hash` + `completed`（必须为 true）+ `passed` + `windows` + `isolation_gap_days` + `train/test/step_days`（后五者必须为正）。
     写入口：`POST /api/runs/jobs/{id}/shadow-comparison`、`POST /api/runs/jobs/{id}/oos-evidence`（201 新建 / 200 幂等 / 400 半成品）。生产侧：analytics `ShadowDeltaReport.BuildComparisonEvidence` 产出与校验键一一对应的载荷。
  3. **B2/B3 不变的口径**：证据包端点按类给 `present` / `absent` / `unavailable` 三态；`absent` 进 `missing`，`unavailable` **整体 503** 并说明读不到哪一类。**禁止**用 200 + 空数组表示「没有」；core 不得把 `unavailable` 降级成「没证据」，更不得据此放行。
- **理由**：
  - **账本归口**：ADR-045 D8 与 `I-V43.P5` 已经把证据账本定在 orchestration。A 会在 core 再造一个读取面，等于对同一批证据维护第二套坐标解释。
  - **两套真相风险**（A 的主要否决理由）：core 若自己拼 `shadow_comparison`/`oos`，`report_ref` 解析、`metrics_failed` 计数、`basis` 词表都会在 core 与 producers 各有一份；任何一边改口径，另一边不会红，只有事后对账才能发现。B 把「这份证据是什么」钉在账本一行里，core 拿到的是成品。
  - **改动面**：A 要动 4 仓并可能触发 contracts 评审；B 只动 2 仓（orch + core），当前 B1 只动 orch + analytics。
  - 被否选项：A（core 新建 `pkg/evidence` + 各仓客户端）——理由同上三条；此外 core 没有任何证据读取面的既有基建（无 `pkg/evidence`），从零建客户端比在已有账本上加两个 kind 更贵。
- **代价 / 后果**：
  - `shadow_comparison` / `oos` 的**生产者接线**尚未完成：analytics 目前只给出构造器，B1 的端点可以由任何持有报告的一方调用；core 的 walkforward 仍不落 OOS 证据（那需要 core 侧改动，属 B3）。
  - analytics 的载荷键与 orchestration 的校验键目前是**两处定义**（跨 module，无法共享 internal 类型）；B2 把端点 wire 化时应收口到 contracts，否则有漂移风险（已登记为 B2 的前置检查）。
  - B2/B3 完成前，core 的晋级通路**仍然恒拒**——这是预期行为，不是回归。
  - 半成品一律拒绝入账，代价是「对照跑了一半」无法留痕；需要留痕的场景应写入 `run.evidence_attempts`（既有机制），而不是伪造一条结论证据。
- **替代关系**：无。与 ADR 0002（证据表只装上游原文）、0005（证据表合并）同口径：仍然一张 `run.run_evidence`，只追加 kind 与字段，不新建表。

## B2 落地（2026-12-01）

**1. 载荷收口到 `tellurion-contracts v0.18.0`（本 ADR 自己记的那条代价的解除）**

- 新增 `evidence/` 包：`ShadowComparisonPayload` / `OOSPayload` + `Validate(runID)`、
  证据包三态 `Status` / `Class` / `PackItem` / `Pack`。
- `tellurion-analytics` 的 `BuildComparisonEvidence` 改为返回契约类型并在构造后自检；
  `tellurion-orchestration` 的两个 `validate*` 改为解码契约类型后调 `Validate`，
  **不再保留第二套键名与阈值**（`requireAddressableRef` / `boolValue` / `intValue` 已删）。
- 代价如实登记：analytics 此前「零 contracts 依赖」，为这一条开了**唯一**白名单
  （`tellurion-contracts/evidence`），裁决 ③ 的 `analysis` DTO owner 口径不变
  （`tellurion-analytics:docs/api-schema.md` §6.4.1）。

**2. 三态读面 `GET /api/runs/{id}/evidence-pack`**

- 逐类给 `present`（有行且 `report_ref` 是 `scheme://`、`report_hash` 非空）/
  `absent`（查询成功、账本无该类行）/ `unavailable`（读账失败，或行存在但坐标残缺）。
- **任一 `unavailable` ⇒ 整体 503 `evidence_unavailable`**，响应体仍逐类说明读不到什么。
  `absent` 是 200 里的一个明确结论，**不**产生 503。
- **禁止** 200 + 空数组：`BuildEvidencePack` 恒为每类给条目，`Pack.Validate` 拒空 items
  与同类重复；状态与字段互斥（`present` 不得带 reason，`absent`/`unavailable` 不得带
  ref/hash）。

**3. 覆盖范围的边界（不许冒充）**

- 只覆盖账本拥有的两类：`shadow_comparison` / `oos_conclusion`。
- `strategy_identity`（core `run_provenance`）与 `v1_elements`（文件报告）**不**由本仓
  报 `absent` —— 那会把「我们没有这份证据」说成「这份证据不存在」。两类由 core 在
  B3 的读取面上合并来源。
- 同一类有多行时取最后一条（账本只追加），不把两次结论拼成一条。

**判据（破坏验证，均在独立 worktree 上改坏后红、还原后绿）**

| 改坏的方式 | 结果 |
|---|---|
| `absent` 渲染成 `unavailable` | 红：`TestEvidencePack_AbsentIsAbsentNotUnavailable` 得到 503 |
| `unavailable` 降级成 200 + 空数组 | 红：`TestEvidencePack_LedgerDownIs503NotAbsent` 得到 200 / `items:null` |
| 账本连不上时返回 `absent` | 红：同一用例得到 200 + `absent`；行残缺用例同样红 |
| analytics 去掉契约自检 | 红：`TestBuildComparisonEvidence_RejectsBareRefAndUnknownBasis` 放行了裸 ref |

**仍然成立的代价**：B3 之前 core 的晋级通路依旧恒拒（预期行为）；`OOSPayload` 今天只有
orchestration 一个使用方（按 contracts「≥2 仓」门槛属提前入册，理由见 contracts 台账）；
证据包的**消费**接线（core 把 `absent` 进 missing、`unavailable` 走 503）归 B3。

