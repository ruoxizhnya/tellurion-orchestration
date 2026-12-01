# 0003 · 网格搜索的预算与结果复用：身份完整、指纹一致、口径由调用方声明

- **状态**：已裁决（来源：`tellurion-docs:docs/design/v2-0-implementation-design.md` §V-24 `I-V24.P6` / 证据行 `E-V24-2`；工单 `ORCH-V2-P1D-GRID-BUDGET`）
- **场景**：参数高原搜索要在网格上展开成百上千次求值。两件事必须有硬口径：① 一次搜索花多少算力由谁定、超了怎么办；② 同一个求值点已经跑过时，能不能直接复用既有结果——以及「凭什么说复用的是同值」。
- **决策**：
  1. **预算是硬闸，不是告警**：`POST /api/runs/grid` 必须声明 `budget.max_evaluations`（缺省 / 非正 → 400 `invalid_params`）；`required = planned - reused` 超过预算即**整单拒绝**（422 `budget_exceeded`，报文带 `required / budget / reused / conflicted`），**不落父行、不落子 run**。`plan.PlanGrid` 在拒绝路径上返回**零计划**，调用方拿不到子 run，「先排再说」在类型层面就不可达。
  2. **复用按完整求值身份，不按「请求看起来一样」**：身份 = `request_hash`（canonical RunSpec 的 sha256）× `dataset_snapshot_hash` × `engine_version`。后两项不在 RunSpec 里（core 运行时由 data 侧 resolve、引擎版本是部署事实），所以**由调用方在 `caliber` 里声明**，orch 只做一致性判定。
  3. **同值靠结果指纹，不靠相似度**：复用取既有 run 的 `run_artifacts.artifact_hash` 作结果指纹；留痕缺指针或指纹一律不可复用。**同一身份出现两个不同指纹 ⇒ `ErrReuseConflict`，本次不复用**，并把全部来源（run id + 指纹）落成 `kind=reuse_conflict` 证据——这使缓存同时是一个**不确定性探测器**：只报错不留账，事后查不出是哪两次跑的、差在哪。
  4. **复用不改计划身份**：命中的子 run 照样入队（`parent_job_id` 齐全、`plan_hash` 只由网格决定），入队后经 `CacheCompleter.CompleteFromCache` 立刻按既有结果收尾，并落 `kind=reuse` 证据。若为了省一行而把命中项从计划里删掉，同一请求重放会因缓存变暖算出另一个 `plan_hash`，`parent_jobs(plan_hash)` 唯一索引会把「补齐」变成 `409 idempotency_conflict`——幂等补齐路径就断了。
  5. **口径声明错了要看得见**：`ReuseLookup` 除命中 / 冲突外还返回 `Mismatches`——同一 `request_hash` 下**口径不同**的既有结论逐条列出（声明值 vs 实际值），随 `budget.caliber_mismatches` 回到调用方。
- **理由**：控制面只做「算力配额 + 身份判定」，不解释结果（ADR-0001）。预算放在提交面而不是执行面，是因为「排完再报」既浪费算力又污染队列；复用放在计划层而不是执行层，是因为只有计划层同时握有请求身份与（声明的）口径。指纹一致才算同值这条，把「缓存」从加速手段升级为对了引擎确定性的探针：引擎若对同一输入给出两个 hash，缓存会先于任何门禁把它顶出来。
- **代价 / 后果**：
  - **声明口径的风险（必须知道）**：`dataset_snapshot_hash` / `engine_version` 由调用方声明，orch 无法独立推导。**声明写错就会挑错源**——比如把新数据集误写成旧快照，就会复用到旧数据上的结论。缓解有三层：① 命中必须同身份**且**有指纹（写错到不存在的组合 = 直接 miss，只是慢）；② 同 `request_hash` 不同口径的既有结论会进 `caliber_mismatches` 回到调用方（这是「声明写错」的唯一可视信号）；③ 同身份多指纹直接判冲突并留证（声明若把两次不同口径的 run 归并到同一身份，只有在两侧 artifact 口径被篡改时才可能发生，属于库侧破坏，会在 `reuse_conflict` 里暴露）。**这三层都不能证明声明正确**，只能让错误可见——门禁若要更强的保证，需要 core / data 侧把口径写进 RunSpec 或提供可校验的回执，那是跨仓改动，不在本仓。
  - `POST /api/runs/grid` 的请求形状归本仓（不进 contracts）：它是算力配额语义，不是执行侧契约。若将来 contracts 需要收编，按 MAJOR 走。
  - 复用后父记录立刻需要一次汇总重算（`SyncSummary`），提交路径比通用 batch 多一步写。
  - `budget` 只约束**本次**提交；跨多次提交的累计配额（按项目 / 按日）不在本轮，见 `docs/TASKS.md` 的挂起项。
- **替代关系**：曾考虑「把 budget / caliber 塞进 `POST /api/runs/parents` 的请求体」——请求体是 contracts 冻结面，塞新字段 = 跨仓 MAJOR 改动；「预算超了先排再标记超限」——正是要否决的告警式做法；「命中就从计划里删子 run」——会破坏 `plan_hash` 的稳定身份；均否决。
