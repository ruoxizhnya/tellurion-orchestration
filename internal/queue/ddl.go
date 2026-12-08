package queue

// `run` schema 的建表语句（本仓是这组表的唯一 owner，见 docs/db-schema.md）。
//
// 执行机制取向 ①：Go 数组 + 启动时逐条执行，幂等、无版本表、无 down（与 core
// 一致）。因此这里**不放** migrations/*.sql 可执行件：DDL 的唯一真相是本切片。
//
// 形状对表 docs/ARCHITECTURE.md §9.5；列口径对表 docs/db-schema.md §5。
// 改表 = 先改文档（结构级变更还要 ADR），再改这里。
//
// 施工 ③（2026-10-23，DDL 首次落库）改动两条，都在「任何库里都还没有这套表」的
// 窗口里改原文、而不是追加 ALTER（追加 ALTER 是给已落库的语句用的）：
//   - `backtest_jobs.request_canonical`：identity 的**字节锚点**，见下面该表的注释；
//   - 领取索引去掉键里冗余的 `status`（partial 谓词已经限定了它）。

// migrations 只允许追加；已落库的语句不得改写（只前滚）。
var migrations = []string{
	`CREATE SCHEMA IF NOT EXISTS run`,

	// run.backtest_jobs：任务队列（两轴状态：status 生命周期 / result_status K9）。
	//
	// `request_canonical` 是 identity 的**字节锚点**：`request_hash` 必须
	// 恒等于 `sha256(request_canonical)`。`request_json` 仍是 JSONB（可查询），
	// 但 JSONB 会规范化数字文本（`1e-05` 读回成 `0.00001`），拿它复算 hash 会把
	// 同一个幂等键判成两次不同的请求——所以读路径回 `request_canonical`，
	// 实测钉子见 `internal/pgstore/hashanchor_test.go`。
	`CREATE TABLE IF NOT EXISTS run.backtest_jobs (
		id                TEXT PRIMARY KEY,
		idempotency_key   TEXT,
		request_hash      CHAR(64) NOT NULL,
		request_json      JSONB NOT NULL,
		request_canonical TEXT NOT NULL,
		status            TEXT NOT NULL DEFAULT 'pending'
		                  CHECK (status IN ('pending','running','cancelling','completed','failed','cancelled')),
		result_status     TEXT
		                  CHECK (result_status IS NULL OR result_status IN ('completed','invalid','failed')),
		priority          INT NOT NULL DEFAULT 0,
		attempts          INT NOT NULL DEFAULT 0,
		max_attempts      INT NOT NULL DEFAULT 3,
		worker_id         TEXT,
		lease_until       TIMESTAMPTZ,
		cancel_requested  BOOLEAN NOT NULL DEFAULT FALSE,
		error_message     TEXT,
		result_uri        TEXT,
		created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
		started_at        TIMESTAMPTZ,
		completed_at      TIMESTAMPTZ
	)`,
	// 幂等键唯一；DB 允许 NULL 只为迁移存量行（API 层保证必填）。
	`CREATE UNIQUE INDEX IF NOT EXISTS backtest_jobs_idempotency_key_uidx
		ON run.backtest_jobs (idempotency_key) WHERE idempotency_key IS NOT NULL`,
	// 领取顺序：priority 降序 → created_at 升序 → id 升序（PG 实现按此索引 SKIP LOCKED）。
	// 谓词只限定 `status='pending'`：Claim 的冻结判据是「pending 且租约已释放**或**
	// 已过期」（§9.2），把 `lease_until IS NULL` 写进 partial 谓词会让过期租约那一支
	// 走不到这个索引。第三键 id 与内存实现的 tie-break 同形（同 priority 同 created_at
	// 时两个实现必须领到同一条）。
	`CREATE INDEX IF NOT EXISTS backtest_jobs_claim_idx
		ON run.backtest_jobs (priority DESC, created_at ASC, id ASC)
		WHERE status = 'pending'`,
	`CREATE INDEX IF NOT EXISTS backtest_jobs_worker_idx ON run.backtest_jobs (worker_id, status)`,
	`CREATE INDEX IF NOT EXISTS backtest_jobs_created_idx ON run.backtest_jobs (created_at DESC)`,
	`CREATE INDEX IF NOT EXISTS backtest_jobs_result_status_idx ON run.backtest_jobs (result_status)`,

	// run.run_artifacts：三 hash + artifact 指针。🔒 冻结最小集（增列走评审）。
	// 不存 status：结论只从 backtest_jobs 取（单一同源）。
	`CREATE TABLE IF NOT EXISTS run.run_artifacts (
		run_id                TEXT PRIMARY KEY REFERENCES run.backtest_jobs (id),
		strategy_ref          TEXT NOT NULL,
		dataset_snapshot_hash TEXT NOT NULL,
		risk_rules_hash       TEXT NOT NULL,
		artifact_uri          TEXT,
		artifact_hash         TEXT,
		version_hash          TEXT,
		run_spec_hash         TEXT NOT NULL,
		params_hash           TEXT NOT NULL,
		params_json           JSONB NOT NULL DEFAULT '{}'::jsonb,
		seed                  BIGINT,
		kernel                TEXT NOT NULL,
		engine_version        TEXT NOT NULL,
		fill_timing           TEXT NOT NULL,
		created_at            TIMESTAMPTZ NOT NULL DEFAULT now()
	)`,

	// run.batch_runs：批量批次 + 三值计数 + 排序汇总（不复制子结果内容）。
	`CREATE TABLE IF NOT EXISTS run.batch_runs (
		batch_id          TEXT PRIMARY KEY,
		idempotency_key   TEXT,
		request_json      JSONB NOT NULL,
		status            TEXT NOT NULL DEFAULT 'pending'
		                  CHECK (status IN ('pending','running','cancelling','completed','failed','cancelled')),
		total             INT NOT NULL DEFAULT 0,
		completed         INT NOT NULL DEFAULT 0,
		invalid           INT NOT NULL DEFAULT 0,
		failed            INT NOT NULL DEFAULT 0,
		summary_json      JSONB,
		created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
		completed_at      TIMESTAMPTZ
	)`,
	`CREATE UNIQUE INDEX IF NOT EXISTS batch_runs_idempotency_key_uidx
		ON run.batch_runs (idempotency_key) WHERE idempotency_key IS NOT NULL`,

	// run.walk_forward_reports：窗口配置 + 逐窗 run 指针 + 三值计数。
	`CREATE TABLE IF NOT EXISTS run.walk_forward_reports (
		wf_id             TEXT PRIMARY KEY,
		idempotency_key   TEXT,
		request_json      JSONB NOT NULL,
		window_config     JSONB NOT NULL,
		status            TEXT NOT NULL DEFAULT 'pending'
		                  CHECK (status IN ('pending','running','cancelling','completed','failed','cancelled')),
		total             INT NOT NULL DEFAULT 0,
		completed         INT NOT NULL DEFAULT 0,
		invalid           INT NOT NULL DEFAULT 0,
		failed_windows    INT NOT NULL DEFAULT 0,
		report_uri        TEXT,
		summary_json      JSONB,
		created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
		completed_at      TIMESTAMPTZ
	)`,
	`CREATE UNIQUE INDEX IF NOT EXISTS walk_forward_reports_idempotency_key_uidx
		ON run.walk_forward_reports (idempotency_key) WHERE idempotency_key IS NOT NULL`,

	// run.worker_registry：心跳超时 → offline（不删行）。
	`CREATE TABLE IF NOT EXISTS run.worker_registry (
		worker_id          TEXT PRIMARY KEY,
		kernels            TEXT[] NOT NULL DEFAULT '{}',
		status             TEXT NOT NULL DEFAULT 'active'
		                   CHECK (status IN ('active','draining','offline')),
		last_heartbeat_at  TIMESTAMPTZ,
		drain_requested_at TIMESTAMPTZ,
		started_at         TIMESTAMPTZ,
		meta               JSONB
	)`,

	// ── 2026-10-25 裁-13（R6 已裁）：父计划一张表 + 子 run 关系一列 ──────────
	//
	// 为什么是一张表而不是 batch_runs / walk_forward_reports 两张：两种父共用
	// 同一套生命周期与三值汇总口径，`internal/plansuite` 已经在钉「不各写一套」；
	// 形状差异（窗口配置）落在 `plan_canonical` 里，不再复制一份 `request_json`。
	//
	// 身份 = `plan_canonical`（TEXT 字节锚点）+ `plan_hash`：与
	// `backtest_jobs.request_canonical` 同一条实测教训（JSONB 会规范化数字文本，
	// 拿它复算 hash 会把同一次提交判成两次）。
	`CREATE TABLE IF NOT EXISTS run.parent_jobs (
		parent_job_id   TEXT PRIMARY KEY,
		idempotency_key TEXT,
		kind            TEXT NOT NULL CHECK (kind IN ('batch','walkforward')),
		plan_canonical  TEXT NOT NULL,
		plan_hash       CHAR(64) NOT NULL,
		status          TEXT NOT NULL DEFAULT 'pending'
		                CHECK (status IN ('pending','running','cancelling','completed','failed','cancelled')),
		total           INT NOT NULL DEFAULT 0,
		completed       INT NOT NULL DEFAULT 0,
		invalid         INT NOT NULL DEFAULT 0,
		failed          INT NOT NULL DEFAULT 0,
		summary_json    JSONB,
		created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
		completed_at    TIMESTAMPTZ
	)`,
	`CREATE UNIQUE INDEX IF NOT EXISTS parent_jobs_idempotency_key_uidx
		ON run.parent_jobs (idempotency_key) WHERE idempotency_key IS NOT NULL`,
	// 计划身份唯一：同一份计划（plan_hash 相同）只能有一个父记录，即使调用方
	// 换了幂等键——X5b 的「同计划重复提交返回同一父 id」由这条索引兜底，
	// 不依赖两个实现各自记得去查。
	`CREATE UNIQUE INDEX IF NOT EXISTS parent_jobs_plan_hash_uidx
		ON run.parent_jobs (plan_hash)`,
	`CREATE INDEX IF NOT EXISTS parent_jobs_kind_status_idx
		ON run.parent_jobs (kind, status, created_at DESC)`,

	// 子 run 关系：一列可空外键（裁-13 明确不塞 request_json 父元数据）。
	// 用 ALTER 而不是改上面 CREATE TABLE 原文：这套表此前已落过真库，
	// 迁移只前滚（docs/db-schema.md §4）。
	`ALTER TABLE run.backtest_jobs
		ADD COLUMN IF NOT EXISTS parent_job_id TEXT REFERENCES run.parent_jobs (parent_job_id) ON DELETE SET NULL`,
	`CREATE INDEX IF NOT EXISTS backtest_jobs_parent_idx
		ON run.backtest_jobs (parent_job_id) WHERE parent_job_id IS NOT NULL`,

	// ── 2026-11-30 v2 门禁证据（ORCH-V2-P1A / P1C）━━━━━━━━━━━━━━━━━━━━━━━━━
	//
	// 为什么不进 run.run_artifacts：那是「一次 run 的三 hash + artifact 指针」的
	// 冻结最小集（🔒，增列须评审）；重放 / 相关性证据是「某次调度留下了什么证据」，
	// 主体可以是同一个 run 的多条流水，且只追加。设计取向见
	// docs/adr/0002-replay-and-correlation-evidence.md。
	//
	// 身份双列（payload_json + payload_canonical）沿用 request_json /
	// request_canonical 的教训：JSONB 会规范化数字文本，身份只认 TEXT 锚点。
	// `response_text` 是上游响应的**原字节**，不重编码、不 JSONB。
	//
	// 这张 CREATE TABLE 已落过真库，**不得改写**：主体两维（`subject_kind` /
	// `subject_id`）与 `run_id` 可空化在下面的 ALTER 块里前滚（2026-12-01 证据表合并）。
	`CREATE TABLE IF NOT EXISTS run.run_evidence (
		evidence_id       TEXT PRIMARY KEY,
		kind              TEXT NOT NULL CHECK (kind IN ('replay','correlation')),
		run_id            TEXT NOT NULL REFERENCES run.backtest_jobs (id),
		parent_run_id     TEXT,
		payload_json      JSONB NOT NULL,
		payload_canonical TEXT NOT NULL,
		payload_hash      CHAR(64) NOT NULL,
		response_text     TEXT,
		response_hash     CHAR(64),
		created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
		CHECK ((response_text IS NULL) = (response_hash IS NULL))
	)`,
	`CREATE INDEX IF NOT EXISTS run_evidence_run_idx
		ON run.run_evidence (run_id, created_at ASC, evidence_id ASC)`,

	// ── 2026-11-30 相关性校验的失败尝试（ORCH-V2-P1C 口径澄清）━━━━━━━━━━━━━━━━
	//
	// 为什么不进 run.run_evidence：那张表的语义是「上游说了什么」，读它的人会把
	// 每一行当原文读；失败尝试（尤其传输层失败）根本没有上游原文，混进去等于让
	// 「没打通」冒充「上游这么说」。门禁侧要靠这张表区分「没做校验」与「做了但
	// 上游失败」——证据非空 = 做过且有原文；尝试非空 = 做过但失败；两者皆空 = 没做。
	//
	// 也不落 run.backtest_jobs：那是**可被 worker 领取**的任务队列（入队强制
	// pending、请求体必须是 BacktestRequest），一条「校验尝试」没有可执行体，写进去
	// 只能伪造一个 run 并绕过冻结的 10 方法队列语义。见 ADR 0002 的补记。
	//
	// 只追加；status 今天只有 failed（成功写成一条证据，不在这里）。
	`CREATE TABLE IF NOT EXISTS run.evidence_attempts (
		attempt_id        TEXT PRIMARY KEY,
		kind              TEXT NOT NULL CHECK (kind IN ('correlation')),
		run_id            TEXT NOT NULL REFERENCES run.backtest_jobs (id),
		status            TEXT NOT NULL CHECK (status IN ('failed')),
		error_code        TEXT NOT NULL,
		upstream_status   INT,
		upstream_code     TEXT,
		payload_json      JSONB NOT NULL,
		payload_canonical TEXT NOT NULL,
		payload_hash      CHAR(64) NOT NULL,
		created_at        TIMESTAMPTZ NOT NULL DEFAULT now()
	)`,
	`CREATE INDEX IF NOT EXISTS evidence_attempts_run_idx
		ON run.evidence_attempts (run_id, created_at ASC, attempt_id ASC)`,

	// ── 2026-12-01 v2 证据词表：复用 + 影子 + 技能（I-V24.P6 / I-V25.P4 / ADR 0005）━━━
	//
	// 一次扩到最终词表：`reuse`（命中既有结论）、`reuse_conflict`（同身份多指纹的
	// 冲突留证）、`shadow`（影子对照坐标）、`shadow_comparison`（对照结论）、
	// `shadow_spec`（core 上报的口径锁档）、`oos`（样本外结论）、`skill`（技能宿主
	// 执行证据，证据表合并）；V3 M2 T2 再补 `batch_event_diff` / `investment_validation` /
	// `technical_validation`（策略级报告证据，2026-12-07）—— 表、列、索引一个都不动，
	// 只加宽 kind 词表。
	//
	// **只有这一版**（先 `reuse` 版、再补 `shadow` 版、最后再补 `skill` 版是错的）：
	// 本仓迁移没有版本表、每次启动**整体重放**（docs/db-schema.md §4），所以任何一版
	// 较窄的 CHECK 都会在「库里已有更宽词表写进来的行」时把后续启动全部卡死——实测：
	// 先跑过 `shadow` 版之后，重放 `reuse` 版那一条会在 ADD CONSTRAINT 上
	// 报 `is violated by some row`，服务再也起不来。词表只能往**最终形态**加，
	// 不能留中间态。
	//
	// 老名字每次启动 `DROP ... IF EXISTS`（CREATE TABLE 的内联 CHECK 与本条早先的
	// 显式命名都是它）；新名字用守卫 ADD——重放时约束已存在就跳过，不做无谓的
	// 「删了再加」（那会让每次启动都全表校验一遍）。
	//
	// **2026-12-01 补 `shadow_comparison` / `shadow_spec` / `oos`（ORCH-V2-V25-P2）**：
	// 上面「已存在就跳过」的守卫有个盲区——存量库的约束是 6 值版，`IF NOT EXISTS`
	// 会直接跳过，于是新 kind 永远写不进来（实测 `TestPGShadowLane` 在真库腿上红）。
	// 修法不是再加一条 `ADD CONSTRAINT`（会与旧约束打架），而是把守卫从「存在即跳过」
	// 升级为「**已是最终词表才跳过**」：先读 `pg_get_constraintdef`，缺任一新增值就
	// 换成最终形态。只前滚、不改原 `CREATE TABLE` 文本，重放时若已是终态则零动作。
	//
	// **2026-12-07 补 `batch_event_diff` / `investment_validation` / `technical_validation`
	// （V3 M2 T2）**：同一条守卫、同一张表；负载是三份策略级报告证据。判据列表一并加宽，
	// 否则存量 9 值库永远升不上来（同 V-25.P2 的盲区）。
	//
	// **2026-12-08 补 `dual_run_diff`（V3 M3a T2，设计 D-7）**：双跑日结论的载荷核心是
	// contracts `dualrun.DiffConclusion`（T1 冻结）。本单只加宽词表、**不写这张表**：
	// 落账的生产者是 core T3（跑两链、逐日对比在那边），orchestration 侧另开
	// `run.dual_run_days` 记日账。
	//
	// **2026-12-08 补 `actual_vs_expected`（V3 M3b T10）**：五维快照的载荷核心是
	// contracts `monitor.ActualVsExpected`（T7 冻结），生产者在**本仓**
	// `internal/monitor`（调度触发 → 调 core 只读端点 → 落本表）。
	//
	// **2026-12-08 补 `revalidation_trigger`（V3 M3c T13）**：再验证触发的载荷核心是
	// contracts `lifecycle.Trigger`（T11 冻结），生产者在**本仓** `internal/revalidation`
	// （显式触发 → 调 core 只读端点 → 八条全部落本表）。
	//
	// **2026-12-08 补 `model_evaluation`（V3 M4 T3，设计 D-7 / §7）**：模型评估结论的
	// 载荷核心是 contracts `model.ModelEvaluation`（M4 T1 冻结），生产者在**本仓**
	// `internal/modeleval`（预注册协议闸 → 计数 → 落证据）。本单只加宽词表与主体口径，
	// **不建第二张证据表**、不扩 EvidenceBundle v1 的 7 类。
	`ALTER TABLE run.run_evidence DROP CONSTRAINT IF EXISTS run_evidence_kind_check`,
	// 第一步：存量库若还带着更窄的词表，把它删掉（只在「不是最终词表」时动作，
	// 终态库零动作，避免每次启动都全表校验）。
	`DO $$
	DECLARE
		have TEXT;
	BEGIN
		SELECT pg_get_constraintdef(c.oid) INTO have
		FROM pg_constraint c
		WHERE c.conname = 'run_evidence_kind_vocab'
		  AND c.conrelid = 'run.run_evidence'::regclass;

		IF have IS NOT NULL
		   AND NOT (
				position('shadow_comparison' in have) > 0
				AND position('shadow_spec' in have) > 0
				AND position('''oos''' in have) > 0
				AND position('batch_event_diff' in have) > 0
				AND position('investment_validation' in have) > 0
				AND position('technical_validation' in have) > 0
				AND position('dual_run_diff' in have) > 0
				AND position('actual_vs_expected' in have) > 0
				AND position('revalidation_trigger' in have) > 0
				AND position('model_evaluation' in have) > 0
		   ) THEN
			-- 更窄的词表收不进新 kind，所以库里不可能存在「超出最终词表」的行，
			-- 换成更宽的一版不会因存量行而失败（这正是先前只 ADD 不换的盲区）。
			ALTER TABLE run.run_evidence DROP CONSTRAINT IF EXISTS run_evidence_kind_vocab;
		END IF;
	END $$`,
	// 第二步：约束缺位才 ADD（终态库与刚删过的存量库在这里各走一次）。
	`DO $$
	BEGIN
		IF NOT EXISTS (
			SELECT 1 FROM pg_constraint
			WHERE conname = 'run_evidence_kind_vocab'
			  AND conrelid = 'run.run_evidence'::regclass
		) THEN
			ALTER TABLE run.run_evidence ADD CONSTRAINT run_evidence_kind_vocab
				CHECK (kind IN ('replay','correlation','reuse','reuse_conflict','shadow','shadow_comparison','shadow_spec','oos','skill','batch_event_diff','investment_validation','technical_validation','dual_run_diff','actual_vs_expected','revalidation_trigger','model_evaluation'));
		END IF;
	END $$`,

	// ── 2026-12-01 证据表合并：主体两维（ADR 0005 的重开条件已销）━━━━━━━━━━━━━━
	//
	// 技能证据与回测证据落同一张表：主体由 `subject_kind` / `subject_id` 表达，
	// `run_id` 退化为「主体是 run 时的外键」。
	//
	// 旧行仍可读可查：回填把存量行补成 `subject_kind='run'`、`subject_id=run_id`，
	// 读面因此不需要分叉（`ListEvidence(run_id)` 与
	// `ListEvidenceBySubject('run', run_id)` 对旧行给出同一批结果）。
	//
	// 每条都是**守卫式**：迁移每次启动整体重放，不可重入的写法会让第二次启动失败。
	`DO $$
	BEGIN
		IF NOT EXISTS (
			SELECT 1 FROM information_schema.columns
			WHERE table_schema = 'run' AND table_name = 'run_evidence'
			  AND column_name = 'run_id' AND is_nullable = 'YES'
		) THEN
			ALTER TABLE run.run_evidence ALTER COLUMN run_id DROP NOT NULL;
		END IF;
	END $$`,
	`ALTER TABLE run.run_evidence ADD COLUMN IF NOT EXISTS subject_kind TEXT`,
	`ALTER TABLE run.run_evidence ADD COLUMN IF NOT EXISTS subject_id TEXT`,
	// 回填存量行：外层守卫让「已回填」的库直接返回；内层 WHERE 让并发/半途失败的
	// 重跑只补还没回填的行（两步都幂等，不留中间态）。
	`DO $$
	BEGIN
		IF NOT EXISTS (
			SELECT 1 FROM run.run_evidence WHERE subject_kind IS NULL AND run_id IS NOT NULL
		) THEN
			RETURN;
		END IF;
		UPDATE run.run_evidence
		   SET subject_kind = 'run', subject_id = run_id
		 WHERE subject_kind IS NULL AND run_id IS NOT NULL;
	END $$`,
	// 主体两列成对：只有类型没有主体（或反之）的行是半条证据，库侧也不收。
	`DO $$
	BEGIN
		IF NOT EXISTS (
			SELECT 1 FROM pg_constraint
			WHERE conname = 'run_evidence_subject_paired'
			  AND conrelid = 'run.run_evidence'::regclass
		) THEN
			ALTER TABLE run.run_evidence ADD CONSTRAINT run_evidence_subject_paired
				CHECK ((subject_kind IS NULL) = (subject_id IS NULL));
		END IF;
	END $$`,
	// 主体类型词表在库侧封闭：Go 侧校验不能代替库侧约束，否则手写库的记录会绕过门禁。
	//
	// **2026-12-08 补 `definition`（V3 M3b T10）**：五维快照的主体是**策略定义**
	// （`subject_kind='definition'`、`subject_id=definition_hash`），不是某条 backtest
	// run —— 快照按定义 + 周期查，塞进某个 run 会伪造出一条不相干的主体关系。
	// 与 kind 词表同一条存量库盲区（`IF NOT EXISTS` 会让老库永远停在两值版），
	// 所以先「读约束定义、缺值才删」，再由下一条守卫 ADD 成最终形态。
	`DO $$
	DECLARE
		have TEXT;
	BEGIN
		SELECT pg_get_constraintdef(c.oid) INTO have
		FROM pg_constraint c
		WHERE c.conname = 'run_evidence_subject_kind_known'
		  AND c.conrelid = 'run.run_evidence'::regclass;

		IF have IS NOT NULL AND position('''definition''' in have) = 0 THEN
			-- 更窄的词表收不进新主体类型，库里不可能有超出最终词表的行。
			ALTER TABLE run.run_evidence DROP CONSTRAINT IF EXISTS run_evidence_subject_kind_known;
		END IF;
	END $$`,
	`DO $$
	BEGIN
		IF NOT EXISTS (
			SELECT 1 FROM pg_constraint
			WHERE conname = 'run_evidence_subject_kind_known'
			  AND conrelid = 'run.run_evidence'::regclass
		) THEN
			ALTER TABLE run.run_evidence ADD CONSTRAINT run_evidence_subject_kind_known
				CHECK (subject_kind IS NULL OR subject_kind IN ('run','skill_job','definition'));
		END IF;
	END $$`,
	// 按主体查证据的驱动键（技能读面走这条；run 读面仍走 run_evidence_run_idx）。
	`CREATE INDEX IF NOT EXISTS run_evidence_subject_idx
		ON run.run_evidence (subject_kind, subject_id, created_at ASC)`,

	// 复用查询的驱动键：按 canonical RunSpec 的 hash 找「同一次求值」的历史结论。
	// 没有它，`run_artifacts` 的联表只能全表扫 backtest_jobs。
	`CREATE INDEX IF NOT EXISTS backtest_jobs_request_hash_idx
		ON run.backtest_jobs (request_hash)`,

	// 影子车道的点查：`Enqueue` 数影子深度、`List` 按保留优先级筛都走
	// `(priority, status)`。不建索引的话影子深度检查会退化成全表扫。
	`CREATE INDEX IF NOT EXISTS backtest_jobs_priority_status_idx
		ON run.backtest_jobs (priority, status)`,

	// ── 2026-12-01 技能宿主执行（I-V40.P3 第一切片）━━━━━━━━━━━━━━━━━━━━━━━
	//
	// 技能任务走**独立车道**：`run.backtest_jobs` 的 `request_json` 必须是
	// `contracts.BacktestRequest`（worker 按它执行），而技能请求是「技能身份 +
	// 锁定参数 + 对端回测请求体」三件东西；塞进那张表只能伪造一个 run 并绕过
	// Enqueue 的校验。故另开一张表，`JobQueue.Claim` 永远看不见这些行
	// （docs/adr/0005-skill-host-execution.md）。
	//
	// 行的形状即证据：`skill_name` / `skill_version`（执行了什么）、
	// `locked_params_raw` + `locked_params_hash`（什么口径，原字节可追）、
	// `submitted_by`（谁提交的）、`attempts`（几次尝试）、`status` /
	// `result_status` / `error_code` / `failure_kind`（终态与错误码）、
	// `core_run_id`（对端落在哪个 run）。
	//
	// `locked_params_raw` 是 TEXT 而不是 JSONB：原字节就是下发内容，JSONB 会规范化
	// 数字文本（`1e-05` 读回 `0.00001`），「原样下发」会当场失效——与
	// `backtest_jobs.request_canonical` 同一条实测教训。
	`CREATE TABLE IF NOT EXISTS run.skill_jobs (
		id                TEXT PRIMARY KEY,
		idempotency_key   TEXT,
		skill_name        TEXT NOT NULL,
		skill_version     TEXT NOT NULL,
		locked_params_raw TEXT NOT NULL,
		locked_params_hash CHAR(64) NOT NULL,
		request_json      JSONB NOT NULL,
		request_canonical TEXT NOT NULL,
		request_hash      CHAR(64) NOT NULL,
		submitted_by      TEXT NOT NULL,
		status            TEXT NOT NULL DEFAULT 'pending'
		                  CHECK (status IN ('pending','running','cancelling','completed','failed','cancelled')),
		result_status     TEXT
		                  CHECK (result_status IS NULL OR result_status IN ('completed','invalid','failed')),
		failure_kind      TEXT
		                  CHECK (failure_kind IS NULL OR failure_kind IN ('non_retryable','attempts_exhausted')),
		attempts          INT NOT NULL DEFAULT 0,
		max_attempts      INT NOT NULL DEFAULT 3,
		worker_id         TEXT,
		lease_until       TIMESTAMPTZ,
		core_run_id       TEXT,
		error_code        TEXT,
		error_message     TEXT,
		created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
		started_at        TIMESTAMPTZ,
		completed_at      TIMESTAMPTZ
	)`,
	`CREATE UNIQUE INDEX IF NOT EXISTS skill_jobs_idempotency_key_uidx
		ON run.skill_jobs (idempotency_key) WHERE idempotency_key IS NOT NULL`,
	// 领取顺序 created_at ASC → id ASC，与内存实现的排序逐键同形。
	`CREATE INDEX IF NOT EXISTS skill_jobs_claim_idx
		ON run.skill_jobs (created_at ASC, id ASC)
		WHERE status = 'pending'`,
	// 回收（租约过期）与运维读面按 (status, lease_until) 点查。
	`CREATE INDEX IF NOT EXISTS skill_jobs_status_idx
		ON run.skill_jobs (status, lease_until)`,

	// ── 2026-12-01 自动触发：触发来源 + 保留低优先级车道（ADR 0006）━━━━━━━━━━━━
	//
	// 调度触发的行落在 `priority = -1<<20`（与影子车道同一条先例），显式提交是 0。
	// 领取顺序 `priority DESC → created_at ASC → id ASC`：自动任务永远排在显式提交
	// 之后，重启 / 多副本读到的是行上的值，不是某个进程里的变量。
	//
	// 存量行由 DEFAULT 回填成 explicit / 0（`ADD COLUMN ... NOT NULL DEFAULT` 在
	// PG 11+ 只改元数据），所以旧行仍按主车道读、按主车道领。
	`ALTER TABLE run.skill_jobs ADD COLUMN IF NOT EXISTS trigger_kind TEXT NOT NULL DEFAULT 'explicit'`,
	`ALTER TABLE run.skill_jobs ADD COLUMN IF NOT EXISTS priority INT NOT NULL DEFAULT 0`,
	`DO $$
	BEGIN
		IF NOT EXISTS (
			SELECT 1 FROM pg_constraint
			WHERE conname = 'skill_jobs_trigger_kind_known'
			  AND conrelid = 'run.skill_jobs'::regclass
		) THEN
			ALTER TABLE run.skill_jobs ADD CONSTRAINT skill_jobs_trigger_kind_known
				CHECK (trigger_kind IN ('explicit','schedule'));
		END IF;
	END $$`,
	// 分车道领取索引。旧的 `skill_jobs_claim_idx (created_at, id)` 保留（不删可回退；
	// 规划器会选更贴 ORDER BY 的这条）。
	`CREATE INDEX IF NOT EXISTS skill_jobs_lane_claim_idx
		ON run.skill_jobs (priority DESC, created_at ASC, id ASC)
		WHERE status = 'pending'`,

	// ── 2026-12-01 父作业的测试窗锁（V-27.P3）━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
	//
	// 为什么落库、而不是只活在提交回执里：异步路径（父作业 → 子 run → 汇总）要能
	// **事后**回答「这份 walk-forward 报告锁没锁、锁的是哪一组折」。证据只存在于
	// 一次 HTTP 响应里，等于没有证据 —— 读的人拿不到，工具也复核不了。
	//
	// `test_window_lock` 存 core 回执里那把锁的**原字节**（本仓不解释、不复算
	// digest）；`oos_status` / `oos_valid` 是签发方写入的判据，同样原样搬运，本仓
	// 不自评。两者分开存而不是折成一个 JSON：判据要能按列查（「哪些父作业 locked
	// 但结果 invalid」是运维真会问的一句），锁本身是给人和工具复核的载荷。
	//
	// 存量行回填成 NULL / `unlocked` / false：batch 与历史 walkforward 都没有锁，
	// 这是事实，不是拿默认值凑数。
	`ALTER TABLE run.parent_jobs ADD COLUMN IF NOT EXISTS test_window_lock JSONB`,
	`ALTER TABLE run.parent_jobs ADD COLUMN IF NOT EXISTS oos_status TEXT NOT NULL DEFAULT 'unlocked'`,
	`ALTER TABLE run.parent_jobs ADD COLUMN IF NOT EXISTS oos_valid BOOLEAN NOT NULL DEFAULT false`,
	`DO $$
	BEGIN
		IF NOT EXISTS (
			SELECT 1 FROM pg_constraint
			WHERE conname = 'parent_jobs_oos_status_known'
			  AND conrelid = 'run.parent_jobs'::regclass
		) THEN
			ALTER TABLE run.parent_jobs ADD CONSTRAINT parent_jobs_oos_status_known
				CHECK (oos_status IN ('locked','unlocked'));
		END IF;
	END $$`,

	// ── 2026-12-01 父作业产出报告的指针（V-27.P3 读面）━━━━━━━━━━━━━━━━━━━━━━
	//
	// 指标是**读面产物**：唯一实现在 core（`walkforward.MetricsFor`），由
	// `POST /api/walkforward/metrics` 这类读面调用产出。所以父记录只存「报告在哪、
	// 是不是当初那一份」，不存指标内容 —— 存内容就是第二份口径。
	//
	// `report_hash` 用 TEXT 而不是 CHAR(64)：`plan_hash` 的 CHAR 语义要在读侧
	// TrimRight 补偿（见 rowToParent），新列不复制那个坑；长度由
	// queue.ValidateReportPointer 判（64 位小写 hex）。
	//
	// 两列成对的约束落到数据库：只写指针不写指纹（或反之）的行读出来就是
	// 「有个取不到 / 无法核对」的坐标，那不是可选字段，是半截证据。
	`ALTER TABLE run.parent_jobs ADD COLUMN IF NOT EXISTS report_ref TEXT`,
	`ALTER TABLE run.parent_jobs ADD COLUMN IF NOT EXISTS report_hash TEXT`,
	`DO $$
	BEGIN
		IF NOT EXISTS (
			SELECT 1 FROM pg_constraint
			WHERE conname = 'parent_jobs_report_pair'
			  AND conrelid = 'run.parent_jobs'::regclass
		) THEN
			ALTER TABLE run.parent_jobs ADD CONSTRAINT parent_jobs_report_pair
				CHECK ((report_ref IS NULL) = (report_hash IS NULL));
		END IF;
	END $$`,

	// ── 2026-12-06 V3.0 M0-01：协议化研究主账（三张表）━━━━━━━━━━━━━━━━━━━━━━━━━
	//
	// 纪律：**只插不改**。三张表上没有任何 UPDATE 端点；修订 = 新版本行，
	// 重试 = 同 trial_id 新 attempt（docs/design v3-0-m0 §4.1 / §5）。
	//
	// `canonical` 存 canonical 字节（设计 §3.2）：hash 可复核、跨仓可对拍；
	// 不存原文是因为「同一份口径两种编码」正是 hash 要挡的东西。
	//
	// `content_hash` 用 CHAR(64)（定长 hex）；读侧 TrimSpace 后比较，与既有
	// plan_hash 的读法同一条先例（列宽是存储事实，不是语义）。
	`CREATE TABLE IF NOT EXISTS run.research_specs (
		research_id  TEXT NOT NULL,
		version      TEXT NOT NULL,
		content_hash CHAR(64) NOT NULL,
		canonical    TEXT NOT NULL,
		owner        TEXT NOT NULL,
		created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
		PRIMARY KEY (research_id, version)
	)`,
	`CREATE UNIQUE INDEX IF NOT EXISTS research_specs_content_hash_uidx
		ON run.research_specs (content_hash)`,
	`CREATE TABLE IF NOT EXISTS run.research_protocols (
		protocol_id          TEXT NOT NULL,
		version              TEXT NOT NULL,
		content_hash         CHAR(64) NOT NULL,
		canonical            TEXT NOT NULL,
		registration_mode    TEXT NOT NULL,
		evidence_eligibility TEXT NOT NULL,
		frozen_at            TIMESTAMPTZ NOT NULL,
		PRIMARY KEY (protocol_id, version)
	)`,
	`CREATE UNIQUE INDEX IF NOT EXISTS research_protocols_content_hash_uidx
		ON run.research_protocols (content_hash)`,
	`CREATE TABLE IF NOT EXISTS run.research_trials (
		protocol_hash    CHAR(64) NOT NULL,
		protocol_id      TEXT NOT NULL,
		protocol_version TEXT NOT NULL,
		trial_id         TEXT NOT NULL,
		attempt          INT NOT NULL,
		parent_job_id    TEXT,
			run_id           TEXT,
		agent_run_id     TEXT,
		status           TEXT NOT NULL,
		reason           TEXT,
		idempotency_key  TEXT,
		created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
		PRIMARY KEY (protocol_hash, trial_id, attempt)
	)`,
	// 幂等键唯一：同键重复 replay ⇒ 读回既有 attempt，不增加计数（设计 §5.2 第 4 条）。
	`CREATE UNIQUE INDEX IF NOT EXISTS research_trials_idempotency_key_uidx
		ON run.research_trials (idempotency_key)
		WHERE idempotency_key IS NOT NULL`,
	`CREATE INDEX IF NOT EXISTS research_trials_protocol_idx
		ON run.research_trials (protocol_hash, created_at ASC, trial_id ASC, attempt ASC)`,
	`DO $$
	BEGIN
		IF NOT EXISTS (
			SELECT 1 FROM pg_constraint
			WHERE conname = 'research_trials_attempt_positive'
			  AND conrelid = 'run.research_trials'::regclass
		) THEN
			ALTER TABLE run.research_trials ADD CONSTRAINT research_trials_attempt_positive
				CHECK (attempt >= 1);
		END IF;
	END $$`,
	`DO $$
	BEGIN
		IF NOT EXISTS (
			SELECT 1 FROM pg_constraint
			WHERE conname = 'research_trials_status_known'
			  AND conrelid = 'run.research_trials'::regclass
		) THEN
			ALTER TABLE run.research_trials ADD CONSTRAINT research_trials_status_known
				CHECK (status IN ('registered','submitted','passed','failed','inconclusive','environment_failed','uncovered'));
		END IF;
	END $$`,
	`DO $$
	BEGIN
		IF NOT EXISTS (
			SELECT 1 FROM pg_constraint
			WHERE conname = 'research_protocols_mode_known'
			  AND conrelid = 'run.research_protocols'::regclass
		) THEN
			ALTER TABLE run.research_protocols ADD CONSTRAINT research_protocols_mode_known
				CHECK (registration_mode IN ('retrospective_replay')
				  AND evidence_eligibility IN ('research_only'));
		END IF;
	END $$`,

	// ── 2026-12-07 V3.0 M1 T6：trial 行的策略定义身份 ────────────────────────
	//
	// **可空**：M0 遗留行没有策略定义身份（NULL = 这次试验没有 definition_hash）。
	// **不回填、不给 DEFAULT** —— 回填会把历史伪造成「已绑定」；新行由 replay 写入
	// 请求自带的 definition_hash（本仓只记账，不重算：算法归 strategy）。
	//
	// 列宽 CHAR(64) 与 content_hash 同先例，读侧 TrimSpace 后比较（列宽是存储事实，
	// 不是语义）。
	`ALTER TABLE run.research_trials ADD COLUMN IF NOT EXISTS definition_hash CHAR(64)`,
	// 读面按定义身份查「哪些 trial 用了这份策略定义」；NULL 行不建索引。
	`CREATE INDEX IF NOT EXISTS research_trials_definition_idx
		ON run.research_trials (definition_hash) WHERE definition_hash IS NOT NULL`,

	// ── 2026-12-07 V3.0 M2 T3：策略晋级账本 + 双重复核声明（两张表）━━━━━━━━━━━━
	//
	// 纪律（设计 v3-0-m2-implementation-design §2 C-1 / §6）：**只追加**。两张表上
	// 没有任何 UPDATE / DELETE；回退也是一条新迁移行，不是把旧行改掉。
	//
	// **不建第二本账**：`evidence_id` / `evidence_hash` 一律来自 T2 的
	// EvidenceBundle（contracts evidence 包派生），本仓不复算第二套指纹；
	// `transition_hash` 用 contracts `promotion.Transition.ContentHash`（域标签
	// `tellurion.promotion.transition/v1`），`review_id` 用 contracts
	// `review.ComputeReviewID`（`tellurion.review.attestation_id/v1`）——本仓只记账。
	//
	// **当前态派生不物化**：没有 status 列、没有 latest 列；当前阶段 =
	// `definition_hash` 下 `id` 最大那一行的 `to_stage`（无行 = `draft`）。
	// 回填 = 伪造历史，永不做。
	//
	// `ladder_version` 逐行落库（固定 `promotion-ladder/v1`）：换阶梯 = 新版本号 +
	// 新账本行，历史行的语义永远由它自己那一行携带（contracts promotion.LadderVersion）。
	`CREATE TABLE IF NOT EXISTS run.strategy_promotions (
		id              BIGSERIAL PRIMARY KEY,
		definition_hash CHAR(64) NOT NULL,
		ladder_version  TEXT NOT NULL,
		from_stage      TEXT NOT NULL,
		to_stage        TEXT NOT NULL,
		actor           TEXT NOT NULL,
		reason          TEXT NOT NULL,
		evidence_id     CHAR(32) NOT NULL,
		evidence_hash   CHAR(64) NOT NULL,
		evidence_refs   JSONB NOT NULL DEFAULT '[]'::jsonb,
		transition_hash CHAR(64) NOT NULL UNIQUE,
		decided_at      TIMESTAMPTZ NOT NULL,
		created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
	)`,
	// 守卫补列：本表在 T3 施工窗口内曾以「无 created_at」版本落过测试库
	// （迁移只前滚、CREATE IF NOT EXISTS 不会补列），守卫式 ALTER 让两类库收敛。
	`ALTER TABLE run.strategy_promotions
		ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ NOT NULL DEFAULT now()`,
	`CREATE INDEX IF NOT EXISTS strategy_promotions_definition_idx
		ON run.strategy_promotions (definition_hash, id DESC)`,
	`DO $$
	BEGIN
		IF NOT EXISTS (
			SELECT 1 FROM pg_constraint
			WHERE conname = 'strategy_promotions_stage_known'
			  AND conrelid = 'run.strategy_promotions'::regclass
		) THEN
			ALTER TABLE run.strategy_promotions ADD CONSTRAINT strategy_promotions_stage_known
				CHECK (from_stage IN ('draft','research_ready','event_validated','independently_challenged','shadow','forward_paper','champion_candidate','frozen_champion')
				  AND to_stage IN ('draft','research_ready','event_validated','independently_challenged','shadow','forward_paper','champion_candidate','frozen_champion'));
		END IF;
	END $$`,

	// 复核声明账本：`review_id` 是内容派生身份（32 hex，contracts review 包），主键
	// 即幂等键——同 review_id 重复提交由实现按载荷比对折成幂等 / 冲突。
	// `id` 只承担「追加顺序」（最新声明 = 每链 id 最大行，旧行保留不覆盖）。
	// 角色分离（C-4：同一 reviewer 不得占两个身份）由服务层判定；库侧只封闭词表。
	// 有限期例外（`domain.SignOff` 口径）落独立列留痕：破例必须有 reason + 到期时刻，
	// 过期即拒——留痕让审计能回答「当时为什么允许同人」。
	`CREATE TABLE IF NOT EXISTS run.promotion_reviews (
		id                    BIGSERIAL PRIMARY KEY,
		review_id             CHAR(32) NOT NULL UNIQUE,
		chain                 TEXT NOT NULL CHECK (chain IN ('investment','technical')),
		definition_hash       CHAR(64) NOT NULL,
		evidence_id           CHAR(32) NOT NULL,
		reviewer              TEXT NOT NULL,
		role                  TEXT NOT NULL CHECK (role IN ('reviewer','approver')),
		decision              TEXT NOT NULL CHECK (decision IN ('approved','rejected','challenged','incomplete')),
		reason                TEXT,
		report_ref            TEXT,
		report_hash           CHAR(64),
		challenge_refs        JSONB NOT NULL DEFAULT '[]'::jsonb,
		exception_reason      TEXT,
		exception_expires_at  TIMESTAMPTZ,
		decided_at            TIMESTAMPTZ NOT NULL,
		created_at            TIMESTAMPTZ NOT NULL DEFAULT now()
	)`,
	`CREATE INDEX IF NOT EXISTS promotion_reviews_definition_idx
		ON run.promotion_reviews (definition_hash, chain, role, id DESC)`,

	// ── 2026-12-07 V3.0 M2 T7：ForwardPaper 控制面（两张表）━━━━━━━━━━━━━━━━━━━
	//
	// 纪律（设计 v3-0-m2-implementation-design §2 C-5 / §3.4 / §6）：**控制面归
	// orchestration，日循环 runner 本体归 core（T8）**。本仓只记 spec 与逐日行，
	// 不重算任何策略指标——停止条件评估只消费 runner 上报的 metrics。
	//
	// `forward_paper_specs`：spec 一经 registered 不可改（改 = 新 paper_id）；
	// `spec_hash` 由 contracts `forwardpaper.Spec.ComputeSpecHash` 派生（唯一索引
	// 兜「同指纹不同 paper_id」冲突），`paper_id` 主键兜「同 id 不同载荷」冲突。
	// `state` 是**物化的**五态（与晋级账本的「派生不物化」相反：FP 是运行态，
	// 不是审计流水），迁移 registered→running→(stop)→stopped→completed/aborted
	// 由服务层 CAS 判定。
	//
	// `state_reason`（施工单列清单之外的**唯一追加列**，2026-12-07 T7）：终态 /
	// 中止必须留下「谁、为什么」——Abort 的 reason 必填却无处可落就是审计谎言；
	// 停止条件触发时点名 kind+threshold+实测值。可空，registered 行为 NULL。
	`CREATE TABLE IF NOT EXISTS run.forward_paper_specs (
		paper_id        TEXT PRIMARY KEY,
		definition_hash CHAR(64) NOT NULL,
		protocol_ref    TEXT NOT NULL,
		account_id      TEXT NOT NULL,
		universe_ref    TEXT NOT NULL,
		start_date      DATE NOT NULL,
		end_date        DATE NOT NULL,
		calendar_ref    TEXT NOT NULL,
		cost_model_ref  TEXT NOT NULL,
		risk_policy_ref TEXT NOT NULL,
		baseline_ref    TEXT NOT NULL,
		stop_conditions JSONB NOT NULL,
		registered_by   TEXT NOT NULL,
		registered_at   TIMESTAMPTZ NOT NULL,
		spec_hash       CHAR(64) NOT NULL UNIQUE,
		state           TEXT NOT NULL DEFAULT 'registered'
		                CHECK (state IN ('registered','running','stopped','completed','aborted')),
		state_reason    TEXT
	)`,
	// 晋级门禁按定义身份查 FP spec（→forward_paper / →champion_candidate 的准入判据）。
	`CREATE INDEX IF NOT EXISTS forward_paper_specs_definition_idx
		ON run.forward_paper_specs (definition_hash, registered_at DESC)`,

	// `forward_paper_runs`：逐日一行，`(paper_id, trading_day)` 主键 = 幂等键
	// （同日重复 RunDay 读回既有行，不追加、不重跑）。行只追加式 upsert：
	// 已有行永不覆盖。`metrics` 是 runner 上报的原始数值（停止条件评估的唯一
	// 消费来源，本仓不重算）；与影子车道彻底分开——不读也不写影子面。
	`CREATE TABLE IF NOT EXISTS run.forward_paper_runs (
		paper_id      TEXT NOT NULL REFERENCES run.forward_paper_specs (paper_id),
		trading_day   DATE NOT NULL,
		state         TEXT NOT NULL
		              CHECK (state IN ('registered','running','stopped','completed','aborted')),
		run_id        TEXT,
		decision_id   TEXT,
		filled        INT NOT NULL DEFAULT 0,
		error_code    TEXT,
		error_message TEXT,
		metrics       JSONB,
		created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
		PRIMARY KEY (paper_id, trading_day)
	)`,

	// ── 2026-12-08 V3.0 M3a T2：双跑控制面（三张表）━━━━━━━━━━━━━━━━━━━━━━━━━━━━
	//
	// 设计：`tellurion-docs:docs/design/v3-0-m3-implementation-design.md` §3 D-1 / D-2 /
	// D-7、§4.1 字段级契约、§7 存储与 owner、§8.1 状态机、§8.2 切换准入。
	//
	// 纪律（三条，缺一即越界）：
	//   1. **不做第二本账、不重算指标**：spec / 日账两链 / 结论全部是调用方（core T3）
	//      上报的载荷，本仓只落账与判状态；身份（`spec_hash` / `day_hash` /
	//      `switch_hash`）由 contracts `dualrun` 派生（域标签见设计 §5），本仓不复算
	//      第二套指纹。
	//   2. **单一权威**：切换前旧链（当前权威 `frozen_champion` / ForwardPaper）唯一
	//      权威；候选链只产对照证据，**不自动替换**。`run.authority_switches` 是一条
	//      人类裁决记录，不是状态机——没有任何 `to`/触发条件列。
	//   3. **只追加**：`dual_run_specs` 的 spec 字段一经 registered 不可改（改 = 新
	//      `dual_run_id`）；`dual_run_days` 同 `(dual_run_id, trading_day)` 幂等读回、
	//      已有行永不覆盖；`authority_switches` 没有任何 UPDATE / DELETE 代码路径。
	//
	// **施工单列清单之外的追加列**（与 M2 T7 的 `forward_paper_specs.state` 同一条
	// 先例）：`state` / `state_reason` 是**物化的运行态**，不是审计流水——§8.1 的
	// 状态机（registered → running → completed / stopped / aborted）必须能被读面直接
	// 回答，且 stopped / aborted 的原因必须落库（只活在进程日志里的原因不是证据）。
	// spec 内容本身仍只追加：状态列之外没有任何列被回写。
	//
	// `spec_json` 用 JSONB 只作查询面：**读路径不复算 `spec_hash`**，指纹以列为准。
	// 这与 `backtest_jobs.request_canonical` 的教训并不矛盾——那边要复算，所以另存
	// 字节锚点；这边契约在写入时已校验过指纹，读面只回放调用方给的 hash。
	`CREATE TABLE IF NOT EXISTS run.dual_run_specs (
		dual_run_id   CHAR(32) PRIMARY KEY,
		spec_json     JSONB NOT NULL,
		spec_hash     CHAR(64) NOT NULL UNIQUE,
		registered_by TEXT NOT NULL,
		registered_at TIMESTAMPTZ NOT NULL,
		state         TEXT NOT NULL DEFAULT 'registered'
		              CHECK (state IN ('registered','running','completed','stopped','aborted')),
		state_reason  TEXT,
		created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
	)`,

	// 日账：一行 = 一个交易日两条链各自的当日事实 + 当日差异结论。
	//
	// 两链分列（`candidate_json` / `authority_json`）而不是合成一列：读面要能
	// **只**回权威链（候选链输出必须自带 `authority=candidate` 标注，见设计 D-1），
	// 合成一列会让「取出候选链」变成解析动作，而解析动作在读面里就是越界的机会。
	//
	// `day_hash` 由 `dualrun.DailyRecord.ComputeHash` 派生（域标签
	// `tellurion.dualrun.daily/v1`）。读面同样不复算它：JSONB 会规范化数字文本
	// （`1e-05` 读回 `0.00001`），拿读回的 JSONB 复算 hash 会把同一行判成两行。
	//
	// 主键即幂等键：同日重复上报读回既有行（`ON CONFLICT DO NOTHING` + 读回），
	// 不追加、不覆盖——当日那两行是当时的观测，不是可刷新的缓存。
	`CREATE TABLE IF NOT EXISTS run.dual_run_days (
		dual_run_id    CHAR(32) NOT NULL REFERENCES run.dual_run_specs (dual_run_id),
		trading_day    DATE NOT NULL,
		candidate_json JSONB NOT NULL,
		authority_json JSONB NOT NULL,
		diff_json      JSONB NOT NULL,
		day_hash       CHAR(64) NOT NULL,
		created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
		PRIMARY KEY (dual_run_id, trading_day)
	)`,

	// 权威切换：append-only 的单行事实（§4.1 AuthoritySwitch / §8.2）。
	//
	// 三条准入判据在库侧也封闭一次（Go 侧校验不能代替库侧约束，否则手写库的记录
	// 会绕过门禁）：
	//   - `from <> to`：原地不动不是一次切换；
	//   - `rollback_to = from_freeze_id`：回退锚点只能是旧链的冻结点（落到别的冻结上
	//     等于把旧链换掉，那不是回退）；
	//   - `approver` 不得是 `agent:` 身份：agent 只能提出 / 挑战，不得批准。
	//
	// 「双跑必须 completed 且结论为 consistent / inconsistent_attributed」「from 必须
	// 是当前权威」「to 必须是候选」是**状态相关**的判据，落在服务层（§8.2），库侧
	// 表达不了「此刻的权威是谁」。
	`CREATE TABLE IF NOT EXISTS run.authority_switches (
		switch_id             CHAR(32) PRIMARY KEY,
		from_definition_hash  CHAR(64) NOT NULL,
		to_definition_hash    CHAR(64) NOT NULL,
		from_freeze_id        CHAR(32) NOT NULL,
		dual_run_id           CHAR(32) NOT NULL REFERENCES run.dual_run_specs (dual_run_id),
		diff_ref              TEXT NOT NULL,
		diff_hash             CHAR(64) NOT NULL,
		candidate_evidence_id CHAR(32) NOT NULL,
		approver              TEXT NOT NULL,
		decided_at            TIMESTAMPTZ NOT NULL,
		rollback_to           CHAR(32) NOT NULL,
		reason                TEXT NOT NULL,
		switch_hash           CHAR(64) NOT NULL UNIQUE,
		created_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
		CHECK (from_definition_hash <> to_definition_hash),
		CHECK (rollback_to = from_freeze_id),
		CHECK (approver NOT LIKE 'agent:%')
	)`,
	// 按定义身份查「这份定义的权威是谁换进来的 / 谁被换掉」（审计与读面的驱动键）。
	`CREATE INDEX IF NOT EXISTS authority_switches_definition_idx
		ON run.authority_switches (from_definition_hash, decided_at DESC, switch_id DESC)`,
	// 按双跑查切换记录（「这轮双跑是否已经产生过裁决」）。
	`CREATE INDEX IF NOT EXISTS authority_switches_dual_run_idx
		ON run.authority_switches (dual_run_id, created_at ASC, switch_id ASC)`,
}

// Migrations 返回 DDL 的副本：调用方只能按序执行，不能改切片的元素。
func Migrations() []string {
	out := make([]string, len(migrations))
	copy(out, migrations)
	return out
}
