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

	// ── 2026-12-01 v2 证据词表：复用 + 影子（I-V24.P6 / I-V25.P4）━━━━━━━━━━━
	//
	// 一次扩到现在全部的词表：`reuse`（命中既有结论）、`reuse_conflict`（同身份
	// 多指纹的冲突留证）、`shadow`（影子对照坐标）。
	//
	// **只有这一对**（先是 `reuse` 版再补一对 `shadow` 版是错的）：本仓迁移没有
	// 版本表、每次启动**整体重放**（docs/db-schema.md §4），所以任何一版较窄的
	// CHECK 都会在「库里已有更宽词表写进来的行」时把后续启动全部卡死——实测：
	// 先跑过 `shadow` 版之后，重放 `reuse` 版那一条会在 ADD CONSTRAINT 上
	// 报 `is violated by some row`，服务再也起不来。词表只能往**最终形态**加，
	// 不能留中间态。
	`ALTER TABLE run.run_evidence DROP CONSTRAINT IF EXISTS run_evidence_kind_check`,
	`ALTER TABLE run.run_evidence ADD CONSTRAINT run_evidence_kind_check
		CHECK (kind IN ('replay','correlation','reuse','reuse_conflict','shadow'))`,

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
}

// Migrations 返回 DDL 的副本：调用方只能按序执行，不能改切片的元素。
func Migrations() []string {
	out := make([]string, len(migrations))
	copy(out, migrations)
	return out
}
