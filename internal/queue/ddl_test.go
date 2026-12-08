package queue

import (
	"strings"
	"testing"
)

func TestMigrationsCoverAllRunTables(t *testing.T) {
	stmts := Migrations()
	if len(stmts) == 0 {
		t.Fatal("no migration statements")
	}
	if !strings.HasPrefix(strings.TrimSpace(stmts[0]), "CREATE SCHEMA IF NOT EXISTS run") {
		t.Fatalf("first statement must create the run schema, got %q", stmts[0])
	}

	// 十九张表（docs/db-schema.md §1；research_specs / research_protocols /
	// research_trials 是 V3 M0-01 协议主账新增，strategy_promotions /
	// promotion_reviews 是 V3 M2 T3 晋级账本新增，forward_paper_specs /
	// forward_paper_runs 是 V3 M2 T7 FP 控制面新增，dual_run_specs /
	// dual_run_days / authority_switches 是 V3 M3a T2 双跑控制面新增）：少一张就是
	// 没落地，多一张要走 ADR。
	want := []string{
		"run.backtest_jobs",
		"run.run_artifacts",
		"run.batch_runs",
		"run.walk_forward_reports",
		"run.worker_registry",
		"run.parent_jobs",
		"run.run_evidence",
		"run.evidence_attempts",
		"run.skill_jobs",
		"run.research_specs",
		"run.research_protocols",
		"run.research_trials",
		"run.strategy_promotions",
		"run.promotion_reviews",
		"run.forward_paper_specs",
		"run.forward_paper_runs",
		"run.dual_run_specs",
		"run.dual_run_days",
		"run.authority_switches",
	}
	joined := strings.Join(stmts, "\n")
	for _, table := range want {
		if !strings.Contains(joined, "CREATE TABLE IF NOT EXISTS "+table) {
			t.Fatalf("missing DDL for %s", table)
		}
	}
	if n := strings.Count(joined, "CREATE TABLE IF NOT EXISTS"); n != len(want) {
		t.Fatalf("DDL declares %d tables, want %d", n, len(want))
	}

	// 每条都必须可重入（空库一次跑完 + 重复启动不报错）。
	//
	// 两种合法写法：
	//   - 自带 `IF NOT EXISTS` / `DROP … IF EXISTS`（本身可重入）；
	//   - `ALTER TABLE … ADD CONSTRAINT`，但**仅当**紧邻上一条是同名的
	//     `DROP CONSTRAINT IF EXISTS`（PG 不支持 ADD CONSTRAINT IF NOT EXISTS，
	//     改 CHECK 词表只能靠「先删后加」这一对；单看 ADD 那一条它确实不可重入，
	//     所以这里按「成对」判，而不是放行所有 ALTER）。
	for i, s := range stmts {
		normalized := strings.Join(strings.Fields(s), " ")
		if strings.Contains(normalized, "IF NOT EXISTS") || strings.Contains(normalized, "DROP CONSTRAINT IF EXISTS") {
			continue
		}
		if strings.HasPrefix(normalized, "ALTER TABLE ") && strings.Contains(normalized, " ADD CONSTRAINT ") && i > 0 {
			if strings.Contains(normalizedOf(stmts[i-1]), "DROP CONSTRAINT IF EXISTS") {
				continue
			}
		}
		t.Fatalf("statement is not re-runnable: %s", s)
	}
	// 创建索引的语句也必须带 IF NOT EXISTS（上面已覆盖，这里单列判据防误改）。
	// 断言到 `ON <table>` 为止：只比索引前缀时，`…_idx_LEG3` 这类改名会假绿。
	normalized := normalizedOf(joined)
	if !strings.Contains(normalized, "CREATE UNIQUE INDEX IF NOT EXISTS backtest_jobs_idempotency_key_uidx ON run.backtest_jobs") {
		t.Fatal("idempotency key unique index is missing")
	}
	// 裁-13：子 run 关系是一列 + 索引，不是父表里的 request_json。
	if !strings.Contains(normalized, "ALTER TABLE run.backtest_jobs ADD COLUMN IF NOT EXISTS parent_job_id") {
		t.Fatal("backtest_jobs.parent_job_id column is missing")
	}
	if !strings.Contains(normalized, "CREATE INDEX IF NOT EXISTS backtest_jobs_parent_idx ON run.backtest_jobs") {
		t.Fatal("backtest_jobs.parent_job_id index is missing")
	}
	// X5b：计划身份唯一——同计划（换键也算）只能有一个父记录。
	if !strings.Contains(normalized, "CREATE UNIQUE INDEX IF NOT EXISTS parent_jobs_plan_hash_uidx ON run.parent_jobs") {
		t.Fatal("parent_jobs.plan_hash unique index is missing")
	}
	// v2 门禁证据：只追加 + 主体外键 + 原文与 hash 同生共死。
	if !strings.Contains(normalized, "run.run_evidence") {
		t.Fatal("run.run_evidence table is missing")
	}
	if !strings.Contains(normalized, "CHECK ((response_text IS NULL) = (response_hash IS NULL))") {
		t.Fatal("run_evidence must keep response_text and response_hash together")
	}
	if !strings.Contains(normalized, "CREATE INDEX IF NOT EXISTS run_evidence_run_idx ON run.run_evidence") {
		t.Fatal("run_evidence run_id index is missing")
	}
	// P1C 失败尝试：只追加 + 主体外键 + 只有 failed 一种结局。
	if !strings.Contains(normalized, "CREATE TABLE IF NOT EXISTS run.evidence_attempts") {
		t.Fatal("run.evidence_attempts table is missing")
	}
	if !strings.Contains(normalized, "status TEXT NOT NULL CHECK (status IN ('failed'))") {
		t.Fatal("evidence_attempts must only allow the failed status")
	}
	if !strings.Contains(normalized, "CREATE INDEX IF NOT EXISTS evidence_attempts_run_idx ON run.evidence_attempts") {
		t.Fatal("evidence_attempts run_id index is missing")
	}
	// I-V24.P6 / I-V25.P4 / ADR 0005 / V-25.P2 / V3 M2 T2 / V3 M3a T2 / V3 M3b T10 /
	// V3 M3c T13 / V3 M4 T3：证据词表要在**库侧**放行 reuse / reuse_conflict / shadow /
	// shadow_comparison / shadow_spec / oos / skill / batch_event_diff /
	// investment_validation / technical_validation / dual_run_diff / actual_vs_expected /
	// revalidation_trigger / model_evaluation（Go 侧校验不能代替库侧约束，否则手写库的
	// 记录会绕过门禁）。
	if !strings.Contains(normalized, "CHECK (kind IN ('replay','correlation','reuse','reuse_conflict','shadow','shadow_comparison','shadow_spec','oos','skill','batch_event_diff','investment_validation','technical_validation','dual_run_diff','actual_vs_expected','revalidation_trigger','model_evaluation'))") {
		t.Fatal("run_evidence kind allowlist must include reuse / reuse_conflict / shadow / shadow_comparison / shadow_spec / oos / skill / batch_event_diff / investment_validation / technical_validation / dual_run_diff / actual_vs_expected / revalidation_trigger / model_evaluation")
	}
	// 词表只能有**最终形态**这一版：迁移每启动重放一遍，若还留着更窄的中间态
	// （比如只到 reuse、或只到 shadow 的那一版），库里已有更宽的 kind 行时重放会在
	// ADD CONSTRAINT 上报 `is violated by some row`，服务起不来。老名字只许出现在
	// DROP IF EXISTS 里；新名字（run_evidence_kind_vocab）只许 ADD 一次。
	if n := strings.Count(normalized, "ADD CONSTRAINT run_evidence_kind_vocab"); n != 1 {
		t.Fatalf("run_evidence kind CHECK is added %d times, want exactly 1 (narrower intermediate vocabularies break replay)", n)
	}
	if n := strings.Count(normalized, "ADD CONSTRAINT run_evidence_kind_check"); n != 0 {
		t.Fatalf("legacy run_evidence_kind_check is ADDed %d times, want 0 (only DROP IF EXISTS may mention it)", n)
	}
	// 存量库升级（2026-12-01 补 shadow_comparison / shadow_spec / oos）：守卫不能只是
	// 「约束存在就跳过」——那样 6 值版的库永远不会被换成 9 值版，新 kind 永远写不进来
	// （真库上 TestPGShadowLane 就是这么红的）。必须读约束定义、缺值才换。
	if !strings.Contains(normalized, "pg_get_constraintdef") {
		t.Fatal("kind vocabulary upgrade must inspect the existing constraint definition (existence-only guard leaves older databases on the narrower vocabulary)")
	}
	if n := strings.Count(normalized, "DROP CONSTRAINT IF EXISTS run_evidence_kind_vocab"); n != 1 {
		t.Fatalf("kind vocabulary replacement must drop the constraint with IF EXISTS exactly once, got %d", n)
	}
	// 跳过条件必须点名新增值（M0 补 shadow_comparison/shadow_spec/oos，M2 T2 补三份报告类）：
	// 只查其中一两个会让「补一半」的库继续静默留在旧词表。
	for _, kind := range []string{"shadow_comparison", "shadow_spec", "''oos''", "batch_event_diff", "investment_validation", "technical_validation", "dual_run_diff", "actual_vs_expected", "revalidation_trigger", "model_evaluation"} {
		if !strings.Contains(normalized, "position('"+kind+"' in have)") {
			t.Fatalf("vocabulary upgrade guard must test %q in the existing constraint definition", kind)
		}
	}
	// 证据表合并（ADR 0005 重开条件已销）：主体两维 + run_id 可空 + 回填 + 成对约束。
	if !strings.Contains(normalized, "ALTER TABLE run.run_evidence ALTER COLUMN run_id DROP NOT NULL") {
		t.Fatal("run_evidence.run_id must become nullable (skill evidence has no backtest run)")
	}
	if !strings.Contains(normalized, "ALTER TABLE run.run_evidence ADD COLUMN IF NOT EXISTS subject_kind TEXT") {
		t.Fatal("run_evidence.subject_kind column is missing")
	}
	if !strings.Contains(normalized, "ALTER TABLE run.run_evidence ADD COLUMN IF NOT EXISTS subject_id TEXT") {
		t.Fatal("run_evidence.subject_id column is missing")
	}
	if !strings.Contains(normalized, "SET subject_kind = 'run', subject_id = run_id") {
		t.Fatal("existing run_evidence rows must be backfilled to subject_kind='run'")
	}
	if !strings.Contains(normalized, "ADD CONSTRAINT run_evidence_subject_paired CHECK ((subject_kind IS NULL) = (subject_id IS NULL))") {
		t.Fatal("run_evidence subject columns must be constrained as a pair")
	}
	if !strings.Contains(normalized, "ADD CONSTRAINT run_evidence_subject_kind_known CHECK (subject_kind IS NULL OR subject_kind IN ('run','skill_job','definition'))") {
		t.Fatal("run_evidence subject_kind allowlist is missing (library-side vocabulary)")
	}
	// 存量库升级（2026-12-08 补 definition）：与 kind 词表同一条盲区——只 ADD 不换会
	// 让两值版的库永远写不进 definition 主体。守卫必须先读约束定义、缺值才删。
	if !strings.Contains(normalized, "position('''definition''' in have) = 0") {
		t.Fatal("subject_kind vocabulary upgrade must inspect the existing constraint definition")
	}
	if n := strings.Count(normalized, "DROP CONSTRAINT IF EXISTS run_evidence_subject_kind_known"); n != 1 {
		t.Fatalf("subject_kind vocabulary replacement must drop the constraint with IF EXISTS exactly once, got %d", n)
	}
	if !strings.Contains(normalized, "CREATE INDEX IF NOT EXISTS run_evidence_subject_idx ON run.run_evidence") {
		t.Fatal("run_evidence subject index is missing")
	}
	// 复用查询的驱动键：按 request_hash 找同一次求值的历史结论。
	if !strings.Contains(normalized, "CREATE INDEX IF NOT EXISTS backtest_jobs_request_hash_idx ON run.backtest_jobs") {
		t.Fatal("backtest_jobs.request_hash index is missing")
	}
	// 影子车道的点查键（深度检查 + 优先级过滤）。
	if !strings.Contains(normalized, "CREATE INDEX IF NOT EXISTS backtest_jobs_priority_status_idx ON run.backtest_jobs") {
		t.Fatal("backtest_jobs (priority, status) index is missing")
	}
	// I-V40.P3 技能车道：锁定参数必须落在 TEXT 列上。JSONB 会规范化数字文本
	// （`0.00030` 读回 `0.0003`），「原字节下发」会当场失效。
	if !strings.Contains(normalized, "locked_params_raw TEXT NOT NULL") {
		t.Fatal("skill_jobs.locked_params_raw must be TEXT (JSONB normalizes numbers and breaks verbatim dispatch)")
	}
	if !strings.Contains(normalized, "CREATE INDEX IF NOT EXISTS skill_jobs_claim_idx ON run.skill_jobs") {
		t.Fatal("skill_jobs claim index is missing")
	}
	if !strings.Contains(normalized, "CREATE UNIQUE INDEX IF NOT EXISTS skill_jobs_idempotency_key_uidx ON run.skill_jobs") {
		t.Fatal("skill_jobs idempotency key unique index is missing")
	}
	// ADR 0006 自动触发：触发来源 + 保留低优先级车道必须落在行上（不是进程内变量）。
	if !strings.Contains(normalized, "ALTER TABLE run.skill_jobs ADD COLUMN IF NOT EXISTS trigger_kind TEXT NOT NULL DEFAULT 'explicit'") {
		t.Fatal("skill_jobs.trigger_kind column is missing (auto-triggered lane must be stored on the row)")
	}
	if !strings.Contains(normalized, "ALTER TABLE run.skill_jobs ADD COLUMN IF NOT EXISTS priority INT NOT NULL DEFAULT 0") {
		t.Fatal("skill_jobs.priority column is missing (reserved low-priority lane must be stored on the row)")
	}
	if !strings.Contains(normalized, "ADD CONSTRAINT skill_jobs_trigger_kind_known CHECK (trigger_kind IN ('explicit','schedule'))") {
		t.Fatal("skill_jobs trigger_kind allowlist is missing")
	}
	// V3 M1 T6：trial 行的策略定义身份是**可空追加列**（M0 遗留为 NULL，不回填、
	// 无 DEFAULT），并按非 NULL 值建部分索引。（判据只看这一条 ALTER 语句：
	// M2 T3 的晋级账本表按 definition_hash 分账，那些列必须是 NOT NULL，
	// 全文 Contains 会误伤。）
	trialDefStmt := ""
	for _, s := range stmts {
		if strings.Contains(normalizedOf(s), "ALTER TABLE run.research_trials ADD COLUMN IF NOT EXISTS definition_hash") {
			trialDefStmt = normalizedOf(s)
		}
	}
	if trialDefStmt == "" {
		t.Fatal("research_trials.definition_hash column is missing")
	}
	if strings.Contains(trialDefStmt, "NOT NULL") || strings.Contains(trialDefStmt, "DEFAULT") {
		t.Fatal("definition_hash must stay nullable with no DEFAULT（回填 / 默认值会把 M0 历史伪造成已绑定）")
	}
	if !strings.Contains(normalized, "CREATE INDEX IF NOT EXISTS research_trials_definition_idx ON run.research_trials") {
		t.Fatal("research_trials definition index is missing")
	}
	// V3 M3a T2 双跑控制面：三张表的主键 / 幂等键 / 库侧准入判据。判据只钉「这条
	// 约束真的落在库里」，不钉列序（列序改了不影响语义，钉死只会妨碍前滚）。
	if !strings.Contains(normalized, "CREATE TABLE IF NOT EXISTS run.dual_run_specs ( dual_run_id CHAR(32) PRIMARY KEY, spec_json JSONB NOT NULL, spec_hash CHAR(64) NOT NULL UNIQUE") {
		t.Fatal("dual_run_specs must be append-only keyed by dual_run_id with a unique spec_hash")
	}
	if !strings.Contains(normalized, "state TEXT NOT NULL DEFAULT 'registered' CHECK (state IN ('registered','running','completed','stopped','aborted'))") {
		t.Fatal("dual_run_specs materialized state vocabulary is missing (registered/running/completed/stopped/aborted)")
	}
	if !strings.Contains(normalized, "PRIMARY KEY (dual_run_id, trading_day)") {
		t.Fatal("dual_run_days must key on (dual_run_id, trading_day) — that key is the same-day idempotency")
	}
	if !strings.Contains(normalized, "candidate_json JSONB NOT NULL") || !strings.Contains(normalized, "authority_json JSONB NOT NULL") {
		t.Fatal("dual_run_days must keep the two chains in separate columns (authority read must not parse candidate out)")
	}
	if !strings.Contains(normalized, "CHECK (from_definition_hash <> to_definition_hash)") {
		t.Fatal("authority_switches must forbid a no-op switch")
	}
	if !strings.Contains(normalized, "CHECK (rollback_to = from_freeze_id)") {
		t.Fatal("authority_switches rollback anchor must be the old chain's freeze id")
	}
	if !strings.Contains(normalized, "CHECK (approver NOT LIKE 'agent:%')") {
		t.Fatal("authority_switches must refuse agent identities as approver at the library side too")
	}
	if !strings.Contains(normalized, "switch_hash CHAR(64) NOT NULL UNIQUE") {
		t.Fatal("authority_switches switch_hash unique is missing (same switch recorded twice must collide)")
	}
}

// normalizedOf 把一段 SQL 的空白折成单空格，便于子串断言（DDL 里有换行与缩进）。
func normalizedOf(s string) string { return strings.Join(strings.Fields(s), " ") }

func TestMigrationsReturnsCopy(t *testing.T) {
	first := Migrations()
	first[0] = "DROP SCHEMA run CASCADE"

	second := Migrations()
	if second[0] == "DROP SCHEMA run CASCADE" {
		t.Fatal("Migrations must return a copy; caller mutated the source slice")
	}
}
