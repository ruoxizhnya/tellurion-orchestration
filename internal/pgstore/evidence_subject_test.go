package pgstore_test

// 证据表合并的 PG 腿（ADR 0005 的重开条件销账）：
//   - 技能证据与回测证据同表同语义，按主体分别查得回、字段不串；
//   - 迁移可重放：库里已有的「只认 run_id」旧行在重放时被回填，仍可读可查；
//   - 主体两维与 kind 词表在**库侧**封闭（绕过 port 直接 INSERT 也必须被挡住）。

import (
	"encoding/json"
	"strings"
	"testing"

	"tellurion-orchestration/internal/pgstore"
	"tellurion-orchestration/internal/queue"
)

// pgSkillEvidencePayload 造一份合法的技能证据 payload（七项齐全）。
func pgSkillEvidencePayload(t *testing.T, rawParams, hash string) json.RawMessage {
	t.Helper()
	payload := map[string]any{
		"skill_name":         "grid-search",
		"skill_version":      "1.2.0",
		"locked_params_raw":  rawParams,
		"locked_params_hash": hash,
		"submitted_by":       "svc-core",
		"attempts":           0,
		"max_attempts":       3,
		"status":             string(queue.RunCompleted),
		"result_status":      string(queue.ResultCompleted),
		"failure_kind":       "",
		"error_code":         "",
		"core_run_id":        "core-run-7",
	}
	out, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal skill payload: %v", err)
	}
	return out
}

func TestPGEvidence_SubjectMergeAndLegacyBackfill(t *testing.T) {
	store := newStore(t)
	ctx := t.Context()
	evidence := store.Evidence()
	runID := pgEvidenceRun(t, ctx, store, "k-subject-run")

	// 旧写法：只给 run_id ⇒ 主体归一成 run，且 subject_id 回填成 run_id。
	saved, err := evidence.SaveEvidence(ctx, &queue.EvidenceRecord{
		Kind:     queue.EvidenceKindCorrelation,
		RunID:    runID,
		Payload:  pgCorrelationPayload(runID),
		Response: json.RawMessage(`{"method_version":"pearson-v2"}`),
	})
	if err != nil {
		t.Fatalf("save old-style evidence: %v", err)
	}
	if saved.SubjectKind != queue.SubjectKindRun || saved.SubjectID != runID {
		t.Fatalf("normalized subject = %q/%q, want run/%s", saved.SubjectKind, saved.SubjectID, runID)
	}

	// 模拟迁移前落库的存量行（subject 两列为 NULL），再**重放**整轮迁移：
	// 回填必须把它补成 subject_kind='run' / subject_id=run_id，且重放本身不报错。
	if _, err := store.Pool().Exec(ctx, `INSERT INTO run.run_evidence
		(evidence_id, kind, run_id, payload_json, payload_canonical, payload_hash)
		VALUES ($1, 'replay', $2, '{}'::jsonb, '{}', $3)`,
		"legacy-row", runID, strings.Repeat("0", 64)); err != nil {
		t.Fatalf("insert pre-migration row: %v", err)
	}
	if err := store.Migrate(ctx); err != nil {
		t.Fatalf("replaying migrations must not fail on existing rows: %v", err)
	}

	runRows, err := evidence.ListEvidenceBySubject(ctx, queue.SubjectKindRun, runID)
	if err != nil {
		t.Fatalf("list run subject: %v", err)
	}
	if len(runRows) != 2 {
		t.Fatalf("run subject rows = %d, want 2 (legacy row must still be readable)", len(runRows))
	}
	for _, row := range runRows {
		if row.SubjectKind != queue.SubjectKindRun || row.SubjectID != runID || row.RunID != runID {
			t.Fatalf("backfilled row = %+v, want subject run/%s", row, runID)
		}
	}

	rawParams := `{"fill_timing":"next_open","slippage_rate":0.00030,"commission_rate":0.0001}`
	_, wantHash, err := queue.CanonicalWithHash([]byte(rawParams))
	if err != nil {
		t.Fatalf("hash locked params: %v", err)
	}
	skills := store.SkillJobs(pgstore.Options{})
	job, _, err := skills.EnqueueSkill(ctx, queue.SkillJobInput{
		IdempotencyKey: "k-subject-skill",
		SkillName:      "grid-search",
		SkillVersion:   "1.2.0",
		LockedParams:   []byte(rawParams),
		Request:        []byte(`{"strategy_id":"s-1"}`),
		SubmittedBy:    "svc-core",
	})
	if err != nil {
		t.Fatalf("enqueue skill: %v", err)
	}
	if _, err := evidence.SaveEvidence(ctx, &queue.EvidenceRecord{
		Kind:        queue.EvidenceKindSkill,
		SubjectKind: queue.SubjectKindSkillJob,
		SubjectID:   job.ID,
		Payload:     pgSkillEvidencePayload(t, rawParams, wantHash),
	}); err != nil {
		t.Fatalf("save skill evidence: %v", err)
	}

	// 同一查询（按主体）分别取回：技能行不回进 run 的账，字段不串。
	skillRows, err := evidence.ListEvidenceBySubject(ctx, queue.SubjectKindSkillJob, job.ID)
	if err != nil {
		t.Fatalf("list skill subject: %v", err)
	}
	if len(skillRows) != 1 {
		t.Fatalf("skill subject rows = %d, want 1", len(skillRows))
	}
	skillRow := skillRows[0]
	if skillRow.Kind != queue.EvidenceKindSkill || skillRow.SubjectID != job.ID || skillRow.RunID != "" {
		t.Fatalf("skill evidence fields crossed: %+v", skillRow)
	}
	var payload struct {
		LockedParamsRaw  string `json:"locked_params_raw"`
		LockedParamsHash string `json:"locked_params_hash"`
		CoreRunID        string `json:"core_run_id"`
	}
	if err := json.Unmarshal(skillRow.Payload, &payload); err != nil {
		t.Fatalf("decode skill payload: %v", err)
	}
	if payload.LockedParamsRaw != rawParams || payload.LockedParamsHash != wantHash || payload.CoreRunID != "core-run-7" {
		t.Fatalf("skill payload = %+v, want verbatim params + hash + core run", payload)
	}

	legacyRead, err := evidence.ListEvidence(ctx, runID)
	if err != nil {
		t.Fatalf("legacy list: %v", err)
	}
	if len(legacyRead) != 2 {
		t.Fatalf("legacy ListEvidence(run_id) = %d rows, want 2 (skill row must not leak in)", len(legacyRead))
	}
	for _, row := range legacyRead {
		if row.Kind == queue.EvidenceKindSkill {
			t.Fatalf("skill evidence leaked into the run read face: %+v", row)
		}
	}
}

// TestPGEvidence_SubjectConstraintsInDatabase 钉住「Go 侧校验不能代替库侧约束」：
// 绕过 port 直接 INSERT，半对主体与未知主体类型都必须被库挡住；技能 kind 在词表里。
func TestPGEvidence_SubjectConstraintsInDatabase(t *testing.T) {
	store := newStore(t)
	ctx := t.Context()
	runID := pgEvidenceRun(t, ctx, store, "k-subject-ddl")

	insert := func(id, kind, runID, subjectKind, subjectID string) error {
		_, err := store.Pool().Exec(ctx, `INSERT INTO run.run_evidence
			(evidence_id, kind, run_id, subject_kind, subject_id, payload_json, payload_canonical, payload_hash)
			VALUES ($1, $2, NULLIF($3, ''), NULLIF($4, ''), NULLIF($5, ''), '{}'::jsonb, '{}', $6)`,
			id, kind, runID, subjectKind, subjectID, strings.Repeat("0", 64))
		return err
	}

	// 只有 subject_kind 没有 subject_id：半条证据，库侧不收。
	if err := insert("half-pair", "replay", runID, "run", ""); err == nil {
		t.Fatal("half subject pair must be rejected by run_evidence_subject_paired")
	} else if !strings.Contains(err.Error(), "run_evidence_subject_paired") {
		t.Fatalf("half pair err = %v, want run_evidence_subject_paired", err)
	}

	// 未知主体类型：词表封闭。
	if err := insert("unknown-subject", "replay", "", "batch", "batch-1"); err == nil {
		t.Fatal("unknown subject_kind must be rejected by run_evidence_subject_kind_known")
	} else if !strings.Contains(err.Error(), "run_evidence_subject_kind_known") {
		t.Fatalf("unknown subject err = %v, want run_evidence_subject_kind_known", err)
	}

	// 最终词表：kind=skill + 技能主体（run_id 为空）必须放行。
	if err := insert("skill-row", "skill", "", "skill_job", "job-1"); err != nil {
		t.Fatalf("skill evidence must be accepted by the final vocabulary: %v", err)
	}
}
