package pgstore_test

// 再验证触发证据的 PG 腿（V3 M3c T13）：真库往返、幂等、词表与主体约束真的收
// `revalidation_trigger` / `definition`，并且**存量库**（旧词表）能被迁移升到最终词表。
// ORCHESTRATION_TEST_DSN 未设则 skip（台账如实记「未执行」，不用假 PASS 顶替）。

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/ruoxizhnya/tellurion-contracts/lifecycle"

	"tellurion-orchestration/internal/queue"
	"tellurion-orchestration/internal/revalidation"
)

const pgRevalidationDefinition = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"

const pgRevalidationObservedAt = "2026-12-08T09:00:00Z"

// pgRevalidationSource 是 SourceReader 的桩（八类 not_fired、坐标可寻址）。
type pgRevalidationSource struct{ calls int }

func (s *pgRevalidationSource) Observe(_ context.Context, target revalidation.Target) (revalidation.Response, error) {
	s.calls++
	kinds := []lifecycle.TriggerKind{
		lifecycle.TriggerSnapshotChanged,
		lifecycle.TriggerLabelChanged,
		lifecycle.TriggerDefinitionChanged,
		lifecycle.TriggerExecutionSemanticsChanged,
		lifecycle.TriggerDriftDetected,
		lifecycle.TriggerCostCapacityInvalid,
		lifecycle.TriggerDependencyUpgraded,
		lifecycle.TriggerDormantRestart,
	}
	sources := make([]revalidation.Source, 0, len(kinds))
	for _, kind := range kinds {
		sources = append(sources, revalidation.Source{
			Kind:      string(kind),
			State:     string(lifecycle.TriggerNotFired),
			SourceRef: "report://core/revalidation/" + string(kind),
		})
	}
	return revalidation.Response{
		DefinitionHash: target.DefinitionHash,
		ObservedAt:     pgRevalidationObservedAt,
		Sources:        sources,
	}, nil
}

func TestRevalidationTriggerEvidenceAndVocabularyUpgrade(t *testing.T) {
	store := newStore(t)
	ctx := context.Background()
	pool := store.Pool()

	// ── 存量库盲区：把 kind 约束换回**旧词表**（不含 revalidation_trigger）────────
	// 迁移每启动整体重放；只 ADD 不换会让旧库永远停在窄词表（V-25.P2 的实测事故）。
	if _, err := pool.Exec(ctx, `ALTER TABLE run.run_evidence DROP CONSTRAINT IF EXISTS run_evidence_kind_vocab`); err != nil {
		t.Fatalf("drop kind vocabulary: %v", err)
	}
	const legacyVocab = `ALTER TABLE run.run_evidence ADD CONSTRAINT run_evidence_kind_vocab
		CHECK (kind IN ('replay','correlation','reuse','reuse_conflict','shadow','shadow_comparison','shadow_spec','oos','skill','batch_event_diff','investment_validation','technical_validation','dual_run_diff','actual_vs_expected'))`
	if _, err := pool.Exec(ctx, legacyVocab); err != nil {
		t.Fatalf("install legacy vocabulary: %v", err)
	}

	payload := pgRevalidationPayload(t)
	if _, err := store.Evidence().SaveEvidence(ctx, &queue.EvidenceRecord{
		Kind:        queue.EvidenceKindRevalidationTrigger,
		SubjectKind: queue.SubjectKindDefinition,
		SubjectID:   pgRevalidationDefinition,
		Payload:     payload,
	}); err == nil {
		t.Fatal("旧词表不该收 revalidation_trigger（存库应被 CHECK 拒绝）")
	}

	// ── 迁移重放把它升到最终词表；连跑两遍证明幂等 ─────────────────────────────
	for i := 0; i < 2; i++ {
		if err := store.Migrate(ctx); err != nil {
			t.Fatalf("migration replay %d: %v", i+1, err)
		}
	}
	var kindDef, subjectDef string
	if err := pool.QueryRow(ctx, `SELECT pg_get_constraintdef(oid) FROM pg_constraint
		WHERE conname = 'run_evidence_kind_vocab' AND conrelid = 'run.run_evidence'::regclass`).Scan(&kindDef); err != nil {
		t.Fatalf("read kind vocabulary: %v", err)
	}
	if !strings.Contains(kindDef, "'revalidation_trigger'") {
		t.Fatalf("kind 词表缺 revalidation_trigger：%s", kindDef)
	}
	if err := pool.QueryRow(ctx, `SELECT pg_get_constraintdef(oid) FROM pg_constraint
		WHERE conname = 'run_evidence_subject_kind_known' AND conrelid = 'run.run_evidence'::regclass`).Scan(&subjectDef); err != nil {
		t.Fatalf("read subject vocabulary: %v", err)
	}
	if !strings.Contains(subjectDef, "'definition'") {
		t.Fatalf("subject_kind 词表缺 definition：%s", subjectDef)
	}

	// ── 走一遍评估器：八条入账、重复只读回、按主体可读 ──────────────────────────
	source := &pgRevalidationSource{}
	service := revalidation.New(revalidation.Deps{Source: source, Evidence: store.Evidence()})
	target := revalidation.Target{DefinitionHash: pgRevalidationDefinition, ObservedAt: pgRevalidationObservedAt}

	first, err := service.Evaluate(ctx, target)
	if err != nil {
		t.Fatalf("first Evaluate: %v", err)
	}
	if len(first.Triggers) != 8 {
		t.Fatalf("first triggers = %d, want 8", len(first.Triggers))
	}
	for i, trigger := range first.Triggers {
		if !trigger.Created || trigger.EvidenceID == "" {
			t.Fatalf("first.Triggers[%d] = %+v, want created with an evidence id", i, trigger)
		}
	}

	second, err := service.Evaluate(ctx, target)
	if err != nil {
		t.Fatalf("repeat Evaluate: %v", err)
	}
	if source.calls != 1 {
		t.Fatalf("core called %d times, want 1（固定 observed_at 命中幂等读回）", source.calls)
	}
	for i := range second.Triggers {
		if second.Triggers[i].Created || second.Triggers[i].EvidenceID != first.Triggers[i].EvidenceID {
			t.Fatalf("second.Triggers[%d] = %+v, want created=false with id %q",
				i, second.Triggers[i], first.Triggers[i].EvidenceID)
		}
	}

	var rows int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM run.run_evidence
		WHERE kind = 'revalidation_trigger' AND subject_kind = 'definition' AND subject_id = $1`,
		pgRevalidationDefinition).Scan(&rows); err != nil {
		t.Fatalf("count evidence rows: %v", err)
	}
	if rows != 8 {
		t.Fatalf("evidence rows = %d, want 8（重复评估不得写第二行）", rows)
	}

	records, err := store.Evidence().ListEvidenceBySubject(ctx, queue.SubjectKindDefinition, pgRevalidationDefinition)
	if err != nil {
		t.Fatalf("list evidence: %v", err)
	}
	if len(records) != 8 {
		t.Fatalf("ListEvidenceBySubject = %d rows, want 8", len(records))
	}
	for i, record := range records {
		if record.RunID != "" {
			t.Fatalf("records[%d].run_id = %q, want empty（触发主体是策略定义）", i, record.RunID)
		}
		var trigger lifecycle.Trigger
		if err := json.Unmarshal(record.Payload, &trigger); err != nil {
			t.Fatalf("records[%d] payload: %v", i, err)
		}
		if err := trigger.Validate(); err != nil {
			t.Fatalf("records[%d] 触发不过契约校验：%v", i, err)
		}
		if trigger.DefinitionHash != pgRevalidationDefinition {
			t.Fatalf("records[%d].definition_hash = %q, want %q", i, trigger.DefinitionHash, pgRevalidationDefinition)
		}
	}

	read, err := service.List(ctx, pgRevalidationDefinition)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(read.Triggers) != 8 {
		t.Fatalf("List = %d rows, want 8", len(read.Triggers))
	}
}

// pgRevalidationPayload 造一条合法的 trigger 载荷（含派生指纹）。
func pgRevalidationPayload(t *testing.T) json.RawMessage {
	t.Helper()
	trigger := lifecycle.Trigger{
		TriggerID:      strings.Repeat("b", 32),
		DefinitionHash: pgRevalidationDefinition,
		Kind:           lifecycle.TriggerSnapshotChanged,
		State:          lifecycle.TriggerNotFired,
		SourceRef:      "report://core/revalidation/snapshot_changed",
		ObservedAt:     pgRevalidationObservedAt,
	}
	hash, err := trigger.ComputeHash()
	if err != nil {
		t.Fatalf("compute trigger hash: %v", err)
	}
	trigger.TriggerHash = hash
	raw, err := json.Marshal(trigger)
	if err != nil {
		t.Fatalf("encode trigger: %v", err)
	}
	return raw
}
