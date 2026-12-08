package pgstore_test

// 模型评估证据的 PG 腿（V3 M4 T3）：真库往返、计数只增、词表真的收
// `model_evaluation`。ORCHESTRATION_TEST_DSN 未设则 skip（台账如实记「未执行」，
// 不用假 PASS 顶替）。

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	cmodel "github.com/ruoxizhnya/tellurion-contracts/model"

	"tellurion-orchestration/internal/modeleval"
	"tellurion-orchestration/internal/queue"
	"tellurion-orchestration/internal/research"
)

const pgEvalDefinition = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"

func TestPGModelEvaluationEvidenceAndTrialCounting(t *testing.T) {
	store := newStore(t)
	ctx := context.Background()
	rs := store.Research()

	// 预注册协议（复用既有研究主账，不建第二本账）。
	spec := pgSpec(t)
	if _, err := rs.SaveSpec(ctx, research.StoredSpec{
		ResearchID: spec.ResearchID, Version: spec.Version, ContentHash: spec.ContentHash,
		Canonical: string(research.ResearchSpecCanonical(spec)), Spec: spec, CreatedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatalf("save spec: %v", err)
	}
	protocol := pgProtocol(t, spec)
	if _, err := rs.SaveProtocol(ctx, research.StoredProtocol{
		ProtocolID: protocol.ProtocolID, Version: protocol.Version, ContentHash: protocol.ContentHash,
		Canonical: string(research.ResearchProtocolCanonical(protocol)), Protocol: protocol,
		FrozenAt: time.Now().UTC(),
	}); err != nil {
		t.Fatalf("save protocol: %v", err)
	}

	// 词表真的收了新 kind（库侧词表是最后一道门，手写库的记录也要被管）。
	var kindDef string
	if err := store.Pool().QueryRow(ctx, `SELECT pg_get_constraintdef(oid) FROM pg_constraint
		WHERE conname = 'run_evidence_kind_vocab' AND conrelid = 'run.run_evidence'::regclass`).Scan(&kindDef); err != nil {
		t.Fatalf("read kind vocabulary: %v", err)
	}
	if !strings.Contains(kindDef, "'model_evaluation'") {
		t.Fatalf("kind 词表缺 model_evaluation：%s", kindDef)
	}

	service := modeleval.New(modeleval.Deps{Research: rs, Evidence: store.Evidence()})
	increment := 0.0421
	request := modeleval.Request{
		ArtifactHash:       strings.Repeat("d", 64),
		ProtocolID:         protocol.ProtocolID,
		ProtocolVersion:    protocol.Version,
		BaselineRef:        "core://runs/baseline-1",
		DefinitionHash:     pgEvalDefinition,
		OOSMetrics:         []cmodel.OOSMetric{{Name: "avg_test_sharpe", Value: 1.2}},
		NetOfCostIncrement: &increment,
		Verdict:            cmodel.VerdictPassed,
		Reason:             "扣费后增量为正",
	}

	for attempt := 1; attempt <= 2; attempt++ {
		res, err := service.Evaluate(ctx, request)
		if err != nil {
			t.Fatalf("Evaluate #%d: %v", attempt, err)
		}
		if res.Trial.Attempt != attempt {
			t.Fatalf("attempt = %d, want %d", res.Trial.Attempt, attempt)
		}
	}

	// 证据落既有表：kind / 主体 / 载荷都可读回。
	rows, err := store.Evidence().ListEvidenceBySubject(ctx, queue.SubjectKindDefinition, pgEvalDefinition)
	if err != nil {
		t.Fatalf("list evidence: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("evidence rows = %d, want 2", len(rows))
	}
	for _, row := range rows {
		if row.Kind != queue.EvidenceKindModelEvaluation || row.RunID != "" {
			t.Fatalf("evidence row = %+v, want kind=model_evaluation without run_id", row)
		}
		if _, err := cmodel.ParseModelEvaluation(row.Payload); err != nil {
			t.Fatalf("payload does not round-trip through the strict parser: %v", err)
		}
	}
	// 计数落在既有 research_trials 上（不建第二本账）。
	var trials int
	if err := store.Pool().QueryRow(ctx, `SELECT count(*) FROM run.research_trials
		WHERE protocol_hash = $1 AND definition_hash = $2`,
		protocol.ContentHash, pgEvalDefinition).Scan(&trials); err != nil {
		t.Fatalf("count trials: %v", err)
	}
	if trials != 2 {
		t.Fatalf("trial rows = %d, want 2", trials)
	}

	// 预算（pgProtocol 的 MaxTrials=2）耗尽后拒，且库里的计数与证据都不再增长。
	if _, err := service.Evaluate(ctx, request); !errors.Is(err, modeleval.ErrTrialBudgetExhausted) {
		t.Fatalf("third Evaluate error = %v, want ErrTrialBudgetExhausted", err)
	}
	if count, err := rs.CountAttempts(ctx, protocol.ContentHash); err != nil || count != 2 {
		t.Fatalf("CountAttempts = %d / %v after rejection, want 2 / nil（计数只能增，不能归零）", count, err)
	}
	rows, err = store.Evidence().ListEvidenceBySubject(ctx, queue.SubjectKindDefinition, pgEvalDefinition)
	if err != nil {
		t.Fatalf("list evidence after rejection: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("evidence rows = %d after rejection, want 2", len(rows))
	}
}
