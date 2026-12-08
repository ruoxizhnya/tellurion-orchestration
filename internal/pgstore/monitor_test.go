package pgstore_test

// 五维监控证据的 PG 腿（V3 M3b T10）：真库往返、幂等只一行、词表与主体约束真的收
// `actual_vs_expected` / `definition`。ORCHESTRATION_TEST_DSN 未设则 skip
// （台账如实记「未执行」，不用假 PASS 顶替）。

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	cdualrun "github.com/ruoxizhnya/tellurion-contracts/dualrun"
	cfp "github.com/ruoxizhnya/tellurion-contracts/forwardpaper"
	cmonitor "github.com/ruoxizhnya/tellurion-contracts/monitor"

	"tellurion-orchestration/internal/monitor"
	"tellurion-orchestration/internal/queue"
)

const pgMonitorDefinition = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"

func pgMonitorSpec(t *testing.T) cfp.Spec {
	t.Helper()
	spec := cfp.Spec{
		PaperID:        "paper-monitor-pg",
		DefinitionHash: pgMonitorDefinition,
		ProtocolRef:    "research://protocols/momentum/v1",
		AccountID:      "acct-paper-pg",
		UniverseRef:    "universe://csi300",
		StartDate:      "2026-11-01",
		EndDate:        "2026-12-31",
		CalendarRef:    "calendar://cn-a",
		CostModelRef:   "cost://default",
		RiskPolicyRef:  "risk://default",
		BaselineRef:    "core://runs/baseline-1",
		StopConditions: []cfp.StopCondition{{Kind: cfp.StopMaxDrawdown, Threshold: 0.2}},
		RegisteredBy:   "carol.director",
		RegisteredAt:   "2026-11-01T00:00:00Z",
	}
	hash, err := spec.ComputeSpecHash()
	if err != nil {
		t.Fatalf("spec hash: %v", err)
	}
	spec.SpecHash = hash
	return spec
}

func pgMonitorTolerance(t *testing.T) cdualrun.Tolerance {
	t.Helper()
	tolerance := cdualrun.Tolerance{
		ToleranceID: "tol-monitor-pg",
		Version:     cdualrun.ToleranceVersion,
		Items: []cdualrun.ToleranceItem{
			{Dimension: cdualrun.DimensionExposure, Metric: "position_count", AbsTolerance: 1, RelTolerance: 0.1, MinSamples: 5},
			{Dimension: cdualrun.DimensionFills, Metric: "fill_count", AbsTolerance: 1, RelTolerance: 0.1, MinSamples: 5},
			{Dimension: cdualrun.DimensionReturns, Metric: "equity_ratio", AbsTolerance: 0.01, RelTolerance: 0.05, MinSamples: 5},
			{Dimension: cdualrun.DimensionRisk, Metric: "max_drawdown", AbsTolerance: 0.01, RelTolerance: 0.05, MinSamples: 5},
			{Dimension: cdualrun.DimensionStability, Metric: "data_gap_days", AbsTolerance: 1, RelTolerance: 0.1, MinSamples: 5},
		},
	}
	hash, err := tolerance.ComputeContentHash()
	if err != nil {
		t.Fatalf("tolerance hash: %v", err)
	}
	tolerance.ContentHash = hash
	return tolerance
}

// pgMonitorSnapshot 组装一份合法快照（五维全 absent ⇒ coverage=incomplete）。
func pgMonitorSnapshot(t *testing.T, definition, start, end string) []byte {
	t.Helper()
	names := []string{"exposure", "fills", "returns", "risk", "stability"}
	dimensions := make([]cmonitor.Dimension, 0, len(names))
	for _, name := range names {
		dimensions = append(dimensions, cmonitor.Dimension{
			Name:    name,
			Status:  cmonitor.DimensionAbsent,
			Metrics: []cmonitor.MetricPair{},
			Reason:  "本期两侧都没有该维的取值",
		})
	}
	snapshot := cmonitor.ActualVsExpected{
		DefinitionHash: definition,
		PeriodStart:    start,
		PeriodEnd:      end,
		Dimensions:     dimensions,
		Coverage:       cmonitor.CoverageIncomplete,
		Unresolved:     []string{},
	}
	id, err := snapshot.ComputeSnapshotID()
	if err != nil {
		t.Fatalf("snapshot id: %v", err)
	}
	snapshot.SnapshotID = id
	contentHash, err := snapshot.ComputeContentHash()
	if err != nil {
		t.Fatalf("snapshot content hash: %v", err)
	}
	snapshot.ContentHash = contentHash
	raw, err := json.Marshal(snapshot)
	if err != nil {
		t.Fatalf("encode snapshot: %v", err)
	}
	return raw
}

type pgMonitorReporter struct {
	body  []byte
	calls int
}

func (r *pgMonitorReporter) Report(context.Context, monitor.Target) ([]byte, error) {
	r.calls++
	return r.body, nil
}

func TestMonitorEvidencePersistsOncePerPeriod(t *testing.T) {
	store := newStore(t)
	ctx := context.Background()

	// 词表与主体约束真的收了新值（M3b 反转了「尚未入词表」的断言）。
	pool := store.Pool()
	var kindDef, subjectDef string
	if err := pool.QueryRow(ctx, `SELECT pg_get_constraintdef(oid) FROM pg_constraint
		WHERE conname = 'run_evidence_kind_vocab' AND conrelid = 'run.run_evidence'::regclass`).Scan(&kindDef); err != nil {
		t.Fatalf("read kind vocabulary: %v", err)
	}
	if !strings.Contains(kindDef, "'actual_vs_expected'") {
		t.Fatalf("kind 词表缺 actual_vs_expected：%s", kindDef)
	}
	if err := pool.QueryRow(ctx, `SELECT pg_get_constraintdef(oid) FROM pg_constraint
		WHERE conname = 'run_evidence_subject_kind_known' AND conrelid = 'run.run_evidence'::regclass`).Scan(&subjectDef); err != nil {
		t.Fatalf("read subject vocabulary: %v", err)
	}
	if !strings.Contains(subjectDef, "'definition'") {
		t.Fatalf("subject_kind 词表缺 definition：%s", subjectDef)
	}

	reporter := &pgMonitorReporter{body: pgMonitorSnapshot(t, pgMonitorDefinition, "2026-12-01", "2026-12-05")}
	service := monitor.New(monitor.Deps{Reporter: reporter, Evidence: store.Evidence()})
	target := monitor.Target{
		Spec:        pgMonitorSpec(t),
		Tolerance:   pgMonitorTolerance(t),
		PeriodStart: "2026-12-01",
		PeriodEnd:   "2026-12-05",
	}

	first, err := service.Report(ctx, target)
	if err != nil {
		t.Fatalf("first Report: %v", err)
	}
	if !first.Created || first.EvidenceID == "" {
		t.Fatalf("first Report = %+v, want created with an evidence id", first)
	}

	second, err := service.Report(ctx, target)
	if err != nil {
		t.Fatalf("repeat Report: %v", err)
	}
	if second.Created || second.EvidenceID != first.EvidenceID {
		t.Fatalf("repeat Report = %+v, want created=false with the same evidence id %q", second, first.EvidenceID)
	}
	if reporter.calls != 1 {
		t.Fatalf("core called %d times, want 1", reporter.calls)
	}

	// 库里真的只有一行，而且能被读面按 (definition, period) 读回。
	var rows int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM run.run_evidence
		WHERE kind = 'actual_vs_expected' AND subject_kind = 'definition' AND subject_id = $1`,
		pgMonitorDefinition).Scan(&rows); err != nil {
		t.Fatalf("count evidence rows: %v", err)
	}
	if rows != 1 {
		t.Fatalf("evidence rows = %d, want 1（重复 Report 不得写第二行）", rows)
	}
	records, err := store.Evidence().ListEvidenceBySubject(ctx, queue.SubjectKindDefinition, pgMonitorDefinition)
	if err != nil {
		t.Fatalf("list evidence: %v", err)
	}
	if len(records) != 1 || records[0].EvidenceID != first.EvidenceID {
		t.Fatalf("ListEvidenceBySubject = %+v, want exactly the reported row", records)
	}
	if records[0].RunID != "" {
		t.Fatalf("definition-subject evidence must not carry run_id, got %q", records[0].RunID)
	}
	read, err := service.Lookup(ctx, pgMonitorDefinition, "2026-12-01", "2026-12-05")
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	if read.Evidence.ContentHash != first.Evidence.ContentHash {
		t.Fatalf("read-back content_hash = %q, want %q", read.Evidence.ContentHash, first.Evidence.ContentHash)
	}
}
