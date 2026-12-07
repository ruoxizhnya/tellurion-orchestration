package queue

// B1（2026-12-01）· 报告类证据入账判据。
//
// 钉住：
//  1. shadow_comparison 的完成标志/指标条数/可寻址坐标缺一项即拒（不许只存 ref 字符串）；
//  2. oos 的 completed=false / 折数或隔离带非正一律拒（半成品不能冒充结论）；
//  3. 幂等：同 kind 同载荷重复投递不产生第二行；
//  4. 其它 kind 不许从这个口子写（replay / shadow 有各自的专用路径）。
//
// B2 起载荷类型来自 `tellurion-contracts/evidence`：本文件同时证明入账口**用的就是**
// 契约里的那份校验（键名或阈值只改契约一处，这里的拒绝理由跟着变）。

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/ruoxizhnya/tellurion-contracts/evidence"
)

func validShadowComparisonRecord() evidence.ShadowComparisonPayload {
	return evidence.ShadowComparisonPayload{
		CandidateRunID:       "run-candidate",
		BaselineRunID:        "run-baseline",
		BaselineRunSpecHash:  "sha256:baseline",
		ShadowSpecHash:       "sha256:shadow-spec",
		CandidateVersionHash: "sha256:candidate-version",
		BaselineVersionHash:  "sha256:baseline-version",
		ReportRef:            "analytics://shadow-reports/reg-1",
		ReportHash:           strings.Repeat("a", 64),
		Basis:                evidence.BasisOutOfSample,
		Complete:             true,
		MetricsTotal:         5,
		MetricsFailed:        1,
	}
}

func validOOSRecord() evidence.OOSPayload {
	return evidence.OOSPayload{
		CandidateRunID:       "run-candidate",
		CandidateVersionHash: "sha256:candidate-version",
		Basis:                evidence.BasisOutOfSample,
		ReportRef:            "core://walkforward/report-1",
		ReportHash:           strings.Repeat("b", 64),
		Completed:            true,
		Passed:               false,
		Windows:              8,
		IsolationGapDays:     8,
		TrainDays:            250,
		TestDays:             60,
		StepDays:             60,
	}
}

func mustMarshal(t *testing.T, v any) json.RawMessage {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return raw
}

func TestRecordReportEvidence_ShadowComparison(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryEvidence(nil)

	payload := mustMarshal(t, validShadowComparisonRecord())
	saved, created, err := RecordReportEvidence(ctx, store, "run-candidate", EvidenceKindShadowComparison, payload)
	if err != nil {
		t.Fatalf("RecordReportEvidence: %v", err)
	}
	if !created {
		t.Fatal("首次写入应 created=true")
	}
	if saved.Kind != EvidenceKindShadowComparison || saved.PayloadHash == "" {
		t.Fatalf("落库行 = %+v", saved)
	}

	// 幂等：同 kind 同规范载荷 → 返回同一行，不追加。
	again, created, err := RecordReportEvidence(ctx, store, "run-candidate", EvidenceKindShadowComparison, payload)
	if err != nil {
		t.Fatalf("RecordReportEvidence(again): %v", err)
	}
	if created {
		t.Fatal("重复投递不应 created=true")
	}
	if again.EvidenceID != saved.EvidenceID {
		t.Fatalf("幂等应返回同一行：%s vs %s", again.EvidenceID, saved.EvidenceID)
	}
	rows, err := store.ListEvidence(ctx, "run-candidate")
	if err != nil || len(rows) != 1 {
		t.Fatalf("证据行数 = %d, err=%v（应为 1，重复投递不得追加）", len(rows), err)
	}
}

func TestRecordReportEvidence_RejectsIncompleteShadowComparison(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name   string
		mutate func(*evidence.ShadowComparisonPayload)
		want   string
	}{
		{"complete=false", func(r *evidence.ShadowComparisonPayload) { r.Complete = false }, "complete=false"},
		{"裸 report_ref", func(r *evidence.ShadowComparisonPayload) { r.ReportRef = "shadow-reports/reg-1" }, "可寻址坐标"},
		{"缺 report_hash", func(r *evidence.ShadowComparisonPayload) { r.ReportHash = "" }, "report_hash"},
		{"metrics_total=0", func(r *evidence.ShadowComparisonPayload) { r.MetricsTotal = 0 }, "metrics_total"},
		{"metrics_failed 越界", func(r *evidence.ShadowComparisonPayload) { r.MetricsFailed = 6 }, "metrics_failed"},
		{"basis 词表外", func(r *evidence.ShadowComparisonPayload) { r.Basis = "mixed" }, "basis"},
		{"缺候选版本", func(r *evidence.ShadowComparisonPayload) { r.CandidateVersionHash = "" }, "candidate_version_hash"},
		{"缺基线版本", func(r *evidence.ShadowComparisonPayload) { r.BaselineVersionHash = "" }, "baseline_version_hash"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// 每个子用例独立一本账：否则前一条被放行的载荷会让后面的「不得入账」误红，
			// 红的原因就从「该拒没拒」变成「上一条漏了」。
			store := NewMemoryEvidence(nil)
			rec := validShadowComparisonRecord()
			tc.mutate(&rec)
			payload := mustMarshal(t, rec)
			if _, _, err := RecordReportEvidence(ctx, store, "run-candidate", EvidenceKindShadowComparison, payload); err == nil {
				t.Fatalf("%s 应被拒绝", tc.name)
			} else if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("错误应点名 %q，实际 %v", tc.want, err)
			}
			rows, _ := store.ListEvidence(ctx, "run-candidate")
			if len(rows) != 0 {
				t.Fatalf("被拒的载荷不得入账，实际 %d 行", len(rows))
			}
		})
	}
}

func TestRecordReportEvidence_OOS(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryEvidence(nil)

	payload := mustMarshal(t, validOOSRecord())
	saved, created, err := RecordReportEvidence(ctx, store, "run-candidate", EvidenceKindOOS, payload)
	if err != nil {
		t.Fatalf("RecordReportEvidence: %v", err)
	}
	if !created || saved.Kind != EvidenceKindOOS {
		t.Fatalf("首写 = %+v created=%v", saved, created)
	}

	tests := []struct {
		name   string
		mutate func(*evidence.OOSPayload)
		want   string
	}{
		{"completed=false", func(r *evidence.OOSPayload) { r.Completed = false }, "completed=false"},
		{"隔离带为 0", func(r *evidence.OOSPayload) { r.IsolationGapDays = 0 }, "isolation_gap_days"},
		{"折数为 0", func(r *evidence.OOSPayload) { r.Windows = 0 }, "windows"},
		{"缺报告指纹", func(r *evidence.OOSPayload) { r.ReportHash = "" }, "report_hash"},
		{"裸 ref", func(r *evidence.OOSPayload) { r.ReportRef = "walkforward/report-1" }, "可寻址坐标"},
		{"缺候选版本", func(r *evidence.OOSPayload) { r.CandidateVersionHash = "" }, "candidate_version_hash"},
		{"缺口径", func(r *evidence.OOSPayload) { r.Basis = "" }, "basis"},
		{"口径词表外", func(r *evidence.OOSPayload) { r.Basis = "mixed" }, "basis"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec := validOOSRecord()
			tc.mutate(&rec)
			payload := mustMarshal(t, rec)
			if _, _, err := RecordReportEvidence(ctx, store, "run-candidate", EvidenceKindOOS, payload); err == nil {
				t.Fatalf("%s 应被拒绝", tc.name)
			} else if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("错误应点名 %q，实际 %v", tc.want, err)
			}
		})
	}
}

func TestRecordReportEvidence_RejectsOtherKinds(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryEvidence(nil)
	payload := mustMarshal(t, validOOSRecord())

	for _, kind := range []EvidenceKind{EvidenceKindReplay, EvidenceKindShadow, EvidenceKindCorrelation} {
		if _, _, err := RecordReportEvidence(ctx, store, "run-candidate", kind, payload); err == nil {
			t.Fatalf("kind=%s 不应从这个口子写入", kind)
		}
	}
}
