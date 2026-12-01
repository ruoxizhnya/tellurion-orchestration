package queue

// B1（2026-12-01）· 报告类证据入账判据。
//
// 钉住：
//  1. shadow_comparison 的完成标志/指标条数/可寻址坐标缺一项即拒（不许只存 ref 字符串）；
//  2. oos 的 completed=false / 折数或隔离带非正一律拒（半成品不能冒充结论）；
//  3. 幂等：同 kind 同载荷重复投递不产生第二行；
//  4. 其它 kind 不许从这个口子写（replay / shadow 有各自的专用路径）。

import (
	"context"
	"strings"
	"testing"
)

func validShadowComparisonRecord() ShadowComparisonRecord {
	return ShadowComparisonRecord{
		BaselineRunID:       "run-baseline",
		BaselineRunSpecHash: "sha256:baseline",
		ShadowSpecHash:      "sha256:shadow-spec",
		ReportRef:           "analytics://shadow-reports/reg-1",
		ReportHash:          strings.Repeat("a", 64),
		Basis:               "out_of_sample",
		Complete:            true,
		MetricsTotal:        5,
		MetricsFailed:       1,
	}
}

func validOOSRecord() OOSRecord {
	return OOSRecord{
		ReportRef:        "core://walkforward/report-1",
		ReportHash:       strings.Repeat("b", 64),
		Completed:        true,
		Passed:           false,
		Windows:          8,
		IsolationGapDays: 8,
		TrainDays:        250,
		TestDays:         60,
		StepDays:         60,
	}
}

func TestRecordReportEvidence_ShadowComparison(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryEvidence(nil)

	payload, err := validShadowComparisonRecord().Payload("run-candidate")
	if err != nil {
		t.Fatalf("Payload: %v", err)
	}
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
		mutate func(*ShadowComparisonRecord)
		want   string
	}{
		{"complete=false", func(r *ShadowComparisonRecord) { r.Complete = false }, "complete=false"},
		{"裸 report_ref", func(r *ShadowComparisonRecord) { r.ReportRef = "shadow-reports/reg-1" }, "addressable"},
		{"缺 report_hash", func(r *ShadowComparisonRecord) { r.ReportHash = "" }, "report_hash"},
		{"metrics_total=0", func(r *ShadowComparisonRecord) { r.MetricsTotal = 0 }, "metrics_total"},
		{"metrics_failed 越界", func(r *ShadowComparisonRecord) { r.MetricsFailed = 6 }, "metrics_failed"},
		{"basis 词表外", func(r *ShadowComparisonRecord) { r.Basis = "mixed" }, "basis"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// 每个子用例独立一本账：否则前一条被放行的载荷会让后面的「不得入账」误红，
			// 红的原因就从「该拒没拒」变成「上一条漏了」。
			store := NewMemoryEvidence(nil)
			rec := validShadowComparisonRecord()
			tc.mutate(&rec)
			payload, err := rec.Payload("run-candidate")
			if err != nil {
				t.Fatalf("Payload: %v", err)
			}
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

	payload, err := validOOSRecord().Payload("run-candidate")
	if err != nil {
		t.Fatalf("Payload: %v", err)
	}
	saved, created, err := RecordReportEvidence(ctx, store, "run-candidate", EvidenceKindOOS, payload)
	if err != nil {
		t.Fatalf("RecordReportEvidence: %v", err)
	}
	if !created || saved.Kind != EvidenceKindOOS {
		t.Fatalf("首写 = %+v created=%v", saved, created)
	}

	tests := []struct {
		name   string
		mutate func(*OOSRecord)
		want   string
	}{
		{"completed=false", func(r *OOSRecord) { r.Completed = false }, "completed=false"},
		{"隔离带为 0", func(r *OOSRecord) { r.IsolationGapDays = 0 }, "isolation_gap_days"},
		{"折数为 0", func(r *OOSRecord) { r.Windows = 0 }, "windows"},
		{"缺报告指纹", func(r *OOSRecord) { r.ReportHash = "" }, "report_hash"},
		{"裸 ref", func(r *OOSRecord) { r.ReportRef = "walkforward/report-1" }, "addressable"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec := validOOSRecord()
			tc.mutate(&rec)
			payload, err := rec.Payload("run-candidate")
			if err != nil {
				t.Fatalf("Payload: %v", err)
			}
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
	payload, _ := validOOSRecord().Payload("run-candidate")

	for _, kind := range []EvidenceKind{EvidenceKindReplay, EvidenceKindShadow, EvidenceKindCorrelation} {
		if _, _, err := RecordReportEvidence(ctx, store, "run-candidate", kind, payload); err == nil {
			t.Fatalf("kind=%s 不应从这个口子写入", kind)
		}
	}
}
