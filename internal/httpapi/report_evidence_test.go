package httpapi

// B1（2026-12-01）· 报告类证据写入口的 HTTP 判据。
//
// 钉住：
//  1. `POST /api/runs/jobs/{id}/shadow-comparison` 首次 201、重复投递 200（幂等）；
//  2. 半成品（complete=false）400 + invalid_params，且不落库；
//  3. OOS 证据同样走专用端点，completed=false 400；
//  4. 读回：证据挂在 run 上（`GET /api/runs/{id}/evidence`）能拿到两条 kind。

import (
	"encoding/json"
	"testing"
	"time"

	"tellurion-orchestration/internal/queue"
)

func newEvidenceServer(t *testing.T) (*Server, *queue.Memory) {
	t.Helper()
	m := queue.NewMemory(queue.MemoryOptions{Now: func() time.Time { return baseTime }})
	ev := queue.NewMemoryEvidence(m)
	return New(m, WithAuthorizer(allowAllAuthorizer{}), WithEvidence(ev)), m
}

func shadowComparisonBody(complete bool) string {
	return `{"baseline_run_id":"run-baseline","baseline_run_spec_hash":"sha256:base",` +
		`"shadow_spec_hash":"sha256:spec","candidate_version_hash":"sha256:candidate-version",` +
		`"baseline_version_hash":"sha256:baseline-version",` +
		`"report_ref":"analytics://shadow-reports/reg-1",` +
		`"report_hash":"` + repeatHex('a') + `","basis":"out_of_sample","complete":` + boolText(complete) +
		`,"metrics_total":5,"metrics_failed":1}`
}

func oosBody(completed bool) string {
	return `{"candidate_version_hash":"sha256:candidate-version","basis":"out_of_sample",` +
		`"report_ref":"core://walkforward/report-1","report_hash":"` + repeatHex('b') +
		`","completed":` + boolText(completed) + `,"passed":false,"windows":8,` +
		`"isolation_gap_days":8,"train_days":250,"test_days":60,"step_days":60}`
}

func repeatHex(c byte) string {
	out := make([]byte, 64)
	for i := range out {
		out[i] = c
	}
	return string(out)
}

func boolText(v bool) string {
	if v {
		return "true"
	}
	return "false"
}

func TestReportEvidenceEndpoints(t *testing.T) {
	s, _ := newEvidenceServer(t)
	runID := submitJob(t, s, "b1-report-evidence", runSpecA)

	path := "/api/runs/jobs/" + runID + "/shadow-comparison"
	code, body := do(t, s, "POST", path, shadowComparisonBody(true))
	if code != 201 {
		t.Fatalf("首写 status = %d, want 201 (body %s)", code, body)
	}
	var rec queue.EvidenceRecord
	if err := json.Unmarshal([]byte(body), &rec); err != nil {
		t.Fatalf("响应不是证据行：%v\n%s", err, body)
	}
	if rec.Kind != queue.EvidenceKindShadowComparison || rec.PayloadHash == "" {
		t.Fatalf("落库行 = %+v", rec)
	}

	code, body = do(t, s, "POST", path, shadowComparisonBody(true))
	if code != 200 {
		t.Fatalf("重复投递 status = %d, want 200 (body %s)", code, body)
	}

	// 半成品：400 + invalid_params，不落库。
	code, body = do(t, s, "POST", path, shadowComparisonBody(false))
	wantCode(t, code, body, 400, "invalid_params")

	// OOS 证据：完成态 201。
	code, body = do(t, s, "POST", "/api/runs/jobs/"+runID+"/oos-evidence", oosBody(true))
	if code != 201 {
		t.Fatalf("OOS 首写 status = %d, want 201 (body %s)", code, body)
	}
	code, body = do(t, s, "POST", "/api/runs/jobs/"+runID+"/oos-evidence", oosBody(false))
	wantCode(t, code, body, 400, "invalid_params")

	// 读回：两条 kind 都能按 run 取到。
	code, body = do(t, s, "GET", "/api/runs/"+runID+"/evidence", "")
	if code != 200 {
		t.Fatalf("读证据 status = %d (body %s)", code, body)
	}
	var list struct {
		Evidence []queue.EvidenceRecord `json:"evidence"`
	}
	if err := json.Unmarshal([]byte(body), &list); err != nil {
		t.Fatalf("读回不是 JSON：%v\n%s", err, body)
	}
	kinds := map[queue.EvidenceKind]bool{}
	for _, row := range list.Evidence {
		kinds[row.Kind] = true
	}
	if !kinds[queue.EvidenceKindShadowComparison] || !kinds[queue.EvidenceKindOOS] {
		t.Fatalf("读回缺证据种类：%+v（body %s）", kinds, body)
	}
}
