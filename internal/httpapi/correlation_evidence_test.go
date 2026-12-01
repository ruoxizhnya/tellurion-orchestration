package httpapi

// ORCH-V2-P1C-CORRELATION-EVIDENCE 的 HTTP 腿。
//
// 验收判据（工单 ①–③）：
//   - 证据含 baseline_run_ids / candidate_run_id / window / threshold / method_version /
//     响应体 hash 与全文，且响应原文逐字节可回读；
//   - 调用失败或 analytics 4xx ⇒ 任务失败并保留错误码，不得写入「默认通过」；
//   - 只读查询按 run_id 取回证据原文。

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"tellurion-orchestration/internal/correlation"
	"tellurion-orchestration/internal/queue"
)

// correlationBody 是 analytics 侧的原样响应（含结论字段）：本仓只做证据搬运。
const correlationBody = `{"rolling":[{"date":"2026-11-28","corr":0.41}],"max_corr":0.41,"pass":false,"method_version":"pearson-rolling-v2"}`

type fakeCorrelation struct {
	reqs []correlation.Request
	resp correlation.Response
	err  error
}

func (f *fakeCorrelation) Correlate(_ context.Context, req correlation.Request) (correlation.Response, error) {
	f.reqs = append(f.reqs, req)
	return f.resp, f.err
}

func newCorrelationServer(t *testing.T, runner CorrelationRunner) (*Server, *queue.Memory, *queue.MemoryEvidence) {
	t.Helper()
	m := queue.NewMemory(queue.MemoryOptions{Now: func() time.Time { return baseTime }})
	evidence := queue.NewMemoryEvidence(m, queue.MemoryOptions{Now: func() time.Time { return baseTime }})
	s := New(m, WithAuthorizer(allowAllAuthorizer{}), WithEvidence(evidence), WithCorrelation(runner))
	return s, m, evidence
}

func TestCorrelationEvidence_StoredVerbatim(t *testing.T) {
	runner := &fakeCorrelation{resp: correlation.Response{StatusCode: http.StatusOK, Body: []byte(correlationBody)}}
	s, _, evidence := newCorrelationServer(t, runner)
	candidate := submitJob(t, s, "k-correlation", runSpecA)

	code, body := do(t, s, "POST", "/api/runs/jobs/"+candidate+"/correlation-evidence",
		`{"baseline_run_ids":["run-v1","run-v2"],"window":60,"threshold":0.5}`)
	if code != 201 {
		t.Fatalf("status = %d, want 201 (body %s)", code, body)
	}
	var saved correlationEvidenceBody
	if err := json.Unmarshal([]byte(body), &saved); err != nil {
		t.Fatalf("body: %v\n%s", err, body)
	}
	if saved.EvidenceID == "" || saved.RunID != candidate || saved.MethodVersion != "pearson-rolling-v2" {
		t.Fatalf("body = %s", body)
	}

	// 上游收到的就是调用方声明的口径（窗口 / 阈值原样转发）。
	if len(runner.reqs) != 1 {
		t.Fatalf("upstream calls = %d, want 1", len(runner.reqs))
	}
	got := runner.reqs[0]
	if got.CandidateRunID != candidate || got.Window != 60 || got.Threshold != 0.5 ||
		len(got.BaselineRunIDs) != 2 || got.BaselineRunIDs[1] != "run-v2" {
		t.Fatalf("upstream request = %+v", got)
	}

	// 只读查询：按 run_id 取回证据原文。
	code, body = do(t, s, "GET", "/api/runs/"+candidate+"/evidence", "")
	wantCode(t, code, body, 200, "")
	var list evidenceListBody
	if err := json.Unmarshal([]byte(body), &list); err != nil {
		t.Fatalf("evidence body: %v\n%s", err, body)
	}
	if len(list.Evidence) != 1 {
		t.Fatalf("evidence rows = %d, want 1 (%s)", len(list.Evidence), body)
	}
	view := list.Evidence[0]
	if view.Kind != string(queue.EvidenceKindCorrelation) || view.RunID != candidate {
		t.Fatalf("evidence view = %+v", view)
	}
	if string(view.Response) != correlationBody {
		t.Fatalf("response bytes = %s, want verbatim %s", view.Response, correlationBody)
	}
	sum := sha256.Sum256([]byte(correlationBody))
	if view.ResponseHash != hex.EncodeToString(sum[:]) {
		t.Fatalf("response_hash = %q, want sha256(upstream body)", view.ResponseHash)
	}

	// 坐标：四字段 + method_version 全在证据里（labels 不在本仓解释）。
	var payload map[string]json.RawMessage
	if err := json.Unmarshal(view.Payload, &payload); err != nil {
		t.Fatal(err)
	}
	wantFields := map[string]string{
		"candidate_run_id": `"` + candidate + `"`,
		"window":           `60`,
		"threshold":        `0.5`,
		"method_version":   `"pearson-rolling-v2"`,
		"baseline_run_ids": `["run-v1","run-v2"]`,
	}
	for key, wantRaw := range wantFields {
		if gotRaw := string(payload[key]); gotRaw != wantRaw {
			t.Fatalf("payload[%q] = %s, want %s", key, gotRaw, wantRaw)
		}
	}

	// 证据只追加：同一次调用再记一次仍是新行（重放/复核不改历史）。
	code, body = do(t, s, "POST", "/api/runs/jobs/"+candidate+"/correlation-evidence",
		`{"baseline_run_ids":["run-v1"],"window":60,"threshold":0.5}`)
	if code != 201 {
		t.Fatalf("second evidence status = %d, want 201 (body %s)", code, body)
	}
	rows, err := evidence.ListEvidence(t.Context(), candidate)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 {
		t.Fatalf("evidence rows = %d, want 2", len(rows))
	}
}

func TestCorrelationEvidence_UpstreamErrorFails(t *testing.T) {
	upstream := []byte(`{"error":"candidate run result incomplete","code":"run_result_incomplete"}`)
	cases := []struct {
		name       string
		resp       correlation.Response
		err        error
		wantStatus int
		wantCode   string
	}{
		{
			name:       "analytics 4xx",
			resp:       correlation.Response{StatusCode: http.StatusConflict, Body: upstream},
			wantStatus: http.StatusBadGateway,
			wantCode:   "correlation_upstream_failed",
		},
		{
			name:       "transport failure",
			err:        context.Canceled,
			wantStatus: http.StatusBadGateway,
			wantCode:   "correlation_upstream_failed",
		},
		{
			name:       "2xx without method_version",
			resp:       correlation.Response{StatusCode: http.StatusOK, Body: []byte(`{"max_corr":0.4,"pass":true}`)},
			wantStatus: http.StatusBadGateway,
			wantCode:   "correlation_upstream_invalid",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			runner := &fakeCorrelation{resp: tc.resp, err: tc.err}
			s, _, evidence := newCorrelationServer(t, runner)
			candidate := submitJob(t, s, "k-upstream-fail", runSpecA)

			code, body := do(t, s, "POST", "/api/runs/jobs/"+candidate+"/correlation-evidence",
				`{"baseline_run_ids":["run-v1"],"window":60,"threshold":0.5}`)
			wantCode(t, code, body, tc.wantStatus, tc.wantCode)

			// 上游失败不得写入任何证据（尤其不得写一条「默认通过」）。
			rows, err := evidence.ListEvidence(t.Context(), candidate)
			if err != nil {
				t.Fatal(err)
			}
			if len(rows) != 0 {
				t.Fatalf("evidence written despite upstream failure: %+v", rows)
			}
			if tc.wantCode == "correlation_upstream_failed" && tc.err == nil {
				var eb upstreamErrorBody
				if err := json.Unmarshal([]byte(body), &eb); err != nil {
					t.Fatalf("error body: %v\n%s", err, body)
				}
				if eb.UpstreamStatus != http.StatusConflict || eb.UpstreamCode != "run_result_incomplete" {
					t.Fatalf("upstream error not preserved: %s", body)
				}
			}
		})
	}
}

func TestCorrelationEvidence_ValidatesBeforeUpstream(t *testing.T) {
	runner := &fakeCorrelation{resp: correlation.Response{StatusCode: http.StatusOK, Body: []byte(correlationBody)}}
	s, _, _ := newCorrelationServer(t, runner)
	candidate := submitJob(t, s, "k-validate", runSpecA)

	cases := map[string]struct{ path, body, code string }{
		"missing baselines": {"/api/runs/jobs/" + candidate + "/correlation-evidence", `{"window":60,"threshold":0.5}`, "invalid_params"},
		"bad window":        {"/api/runs/jobs/" + candidate + "/correlation-evidence", `{"baseline_run_ids":["v1"],"window":0,"threshold":0.5}`, "invalid_params"},
		"missing threshold": {"/api/runs/jobs/" + candidate + "/correlation-evidence", `{"baseline_run_ids":["v1"],"window":60}`, "invalid_params"},
		"empty baseline id": {"/api/runs/jobs/" + candidate + "/correlation-evidence", `{"baseline_run_ids":[""],"window":60,"threshold":0.5}`, "invalid_params"},
		"malformed body":    {"/api/runs/jobs/" + candidate + "/correlation-evidence", `{"baseline_run_ids":`, "invalid_params"},
		"unknown field":     {"/api/runs/jobs/" + candidate + "/correlation-evidence", `{"baseline_run_ids":["v1"],"window":60,"threshold":0.5,"x":1}`, "invalid_params"},
		"unknown candidate": {"/api/runs/jobs/missing/correlation-evidence", `{"baseline_run_ids":["v1"],"window":60,"threshold":0.5}`, "job_not_found"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			doWant(t, s, "POST", tc.path, tc.body, statusOf(t, tc.code), tc.code)
		})
	}
	if len(runner.reqs) != 0 {
		t.Fatalf("upstream called %d times for rejected requests, want 0", len(runner.reqs))
	}
}

func statusOf(t *testing.T, code string) int {
	t.Helper()
	switch code {
	case "job_not_found":
		return 404
	default:
		return 400
	}
}

// 代码级断言：本仓没有「结论字段 → 采纳/淘汰」分支（工单 ③）。
//
// 上游结论字段（布尔判定）只随原文存进 `run.run_evidence.response_text`，
// 处理器连字段名都不出现——因此用源码扫描钉住，比「读一遍代码」更难腐化。
func TestCorrelationEvidence_DoesNotInterpretUpstreamVerdict(t *testing.T) {
	for _, name := range []string{"correlation.go", "evidence.go", "replays.go"} {
		src, err := os.ReadFile(name)
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		if strings.Contains(strings.ToLower(string(src)), "pass") {
			t.Fatalf("%s mentions the upstream verdict field; the scheduler must move evidence, not read it", name)
		}
	}
}

// failingEvidence 用来钉「存储层报错必须响亮」：证据没落就不得回成功。
type failingEvidence struct {
	saveErr error
	listErr error
}

func (f failingEvidence) SaveEvidence(context.Context, *queue.EvidenceRecord) (*queue.EvidenceRecord, error) {
	return nil, f.saveErr
}

func (f failingEvidence) ListEvidence(context.Context, string) ([]*queue.EvidenceRecord, error) {
	return nil, f.listErr
}

func (f failingEvidence) ListEvidenceBySubject(context.Context, string, string) ([]*queue.EvidenceRecord, error) {
	return nil, f.listErr
}

func (f failingEvidence) SaveAttempt(context.Context, *queue.EvidenceAttempt) (*queue.EvidenceAttempt, error) {
	return nil, f.saveErr
}

func (f failingEvidence) ListAttempts(context.Context, string) ([]*queue.EvidenceAttempt, error) {
	return nil, f.listErr
}

func TestCorrelationEvidence_StoreFailureIsLoud(t *testing.T) {
	m := queue.NewMemory(queue.MemoryOptions{Now: func() time.Time { return baseTime }})
	runner := &fakeCorrelation{resp: correlation.Response{StatusCode: http.StatusOK, Body: []byte(correlationBody)}}
	s := New(m, WithAuthorizer(allowAllAuthorizer{}),
		WithEvidence(failingEvidence{saveErr: errors.New("disk full"), listErr: errors.New("disk full")}),
		WithCorrelation(runner))
	candidate := submitJob(t, s, "k-store-fail", runSpecA)

	code, body := do(t, s, "POST", "/api/runs/jobs/"+candidate+"/correlation-evidence",
		`{"baseline_run_ids":["run-v1"],"window":60,"threshold":0.5}`)
	wantCode(t, code, body, http.StatusInternalServerError, "internal")

	code, body = do(t, s, "GET", "/api/runs/"+candidate+"/evidence", "")
	wantCode(t, code, body, http.StatusInternalServerError, "internal")
}

// 超长上游原文只影响日志（截断），不影响证据：存的是全文。
func TestCorrelationEvidence_LongUpstreamBodyIsStoredWhole(t *testing.T) {
	pad := strings.Repeat("x", 700)
	long := `{"method_version":"pearson-rolling-v2","note":"` + pad + `"}`
	runner := &fakeCorrelation{resp: correlation.Response{StatusCode: http.StatusOK, Body: []byte(long)}}
	s, _, _ := newCorrelationServer(t, runner)
	candidate := submitJob(t, s, "k-long", runSpecA)

	code, body := do(t, s, "POST", "/api/runs/jobs/"+candidate+"/correlation-evidence",
		`{"baseline_run_ids":["run-v1"],"window":60,"threshold":0.5}`)
	if code != http.StatusCreated {
		t.Fatalf("status = %d, want 201 (body %s)", code, body)
	}
	code, body = do(t, s, "GET", "/api/runs/"+candidate+"/evidence", "")
	wantCode(t, code, body, 200, "")
	var list evidenceListBody
	if err := json.Unmarshal([]byte(body), &list); err != nil {
		t.Fatal(err)
	}
	if string(list.Evidence[0].Response) != long {
		t.Fatalf("long response was not stored whole: %d bytes", len(list.Evidence[0].Response))
	}
}

// 上游拒绝时原文只进日志（截断到 512 字节），不进响应体：报文里只留状态码与错误码。
func TestCorrelationEvidence_LongUpstreamErrorIsTruncatedInLog(t *testing.T) {
	longErr := []byte(`{"error":"` + strings.Repeat("e", 700) + `","code":"run_result_incomplete"}`)
	runner := &fakeCorrelation{resp: correlation.Response{StatusCode: http.StatusConflict, Body: longErr}}
	s, _, evidence := newCorrelationServer(t, runner)
	candidate := submitJob(t, s, "k-long-err", runSpecA)

	code, body := do(t, s, "POST", "/api/runs/jobs/"+candidate+"/correlation-evidence",
		`{"baseline_run_ids":["run-v1"],"window":60,"threshold":0.5}`)
	wantCode(t, code, body, http.StatusBadGateway, "correlation_upstream_failed")
	if strings.Contains(body, strings.Repeat("e", 600)) {
		t.Fatal("upstream body must not leak into the error response")
	}
	rows, err := evidence.ListEvidence(t.Context(), candidate)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 0 {
		t.Fatalf("evidence written for a rejected call: %+v", rows)
	}
}
