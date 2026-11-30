package httpapi

// ORCH-V2-P1C 口径澄清（2026-11-30）的 HTTP 腿：**上游失败也留痕**。
//
// 判据（门禁侧三态，互斥、不靠日志推断）：
//   - 证据非空 = 做过校验且拿到了上游原文；
//   - 尝试非空 = 做过校验但上游失败（`status=failed` + 本仓错误码 + 上游码）；
//   - 两者皆空 = 没做校验。
//
// 纯净性判据：`run.run_evidence` 里查不到任何非上游返回的行——尤其传输层失败
// （根本没有上游响应）不能冒充「上游没给」，所以它只出现在尝试表。

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"tellurion-orchestration/internal/correlation"
	"tellurion-orchestration/internal/queue"
)

func TestCorrelationAttempt_UpstreamFailureLeavesTrace(t *testing.T) {
	upstreamBody := []byte(`{"error":"candidate run result incomplete","code":"run_result_incomplete"}`)
	cases := []struct {
		name           string
		resp           correlation.Response
		err            error
		wantCode       string
		wantStatus     int
		wantUpstream   int
		wantUpstreamCd string
	}{
		{
			name:           "analytics 4xx",
			resp:           correlation.Response{StatusCode: http.StatusConflict, Body: upstreamBody},
			wantCode:       "correlation_upstream_failed",
			wantStatus:     http.StatusBadGateway,
			wantUpstream:   http.StatusConflict,
			wantUpstreamCd: "run_result_incomplete",
		},
		{
			name:       "transport failure",
			err:        context.Canceled,
			wantCode:   "correlation_upstream_failed",
			wantStatus: http.StatusBadGateway,
		},
		{
			name:         "2xx without method_version",
			resp:         correlation.Response{StatusCode: http.StatusOK, Body: []byte(`{"max_corr":0.4}`)},
			wantCode:     "correlation_upstream_invalid",
			wantStatus:   http.StatusBadGateway,
			wantUpstream: http.StatusOK,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			runner := &fakeCorrelation{resp: tc.resp, err: tc.err}
			s, _, evidence := newCorrelationServer(t, runner)
			candidate := submitJob(t, s, "k-attempt-trace", runSpecA)

			code, body := do(t, s, "POST", "/api/runs/jobs/"+candidate+"/correlation-evidence",
				`{"baseline_run_ids":["run-v1","run-v2"],"window":60,"threshold":0.5}`)
			wantCode(t, code, body, tc.wantStatus, tc.wantCode)
			var eb upstreamErrorBody
			if err := json.Unmarshal([]byte(body), &eb); err != nil {
				t.Fatalf("error body: %v\n%s", err, body)
			}
			if eb.AttemptID == "" {
				t.Fatalf("502 must carry the attempt id so the gate can look it up: %s", body)
			}
			if eb.UpstreamStatus != tc.wantUpstream || eb.UpstreamCode != tc.wantUpstreamCd {
				t.Fatalf("upstream code not preserved: %s", body)
			}

			// 证据表保持纯净：失败一行都不许写。
			rows, err := evidence.ListEvidence(t.Context(), candidate)
			if err != nil {
				t.Fatal(err)
			}
			if len(rows) != 0 {
				t.Fatalf("evidence written despite upstream failure: %+v", rows)
			}

			// 失败尝试留痕：一条 failed + 本仓错误码 + 调用坐标。
			code, body = do(t, s, "GET", "/api/runs/"+candidate+"/evidence-attempts", "")
			wantCode(t, code, body, http.StatusOK, "")
			var list evidenceAttemptListBody
			if err := json.Unmarshal([]byte(body), &list); err != nil {
				t.Fatalf("attempt body: %v\n%s", err, body)
			}
			if len(list.Attempts) != 1 {
				t.Fatalf("attempts = %d, want 1 (%s)", len(list.Attempts), body)
			}
			got := list.Attempts[0]
			if got.AttemptID != eb.AttemptID {
				t.Fatalf("attempt id mismatch: %q vs response %q", got.AttemptID, eb.AttemptID)
			}
			if got.Status != string(queue.EvidenceAttemptFailed) || got.ErrorCode != tc.wantCode {
				t.Fatalf("attempt = %+v", got)
			}
			if got.UpstreamStatus != tc.wantUpstream || got.UpstreamCode != tc.wantUpstreamCd {
				t.Fatalf("attempt upstream fields = %+v", got)
			}
			if got.PayloadHash == "" {
				t.Fatal("attempt must carry the payload hash of what was sent")
			}
			var payload map[string]json.RawMessage
			if err := json.Unmarshal(got.Payload, &payload); err != nil {
				t.Fatalf("attempt payload: %v (%s)", err, got.Payload)
			}
			if string(payload["candidate_run_id"]) != `"`+candidate+`"` ||
				string(payload["window"]) != "60" || string(payload["threshold"]) != "0.5" {
				t.Fatalf("attempt payload lost the call coordinates: %s", got.Payload)
			}
			if _, ok := payload["method_version"]; ok {
				t.Fatalf("a failed call has no method_version; must not invent one: %s", got.Payload)
			}

			// 同一次校验失败两次就是两条尝试：只追加，不压成一条。
			code, body = do(t, s, "POST", "/api/runs/jobs/"+candidate+"/correlation-evidence",
				`{"baseline_run_ids":["run-v1"],"window":60,"threshold":0.5}`)
			wantCode(t, code, body, tc.wantStatus, tc.wantCode)
			stored, err := evidence.ListAttempts(t.Context(), candidate)
			if err != nil {
				t.Fatal(err)
			}
			if len(stored) != 2 {
				t.Fatalf("attempts = %d, want 2 (append-only)", len(stored))
			}
		})
	}
}

// 成功路径不写尝试：三态互斥（有证据 = 做成了）。
func TestCorrelationAttempt_SuccessLeavesNoFailedTrace(t *testing.T) {
	runner := &fakeCorrelation{resp: correlation.Response{StatusCode: http.StatusOK, Body: []byte(correlationBody)}}
	s, _, _ := newCorrelationServer(t, runner)
	candidate := submitJob(t, s, "k-attempt-success", runSpecA)

	code, body := do(t, s, "POST", "/api/runs/jobs/"+candidate+"/correlation-evidence",
		`{"baseline_run_ids":["run-v1"],"window":60,"threshold":0.5}`)
	if code != http.StatusCreated {
		t.Fatalf("status = %d, want 201 (body %s)", code, body)
	}
	code, body = do(t, s, "GET", "/api/runs/"+candidate+"/evidence-attempts", "")
	wantCode(t, code, body, http.StatusOK, "")
	var list evidenceAttemptListBody
	if err := json.Unmarshal([]byte(body), &list); err != nil {
		t.Fatalf("attempt body: %v\n%s", err, body)
	}
	if len(list.Attempts) != 0 {
		t.Fatalf("successful call left failed attempts behind: %+v", list.Attempts)
	}
}

// attemptSavingEvidence 只让失败尝试的写入报错（成功路径照常），用来钉
// 「留痕丢失必须响亮」：静默回 502 会让门禁以为留痕在。
type attemptSavingEvidence struct {
	*queue.MemoryEvidence
	saveErr error
}

func (f attemptSavingEvidence) SaveAttempt(context.Context, *queue.EvidenceAttempt) (*queue.EvidenceAttempt, error) {
	return nil, f.saveErr
}

func TestCorrelationAttempt_StoreFailureIsLoud(t *testing.T) {
	m := queue.NewMemory(queue.MemoryOptions{Now: func() time.Time { return baseTime }})
	ev := attemptSavingEvidence{
		MemoryEvidence: queue.NewMemoryEvidence(m, queue.MemoryOptions{Now: func() time.Time { return baseTime }}),
		saveErr:        errors.New("disk full"),
	}
	s := New(m, WithAuthorizer(allowAllAuthorizer{}), WithEvidence(ev),
		WithCorrelation(&fakeCorrelation{err: context.Canceled}))
	candidate := submitJob(t, s, "k-attempt-store-fail", runSpecA)

	code, body := do(t, s, "POST", "/api/runs/jobs/"+candidate+"/correlation-evidence",
		`{"baseline_run_ids":["run-v1"],"window":60,"threshold":0.5}`)
	wantCode(t, code, body, http.StatusInternalServerError, "evidence_attempt_not_stored")
	var eb upstreamErrorBody
	if err := json.Unmarshal([]byte(body), &eb); err != nil {
		t.Fatalf("error body: %v\n%s", err, body)
	}
	if eb.AttemptID != "" {
		t.Fatalf("a lost attempt must not report an id: %s", body)
	}
}

func TestEvidenceAttemptsRead_UnknownRunAndUnwired(t *testing.T) {
	s, _, _ := newCorrelationServer(t, &fakeCorrelation{})
	code, body := do(t, s, "GET", "/api/runs/no-such-run/evidence-attempts", "")
	wantCode(t, code, body, http.StatusNotFound, "job_not_found")

	// 未装配证据门时该子资源不注册：404，而不是伪造空数组。
	bare := New(queue.NewMemory(), WithAuthorizer(allowAllAuthorizer{}))
	code, body = do(t, bare, "GET", "/api/runs/x/evidence-attempts", "")
	if code != http.StatusNotFound {
		t.Fatalf("unwired route = %d, want 404 (body %s)", code, body)
	}
	if strings.Contains(body, "attempts") {
		t.Fatalf("unwired route must not answer with an attempt list: %s", body)
	}
}
