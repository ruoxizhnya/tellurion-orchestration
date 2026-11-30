package queue

// 相关性校验**失败尝试**的留痕腿（ORCH-V2-P1C 口径澄清，2026-11-30）。
//
// 判据：门禁侧要能区分「没做校验」与「做了但上游失败」，而 `run.run_evidence`
// 的语义是「上游说了什么」——失败尝试（尤其是传输层失败，压根没有上游原文）不能
// 混进那张表，否则后来人会把失败记录当原文读。所以失败尝试单独落
// `run.evidence_attempts`：只追加、status=failed、带本仓错误码与上游码。
//
// 这里钉住三件事：
//   - 必填坐标（run_id / kind / status / error_code / payload 的调用参数）；
//   - 失败尝试**不要求** `method_version`（上游失败时本来就没拿到口径标识）；
//   - 只能指向真实存在的 run（与 PG 外键同口径），且只能写 failed。

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

func attemptPayload(runID string) json.RawMessage {
	return json.RawMessage(`{"baseline_run_ids":["run-v1"],"candidate_run_id":"` + runID + `",
		"window":60,"threshold":0.5}`)
}

func validAttempt(runID string) *EvidenceAttempt {
	return &EvidenceAttempt{
		Kind:           EvidenceKindCorrelation,
		RunID:          runID,
		Status:         EvidenceAttemptFailed,
		ErrorCode:      "correlation_upstream_failed",
		UpstreamStatus: 409,
		UpstreamCode:   "run_result_incomplete",
		Payload:        attemptPayload(runID),
	}
}

func TestPrepareEvidenceAttempt_RejectsIncompleteCoordinates(t *testing.T) {
	const runID = "run-child"
	cases := []struct {
		name    string
		mutate  func(*EvidenceAttempt)
		wantErr string
	}{
		{"nil record", nil, "nil"},
		{"missing run id", func(a *EvidenceAttempt) { a.RunID = " " }, "run_id"},
		{"unknown kind", func(a *EvidenceAttempt) { a.Kind = "other" }, "kind"},
		{"empty kind", func(a *EvidenceAttempt) { a.Kind = "" }, "kind"},
		{"status must be failed", func(a *EvidenceAttempt) { a.Status = "" }, "status"},
		{"status outside failed", func(a *EvidenceAttempt) { a.Status = "succeeded" }, "status"},
		{"missing error code", func(a *EvidenceAttempt) { a.ErrorCode = " " }, "error_code"},
		{"negative upstream status", func(a *EvidenceAttempt) { a.UpstreamStatus = -1 }, "upstream_status"},
		{"missing payload", func(a *EvidenceAttempt) { a.Payload = nil }, "payload"},
		{"payload not an object", func(a *EvidenceAttempt) { a.Payload = json.RawMessage(`[1]`) }, "object"},
		{"payload not json", func(a *EvidenceAttempt) { a.Payload = json.RawMessage(`{`) }, "payload"},
		{"missing baselines", func(a *EvidenceAttempt) {
			a.Payload = json.RawMessage(`{"candidate_run_id":"run-child","window":60,"threshold":0.5}`)
		}, "baseline_run_ids"},
		{"empty baselines", func(a *EvidenceAttempt) {
			a.Payload = json.RawMessage(`{"baseline_run_ids":[],"candidate_run_id":"run-child","window":60,"threshold":0.5}`)
		}, "baseline_run_ids"},
		{"candidate mismatch", func(a *EvidenceAttempt) {
			a.Payload = json.RawMessage(`{"baseline_run_ids":["v1"],"candidate_run_id":"other","window":60,"threshold":0.5}`)
		}, "candidate_run_id"},
		{"window not integer", func(a *EvidenceAttempt) {
			a.Payload = json.RawMessage(`{"baseline_run_ids":["v1"],"candidate_run_id":"run-child","window":60.5,"threshold":0.5}`)
		}, "window"},
		{"window not positive", func(a *EvidenceAttempt) {
			a.Payload = json.RawMessage(`{"baseline_run_ids":["v1"],"candidate_run_id":"run-child","window":0,"threshold":0.5}`)
		}, "window"},
		{"missing threshold", func(a *EvidenceAttempt) {
			a.Payload = json.RawMessage(`{"baseline_run_ids":["v1"],"candidate_run_id":"run-child","window":60}`)
		}, "threshold"},
		{"method_version present but empty", func(a *EvidenceAttempt) {
			a.Payload = json.RawMessage(`{"baseline_run_ids":["v1"],"candidate_run_id":"run-child","window":60,
				"threshold":0.5,"method_version":" "}`)
		}, "method_version"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var rec *EvidenceAttempt
			if tc.mutate != nil {
				rec = validAttempt(runID)
				tc.mutate(rec)
			}
			err := PrepareEvidenceAttempt(rec)
			if err == nil {
				t.Fatalf("want error containing %q, got nil", tc.wantErr)
			}
			if !errors.Is(err, ErrInvalidInput) {
				t.Fatalf("err = %v, want ErrInvalidInput", err)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err = %v, want it to name %q", err, tc.wantErr)
			}
		})
	}
}

// 失败尝试**不要求** `method_version`：上游 4xx / 传输失败时本来就没拿到口径标识。
func TestPrepareEvidenceAttempt_DoesNotRequireMethodVersion(t *testing.T) {
	rec := validAttempt("run-child")
	if err := PrepareEvidenceAttempt(rec); err != nil {
		t.Fatalf("method_version must be optional for a failed attempt: %v", err)
	}
	if rec.PayloadHash == "" {
		t.Fatal("payload_hash must be filled from the canonical payload")
	}
	if !strings.Contains(string(rec.Payload), `"candidate_run_id":"run-child"`) {
		t.Fatalf("payload was not canonicalized: %s", rec.Payload)
	}
}

// method_version 在（例如上游 2xx 但缺口径时其实没有；这里钉住「有就存」）。
func TestPrepareEvidenceAttempt_KeepsMethodVersionWhenKnown(t *testing.T) {
	rec := validAttempt("run-child")
	rec.Payload = json.RawMessage(`{"baseline_run_ids":["v1"],"candidate_run_id":"run-child","window":60,
		"threshold":0.5,"method_version":"pearson-v2"}`)
	if err := PrepareEvidenceAttempt(rec); err != nil {
		t.Fatalf("PrepareEvidenceAttempt: %v", err)
	}
	if !strings.Contains(string(rec.Payload), `"method_version":"pearson-v2"`) {
		t.Fatalf("known method_version was dropped: %s", rec.Payload)
	}
}

func TestMemoryEvidence_AttemptsAreAppendedAndListedByRun(t *testing.T) {
	m := newEvidenceQueue(t)
	ev := NewMemoryEvidence(m, MemoryOptions{Now: func() time.Time {
		return time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	}})
	runA := enqueueEvidenceRun(t, m, "attempt-a")
	runB := enqueueEvidenceRun(t, m, "attempt-b")

	first, err := ev.SaveAttempt(t.Context(), validAttempt(runA))
	if err != nil {
		t.Fatalf("SaveAttempt: %v", err)
	}
	if first.AttemptID == "" || !first.CreatedAt.Equal(time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)) {
		t.Fatalf("attempt = %+v", first)
	}
	second := validAttempt(runA)
	second.UpstreamStatus = 0
	second.UpstreamCode = ""
	second.ErrorCode = "correlation_upstream_failed"
	if _, err := ev.SaveAttempt(t.Context(), second); err != nil {
		t.Fatalf("second SaveAttempt: %v", err)
	}
	if _, err := ev.SaveAttempt(t.Context(), validAttempt(runB)); err != nil {
		t.Fatalf("other run SaveAttempt: %v", err)
	}

	rows, err := ev.ListAttempts(t.Context(), runA)
	if err != nil {
		t.Fatalf("ListAttempts: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("attempts = %d, want 2 (append-only, same run can fail twice)", len(rows))
	}
	if rows[0].AttemptID != first.AttemptID {
		t.Fatalf("order = %s first, want insertion order", rows[0].AttemptID)
	}
	if rows[1].UpstreamStatus != 0 || rows[1].UpstreamCode != "" {
		t.Fatalf("transport failure kept fake upstream fields: %+v", rows[1])
	}

	// 出库深拷贝：改返回值不能影响已存的流水。
	rows[0].Payload[0] = 'X'
	again, err := ev.ListAttempts(t.Context(), runA)
	if err != nil {
		t.Fatalf("ListAttempts again: %v", err)
	}
	if again[0].Payload[0] == 'X' {
		t.Fatal("ListAttempts returned a shared payload slice")
	}

	none, err := ev.ListAttempts(t.Context(), "no-such-run")
	if err != nil {
		t.Fatalf("ListAttempts unknown run: %v", err)
	}
	if len(none) != 0 {
		t.Fatalf("unknown run must list zero attempts, got %d", len(none))
	}
}

func TestMemoryEvidence_AttemptValidationAndForeignRun(t *testing.T) {
	m := newEvidenceQueue(t)
	ev := NewMemoryEvidence(m, MemoryOptions{Now: func() time.Time { return time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC) }})
	runID := enqueueEvidenceRun(t, m, "attempt-validation")

	bad := validAttempt(runID)
	bad.Payload = nil
	if _, err := ev.SaveAttempt(t.Context(), bad); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("invalid attempt err = %v, want ErrInvalidInput", err)
	}
	if _, err := ev.SaveAttempt(t.Context(), nil); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("nil attempt err = %v, want ErrInvalidInput", err)
	}
	orphan := validAttempt("no-such-run")
	if _, err := ev.SaveAttempt(t.Context(), orphan); !errors.Is(err, ErrJobNotFound) {
		t.Fatalf("orphan attempt err = %v, want ErrJobNotFound", err)
	}

	saved, err := ev.SaveAttempt(t.Context(), validAttempt(runID))
	if err != nil {
		t.Fatalf("SaveAttempt: %v", err)
	}
	dup := validAttempt(runID)
	dup.AttemptID = saved.AttemptID
	if _, err := ev.SaveAttempt(t.Context(), dup); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("duplicate attempt id err = %v, want ErrInvalidInput", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := ev.SaveAttempt(ctx, validAttempt(runID)); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled save err = %v, want context.Canceled", err)
	}
	if _, err := ev.ListAttempts(ctx, runID); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled list err = %v, want context.Canceled", err)
	}
}

// 失败尝试与证据是两块流水：证据表里查不到尝试，尝试表里查不到原文。
func TestMemoryEvidence_AttemptsAndEvidenceStaySeparate(t *testing.T) {
	m := newEvidenceQueue(t)
	ev := NewMemoryEvidence(m, MemoryOptions{Now: func() time.Time { return time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC) }})
	runID := enqueueEvidenceRun(t, m, "attempt-separation")

	if _, err := ev.SaveAttempt(t.Context(), validAttempt(runID)); err != nil {
		t.Fatalf("SaveAttempt: %v", err)
	}
	rows, err := ev.ListEvidence(t.Context(), runID)
	if err != nil {
		t.Fatalf("ListEvidence: %v", err)
	}
	if len(rows) != 0 {
		t.Fatalf("failed attempt leaked into the evidence table: %+v", rows)
	}
}
