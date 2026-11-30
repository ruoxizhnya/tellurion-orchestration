package queue

// ORCH-V2-P1A-REPLAY-JOB / ORCH-V2-P1C-CORRELATION-EVIDENCE 的存证腿。
//
// 证据是**只追加**的：同一次重放提交两次就是两条证据，同一次相关性调用记两回
// 也是两条——它不是幂等键，是审计流水。这里钉住三件事：
//   - 每种 kind 的必填坐标（相关性缺 `method_version` 必须红）；
//   - 上游响应按**原字节**存（`response_hash` = sha256(原字节)，不是重编码后的）；
//   - 证据只能指向真实存在的 run（与 PG 侧外键同口径）。

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

const evidenceDatasetHash = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

func newEvidenceQueue(t *testing.T) *Memory {
	t.Helper()
	return NewMemory(MemoryOptions{Now: func() time.Time { return time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC) }})
}

func enqueueEvidenceRun(t *testing.T, m *Memory, key string) string {
	t.Helper()
	rec := &RunRecord{IdempotencyKey: key, RequestJSON: json.RawMessage(`{"kernel":"go"}`)}
	job, _, err := m.Enqueue(t.Context(), rec)
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	return job.ID
}

func replayPayload(runID string) json.RawMessage {
	return json.RawMessage(`{"parent_run_id":"run-parent","child_run_id":"` + runID + `",
		"run_spec_hash":"` + strings.Repeat("a", 64) + `",
		"dataset_snapshot_hash":"` + evidenceDatasetHash + `",
		"risk_rules_hash":"","data_version":"dv-1",
		"dataset":{"frequency":"1d"},"params":{},"seed":42}`)
}

func correlationPayload(runID string) json.RawMessage {
	return json.RawMessage(`{"baseline_run_ids":["run-v1"],"candidate_run_id":"` + runID + `",
		"window":60,"threshold":0.5,"method_version":"pearson-v2"}`)
}

func TestPrepareEvidence_RejectsIncompleteCoordinates(t *testing.T) {
	const runID = "run-child"
	cases := []struct {
		name    string
		record  EvidenceRecord
		wantErr string
	}{
		{
			name: "unknown kind",
			record: EvidenceRecord{
				Kind: "other", RunID: runID, Payload: replayPayload(runID),
			},
			wantErr: "kind",
		},
		{
			name: "missing run id",
			record: EvidenceRecord{
				Kind: EvidenceKindReplay, Payload: replayPayload(runID),
			},
			wantErr: "run_id",
		},
		{
			name: "replay missing data_version",
			record: EvidenceRecord{
				Kind: EvidenceKindReplay, RunID: runID, ParentRunID: "run-parent",
				Payload: json.RawMessage(`{"parent_run_id":"run-parent","child_run_id":"run-child",
					"run_spec_hash":"h","dataset_snapshot_hash":"d","risk_rules_hash":"",
					"dataset":{},"params":{},"seed":1}`),
			},
			wantErr: "data_version",
		},
		{
			name: "replay child does not match run id",
			record: EvidenceRecord{
				Kind: EvidenceKindReplay, RunID: "another-run", ParentRunID: "run-parent",
				Payload: replayPayload(runID),
			},
			wantErr: "child_run_id",
		},
		{
			name: "correlation missing method_version",
			record: EvidenceRecord{
				Kind: EvidenceKindCorrelation, RunID: runID,
				Payload: json.RawMessage(`{"baseline_run_ids":["run-v1"],"candidate_run_id":"run-child",
					"window":60,"threshold":0.5}`),
			},
			wantErr: "method_version",
		},
		{
			name: "correlation without baselines",
			record: EvidenceRecord{
				Kind: EvidenceKindCorrelation, RunID: runID,
				Payload: json.RawMessage(`{"baseline_run_ids":[],"candidate_run_id":"run-child",
					"window":60,"threshold":0.5,"method_version":"v1"}`),
			},
			wantErr: "baseline_run_ids",
		},
		{
			name: "correlation window not positive",
			record: EvidenceRecord{
				Kind: EvidenceKindCorrelation, RunID: runID,
				Payload: json.RawMessage(`{"baseline_run_ids":["run-v1"],"candidate_run_id":"run-child",
					"window":0,"threshold":0.5,"method_version":"v1"}`),
			},
			wantErr: "window",
		},
		{
			name: "correlation candidate does not match run id",
			record: EvidenceRecord{
				Kind: EvidenceKindCorrelation, RunID: "another-run", Payload: correlationPayload(runID),
			},
			wantErr: "candidate_run_id",
		},
		{
			name: "nil payload",
			record: EvidenceRecord{
				Kind: EvidenceKindReplay, RunID: runID, ParentRunID: "run-parent",
			},
			wantErr: "payload",
		},
		{
			name: "payload not JSON",
			record: EvidenceRecord{
				Kind: EvidenceKindReplay, RunID: runID, ParentRunID: "run-parent",
				Payload: json.RawMessage(`{`),
			},
			wantErr: "payload",
		},
		{
			name: "payload not an object",
			record: EvidenceRecord{
				Kind: EvidenceKindReplay, RunID: runID, ParentRunID: "run-parent",
				Payload: json.RawMessage(`["x"]`),
			},
			wantErr: "payload must be a JSON object",
		},
		{
			name: "replay missing risk_rules_hash key",
			record: EvidenceRecord{
				Kind: EvidenceKindReplay, RunID: runID, ParentRunID: "run-parent",
				Payload: json.RawMessage(`{"parent_run_id":"run-parent","child_run_id":"run-child",
					"run_spec_hash":"h","dataset_snapshot_hash":"d","data_version":"v",
					"dataset":{},"params":{}}`),
			},
			wantErr: "risk_rules_hash",
		},
		{
			name: "replay dataset not an object",
			record: EvidenceRecord{
				Kind: EvidenceKindReplay, RunID: runID, ParentRunID: "run-parent",
				Payload: json.RawMessage(`{"parent_run_id":"run-parent","child_run_id":"run-child",
					"run_spec_hash":"h","dataset_snapshot_hash":"d","risk_rules_hash":"",
					"data_version":"v","dataset":["x"],"params":{}}`),
			},
			wantErr: "dataset",
		},
		{
			name: "replay params not an object",
			record: EvidenceRecord{
				Kind: EvidenceKindReplay, RunID: runID, ParentRunID: "run-parent",
				Payload: json.RawMessage(`{"parent_run_id":"run-parent","child_run_id":"run-child",
					"run_spec_hash":"h","dataset_snapshot_hash":"d","risk_rules_hash":"",
					"data_version":"v","dataset":{},"params":7}`),
			},
			wantErr: "params",
		},
		{
			name: "replay seed not a number",
			record: EvidenceRecord{
				Kind: EvidenceKindReplay, RunID: runID, ParentRunID: "run-parent",
				Payload: json.RawMessage(`{"parent_run_id":"run-parent","child_run_id":"run-child",
					"run_spec_hash":"h","dataset_snapshot_hash":"d","risk_rules_hash":"",
					"data_version":"v","dataset":{},"params":{},"seed":"x"}`),
			},
			wantErr: "seed",
		},
		{
			name: "replay seed is fractional",
			record: EvidenceRecord{
				Kind: EvidenceKindReplay, RunID: runID, ParentRunID: "run-parent",
				Payload: json.RawMessage(`{"parent_run_id":"run-parent","child_run_id":"run-child",
					"run_spec_hash":"h","dataset_snapshot_hash":"d","risk_rules_hash":"",
					"data_version":"v","dataset":{},"params":{},"seed":1.5}`),
			},
			wantErr: "seed",
		},
		{
			name: "replay hash is not text",
			record: EvidenceRecord{
				Kind: EvidenceKindReplay, RunID: runID, ParentRunID: "run-parent",
				Payload: json.RawMessage(`{"parent_run_id":"run-parent","child_run_id":"run-child",
					"run_spec_hash":7,"dataset_snapshot_hash":"d","risk_rules_hash":"",
					"data_version":"v","dataset":{},"params":{}}`),
			},
			wantErr: "run_spec_hash",
		},
		{
			name: "correlation baselines not an array",
			record: EvidenceRecord{
				Kind: EvidenceKindCorrelation, RunID: runID,
				Payload: json.RawMessage(`{"baseline_run_ids":"run-v1","candidate_run_id":"run-child",
					"window":60,"threshold":0.5,"method_version":"v1"}`),
				Response: json.RawMessage(`{}`),
			},
			wantErr: "baseline_run_ids",
		},
		{
			name: "correlation baseline id is empty",
			record: EvidenceRecord{
				Kind: EvidenceKindCorrelation, RunID: runID,
				Payload: json.RawMessage(`{"baseline_run_ids":[""],"candidate_run_id":"run-child",
					"window":60,"threshold":0.5,"method_version":"v1"}`),
				Response: json.RawMessage(`{}`),
			},
			wantErr: "empty ids",
		},
		{
			name: "correlation window is not an integer",
			record: EvidenceRecord{
				Kind: EvidenceKindCorrelation, RunID: runID,
				Payload: json.RawMessage(`{"baseline_run_ids":["run-v1"],"candidate_run_id":"run-child",
					"window":"60","threshold":0.5,"method_version":"v1"}`),
				Response: json.RawMessage(`{}`),
			},
			wantErr: "window",
		},
		{
			name: "correlation threshold missing",
			record: EvidenceRecord{
				Kind: EvidenceKindCorrelation, RunID: runID,
				Payload: json.RawMessage(`{"baseline_run_ids":["run-v1"],"candidate_run_id":"run-child",
					"window":60,"method_version":"v1"}`),
				Response: json.RawMessage(`{}`),
			},
			wantErr: "threshold",
		},
		{
			name: "correlation threshold not a number",
			record: EvidenceRecord{
				Kind: EvidenceKindCorrelation, RunID: runID,
				Payload: json.RawMessage(`{"baseline_run_ids":["run-v1"],"candidate_run_id":"run-child",
					"window":60,"threshold":"0.5","method_version":"v1"}`),
				Response: json.RawMessage(`{}`),
			},
			wantErr: "threshold",
		},
		{
			name: "correlation method_version not text",
			record: EvidenceRecord{
				Kind: EvidenceKindCorrelation, RunID: runID,
				Payload: json.RawMessage(`{"baseline_run_ids":["run-v1"],"candidate_run_id":"run-child",
					"window":60,"threshold":0.5,"method_version":7}`),
				Response: json.RawMessage(`{}`),
			},
			wantErr: "method_version",
		},
		{
			name: "correlation without response",
			record: EvidenceRecord{
				Kind: EvidenceKindCorrelation, RunID: runID, Payload: correlationPayload(runID),
			},
			wantErr: "response is required",
		},
		{
			name: "invalid response JSON",
			record: EvidenceRecord{
				Kind: EvidenceKindCorrelation, RunID: runID, Payload: correlationPayload(runID),
				Response: json.RawMessage(`{`),
			},
			wantErr: "valid JSON",
		},
		{
			name: "response hash mismatch",
			record: EvidenceRecord{
				Kind: EvidenceKindCorrelation, RunID: runID, Payload: correlationPayload(runID),
				Response: json.RawMessage(`{"method_version":"v1"}`), ResponseHash: strings.Repeat("0", 64),
			},
			wantErr: "response_hash",
		},
		{
			name: "missing parent_run_id",
			record: EvidenceRecord{
				Kind: EvidenceKindReplay, RunID: runID, ParentRunID: "run-parent",
				Payload: json.RawMessage(`{"child_run_id":"run-child","run_spec_hash":"h",
					"dataset_snapshot_hash":"d","risk_rules_hash":"","data_version":"v",
					"dataset":{},"params":{}}`),
			},
			wantErr: "parent_run_id",
		},
		{
			name: "parent_run_id mismatch",
			record: EvidenceRecord{
				Kind: EvidenceKindReplay, RunID: runID, ParentRunID: "run-parent",
				Payload: json.RawMessage(`{"parent_run_id":"another","child_run_id":"run-child",
					"run_spec_hash":"h","dataset_snapshot_hash":"d","risk_rules_hash":"",
					"data_version":"v","dataset":{},"params":{}}`),
			},
			wantErr: "parent_run_id",
		},
		{
			name: "missing child_run_id",
			record: EvidenceRecord{
				Kind: EvidenceKindReplay, RunID: runID, ParentRunID: "run-parent",
				Payload: json.RawMessage(`{"parent_run_id":"run-parent","run_spec_hash":"h",
					"dataset_snapshot_hash":"d","risk_rules_hash":"","data_version":"v",
					"dataset":{},"params":{}}`),
			},
			wantErr: "child_run_id",
		},
		{
			name: "empty run_spec_hash",
			record: EvidenceRecord{
				Kind: EvidenceKindReplay, RunID: runID, ParentRunID: "run-parent",
				Payload: json.RawMessage(`{"parent_run_id":"run-parent","child_run_id":"run-child",
					"run_spec_hash":"","dataset_snapshot_hash":"d","risk_rules_hash":"",
					"data_version":"v","dataset":{},"params":{}}`),
			},
			wantErr: "run_spec_hash",
		},
		{
			name: "missing dataset",
			record: EvidenceRecord{
				Kind: EvidenceKindReplay, RunID: runID, ParentRunID: "run-parent",
				Payload: json.RawMessage(`{"parent_run_id":"run-parent","child_run_id":"run-child",
					"run_spec_hash":"h","dataset_snapshot_hash":"d","risk_rules_hash":"",
					"data_version":"v","params":{}}`),
			},
			wantErr: "dataset",
		},
		{
			name: "correlation missing baselines key",
			record: EvidenceRecord{
				Kind: EvidenceKindCorrelation, RunID: runID,
				Payload: json.RawMessage(`{"candidate_run_id":"run-child","window":60,
					"threshold":0.5,"method_version":"v1"}`),
				Response: json.RawMessage(`{}`),
			},
			wantErr: "baseline_run_ids",
		},
		{
			name: "correlation missing window",
			record: EvidenceRecord{
				Kind: EvidenceKindCorrelation, RunID: runID,
				Payload: json.RawMessage(`{"baseline_run_ids":["run-v1"],"candidate_run_id":"run-child",
					"threshold":0.5,"method_version":"v1"}`),
				Response: json.RawMessage(`{}`),
			},
			wantErr: "window",
		},
		{
			name: "correlation missing candidate",
			record: EvidenceRecord{
				Kind: EvidenceKindCorrelation, RunID: runID,
				Payload: json.RawMessage(`{"baseline_run_ids":["run-v1"],"window":60,
					"threshold":0.5,"method_version":"v1"}`),
				Response: json.RawMessage(`{}`),
			},
			wantErr: "candidate_run_id",
		},
		{
			name: "correlation fractional window",
			record: EvidenceRecord{
				Kind: EvidenceKindCorrelation, RunID: runID,
				Payload: json.RawMessage(`{"baseline_run_ids":["run-v1"],"candidate_run_id":"run-child",
					"window":60.5,"threshold":0.5,"method_version":"v1"}`),
				Response: json.RawMessage(`{}`),
			},
			wantErr: "window must be an integer",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := tc.record
			err := PrepareEvidence(&rec)
			if !errors.Is(err, ErrInvalidInput) {
				t.Fatalf("err = %v, want ErrInvalidInput", err)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err = %q, want it to name %q", err, tc.wantErr)
			}
		})
	}
}

func TestPrepareEvidence_CanonicalizesPayloadAndHashesRawResponse(t *testing.T) {
	const runID = "run-child"
	// 上游原文带空格与自定义键序：hash 必须按原字节算，不能被重编码。
	resp := json.RawMessage(`{"pass": false, "method_version": "pearson-v2", "max_corr": 0.42}`)
	rec := &EvidenceRecord{
		Kind:     EvidenceKindCorrelation,
		RunID:    runID,
		Payload:  json.RawMessage(`{"method_version":"pearson-v2","threshold":0.5,"window":60,"candidate_run_id":"run-child","baseline_run_ids":["run-v1"]}`),
		Response: resp,
	}
	if err := PrepareEvidence(rec); err != nil {
		t.Fatalf("PrepareEvidence: %v", err)
	}
	sum := sha256.Sum256(resp)
	if rec.ResponseHash != hex.EncodeToString(sum[:]) {
		t.Fatalf("response_hash = %q, want sha256(raw response)", rec.ResponseHash)
	}
	if string(rec.Response) != string(resp) {
		t.Fatalf("response bytes were rewritten: %s", rec.Response)
	}
	// payload 归一到 canonical：身份只依赖内容、不依赖键序。
	want, err := Canonicalize(rec.Payload)
	if err != nil {
		t.Fatal(err)
	}
	if string(rec.Payload) != string(want) {
		t.Fatalf("payload = %s, want canonical %s", rec.Payload, want)
	}
	if rec.PayloadHash != hashBytes(want) {
		t.Fatalf("payload_hash = %q, want %q", rec.PayloadHash, hashBytes(want))
	}
}

func TestMemoryEvidence_AppendOnlyAndListedByRun(t *testing.T) {
	m := newEvidenceQueue(t)
	store := NewMemoryEvidence(m, MemoryOptions{Now: func() time.Time { return time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC) }})
	runID := enqueueEvidenceRun(t, m, "k1")

	first, err := store.SaveEvidence(t.Context(), &EvidenceRecord{
		Kind: EvidenceKindReplay, RunID: runID, ParentRunID: "run-parent",
		Payload: replayPayload(runID),
	})
	if err != nil {
		t.Fatalf("save first: %v", err)
	}
	// 同参数再提交一次（重放的意义）：两条证据，不是幂等命中。
	second, err := store.SaveEvidence(t.Context(), &EvidenceRecord{
		Kind: EvidenceKindReplay, RunID: runID, ParentRunID: "run-parent",
		Payload: replayPayload(runID),
	})
	if err != nil {
		t.Fatalf("save second: %v", err)
	}
	if first.EvidenceID == "" || second.EvidenceID == "" || first.EvidenceID == second.EvidenceID {
		t.Fatalf("evidence ids must be distinct and non-empty: %q / %q", first.EvidenceID, second.EvidenceID)
	}
	if first.PayloadHash != second.PayloadHash {
		t.Fatalf("same coordinates must hash the same: %q vs %q", first.PayloadHash, second.PayloadHash)
	}

	rows, err := store.ListEvidence(t.Context(), runID)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("evidence rows = %d, want 2", len(rows))
	}
	if rows[0].EvidenceID != first.EvidenceID || rows[1].EvidenceID != second.EvidenceID {
		t.Fatalf("list order = %q,%q, want insertion order", rows[0].EvidenceID, rows[1].EvidenceID)
	}
}

func TestPrepareEvidence_NilRecord(t *testing.T) {
	if err := PrepareEvidence(nil); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("err = %v, want ErrInvalidInput", err)
	}
}

func TestMemoryEvidence_UnknownRunIsRejected(t *testing.T) {
	m := newEvidenceQueue(t)
	store := NewMemoryEvidence(m)
	_, err := store.SaveEvidence(t.Context(), &EvidenceRecord{
		Kind: EvidenceKindReplay, RunID: "missing", ParentRunID: "run-parent",
		Payload: replayPayload("missing"),
	})
	if !errors.Is(err, ErrJobNotFound) {
		t.Fatalf("err = %v, want ErrJobNotFound", err)
	}
}

func TestMemoryEvidence_ListUnknownRunIsEmpty(t *testing.T) {
	store := NewMemoryEvidence(nil)
	rows, err := store.ListEvidence(t.Context(), "missing")
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(rows) != 0 {
		t.Fatalf("rows = %d, want 0", len(rows))
	}
}

func TestMemoryEvidence_DelegatesValidation(t *testing.T) {
	store := NewMemoryEvidence(nil)
	if _, err := store.SaveEvidence(t.Context(), nil); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("nil record err = %v, want ErrInvalidInput", err)
	}
	if _, err := store.SaveEvidence(t.Context(), &EvidenceRecord{
		Kind: EvidenceKindCorrelation, RunID: "r1",
		Payload: json.RawMessage(`{"baseline_run_ids":["a"],"candidate_run_id":"r1","window":5,"threshold":0.5}`),
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("missing method_version err = %v, want ErrInvalidInput", err)
	}
}

func TestEvidenceRecordCloneIsDeep(t *testing.T) {
	payload := json.RawMessage(`{"a":1}`)
	resp := json.RawMessage(`{"b":2}`)
	rec := EvidenceRecord{Payload: payload, Response: resp}
	clone := rec.Clone()
	clone.Payload[2] = 'X'
	clone.Response[2] = 'Y'
	if payload[2] == 'X' || resp[2] == 'Y' {
		t.Fatal("Clone must copy the payload / response slices")
	}
	if cloneEvidence(nil) != nil {
		t.Fatal("cloneEvidence(nil) must be nil")
	}
}

// 上下文中断必须在**写库之前**返回：取消的请求不该留下证据行。
func TestMemoryEvidence_HonoursContextCancellation(t *testing.T) {
	m := newEvidenceQueue(t)
	store := NewMemoryEvidence(m)
	runID := enqueueEvidenceRun(t, m, "k-cancel")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if _, err := store.SaveEvidence(ctx, &EvidenceRecord{
		Kind: EvidenceKindReplay, RunID: runID, ParentRunID: "run-parent",
		Payload: replayPayload(runID),
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("save err = %v, want context.Canceled", err)
	}
	if _, err := store.ListEvidence(ctx, runID); !errors.Is(err, context.Canceled) {
		t.Fatalf("list err = %v, want context.Canceled", err)
	}
}

// 已存在的 run 但 payload 的分歧：验证 PrepareEvidence 的 error 会原样冒出来，
// 而不是被存储层吞掉（两套实现同一个报错）。
func TestMemoryEvidence_ReturnsValidationErrors(t *testing.T) {
	m := newEvidenceQueue(t)
	store := NewMemoryEvidence(m)
	runID := enqueueEvidenceRun(t, m, "k-invalid")
	_, err := store.SaveEvidence(t.Context(), &EvidenceRecord{
		Kind: EvidenceKindReplay, RunID: runID, ParentRunID: "run-parent",
		Payload: json.RawMessage(`{"parent_run_id":"run-parent","child_run_id":"` + runID + `"}`),
	})
	if !errors.Is(err, ErrInvalidInput) || !strings.Contains(err.Error(), "run_spec_hash") {
		t.Fatalf("err = %v, want ErrInvalidInput naming run_spec_hash", err)
	}
}

// 幂等键冲突不影响证据：证据只按 evidence_id 唯一。
func TestMemoryEvidence_DuplicateIDIsRejected(t *testing.T) {
	m := newEvidenceQueue(t)
	store := NewMemoryEvidence(m)
	runID := enqueueEvidenceRun(t, m, "k-dupe")
	rec := &EvidenceRecord{
		EvidenceID: "fixed", Kind: EvidenceKindReplay, RunID: runID,
		ParentRunID: "run-parent", Payload: replayPayload(runID),
	}
	if _, err := store.SaveEvidence(t.Context(), rec); err != nil {
		t.Fatalf("first save: %v", err)
	}
	if _, err := store.SaveEvidence(t.Context(), rec); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("duplicate id err = %v, want ErrInvalidInput", err)
	}
}
