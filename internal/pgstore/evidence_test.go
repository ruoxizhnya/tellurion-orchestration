package pgstore_test

// `run.run_evidence` 的 PG 腿：与 internal/queue/evidence_test.go 同一批语义
// （只追加 / 未知 run 拒写 / 坐标必填 / 上游原文按原字节回读），外加 JSONB 与
// TEXT 两列共存的往返断言。
//
// 无库即 skip（CI 无库时的预期状态）；收工结论必须带真库输出。

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"tellurion-orchestration/internal/pgstore"
	"tellurion-orchestration/internal/queue"
)

func pgEvidenceRun(t *testing.T, ctx context.Context, store *pgstore.Store, key string) string {
	t.Helper()
	run, _, err := store.Queue(nil, pgstore.Options{}).Enqueue(ctx, &queue.RunRecord{
		IdempotencyKey: key,
		RequestJSON:    json.RawMessage(`{"kernel":"go"}`),
	})
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	return run.ID
}

func pgCorrelationPayload(runID string) json.RawMessage {
	return json.RawMessage(`{"baseline_run_ids":["run-v1"],"candidate_run_id":"` + runID + `",
		"window":60,"threshold":0.5,"method_version":"pearson-v2"}`)
}

func TestPGEvidence_SaveListVerbatim(t *testing.T) {
	store := newStore(t)
	ctx := t.Context()
	evidence := store.Evidence()
	runID := pgEvidenceRun(t, ctx, store, "k-evidence")

	// 上游原文带空格与非规范键序：必须原字节回读（不被 JSONB 规范化）。
	resp := json.RawMessage(`{"pass": false, "method_version": "pearson-v2"}`)
	saved, err := evidence.SaveEvidence(ctx, &queue.EvidenceRecord{
		Kind:     queue.EvidenceKindCorrelation,
		RunID:    runID,
		Payload:  pgCorrelationPayload(runID),
		Response: resp,
	})
	if err != nil {
		t.Fatalf("save: %v", err)
	}
	sum := sha256.Sum256(resp)
	if saved.ResponseHash != hex.EncodeToString(sum[:]) {
		t.Fatalf("response_hash = %q, want sha256(raw response)", saved.ResponseHash)
	}
	if saved.EvidenceID == "" || saved.CreatedAt.IsZero() {
		t.Fatalf("saved = %+v", saved)
	}

	rows, err := evidence.ListEvidence(ctx, runID)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("rows = %d, want 1", len(rows))
	}
	if !bytes.Equal(rows[0].Response, resp) {
		t.Fatalf("response bytes = %s, want %s", rows[0].Response, resp)
	}
	// 身份读 TEXT 锚点：字节必须与写进去的 canonical 一致。
	canonical, err := queue.Canonicalize(rows[0].Payload)
	if err != nil {
		t.Fatalf("payload: %v", err)
	}
	if !bytes.Equal(rows[0].Payload, canonical) {
		t.Fatalf("payload is not canonical: %s", rows[0].Payload)
	}
	if rows[0].PayloadHash == "" || rows[0].Kind != queue.EvidenceKindCorrelation {
		t.Fatalf("row = %+v", rows[0])
	}
}

func TestPGEvidence_AppendOnly(t *testing.T) {
	store := newStore(t)
	ctx := t.Context()
	evidence := store.Evidence()
	runID := pgEvidenceRun(t, ctx, store, "k-evidence-append")

	for i := 0; i < 2; i++ {
		if _, err := evidence.SaveEvidence(ctx, &queue.EvidenceRecord{
			Kind:     queue.EvidenceKindCorrelation,
			RunID:    runID,
			Payload:  pgCorrelationPayload(runID),
			Response: json.RawMessage(`{"method_version":"pearson-v2"}`),
		}); err != nil {
			t.Fatalf("save %d: %v", i, err)
		}
	}
	rows, err := evidence.ListEvidence(ctx, runID)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("rows = %d, want 2 (evidence is append-only)", len(rows))
	}
	if rows[0].PayloadHash != rows[1].PayloadHash {
		t.Fatalf("same coordinates must hash the same")
	}
}

func TestPGEvidence_RejectsUnknownRunAndIncompleteCoordinates(t *testing.T) {
	store := newStore(t)
	ctx := t.Context()
	evidence := store.Evidence()

	payload := json.RawMessage(`{"baseline_run_ids":["a"],"candidate_run_id":"missing","window":5,
		"threshold":0.5,"method_version":"v1"}`)
	_, err := evidence.SaveEvidence(ctx, &queue.EvidenceRecord{
		Kind: queue.EvidenceKindCorrelation, RunID: "missing", Payload: payload,
		Response: json.RawMessage(`{}`),
	})
	if !errors.Is(err, queue.ErrJobNotFound) {
		t.Fatalf("unknown run err = %v, want ErrJobNotFound", err)
	}

	runID := pgEvidenceRun(t, ctx, store, "k-evidence-invalid")
	_, err = evidence.SaveEvidence(ctx, &queue.EvidenceRecord{
		Kind:  queue.EvidenceKindCorrelation,
		RunID: runID,
		Payload: json.RawMessage(`{"baseline_run_ids":["a"],"candidate_run_id":"` + runID + `",
			"window":5,"threshold":0.5}`),
		Response: json.RawMessage(`{}`),
	})
	if !errors.Is(err, queue.ErrInvalidInput) || !strings.Contains(err.Error(), "method_version") {
		t.Fatalf("missing method_version err = %v, want ErrInvalidInput naming method_version", err)
	}

	// 重复 evidence_id：不静默覆盖（证据是流水，不是 upsert 面）。
	rec := &queue.EvidenceRecord{
		EvidenceID: "fixed-evidence",
		Kind:       queue.EvidenceKindCorrelation,
		RunID:      runID,
		Payload:    pgCorrelationPayload(runID),
		Response:   json.RawMessage(`{"method_version":"v1"}`),
	}
	if _, err := evidence.SaveEvidence(ctx, rec); err != nil {
		t.Fatalf("first save: %v", err)
	}
	if _, err := evidence.SaveEvidence(ctx, rec); !errors.Is(err, queue.ErrInvalidInput) {
		t.Fatalf("duplicate id err = %v, want ErrInvalidInput", err)
	}
}

// 取消的请求与空入参在 SQL 之前就被拒：不给库留半条证据。
func TestPGEvidence_RejectsCanceledContextAndNilRecord(t *testing.T) {
	store := newStore(t)
	evidence := store.Evidence()
	if _, err := evidence.SaveEvidence(t.Context(), nil); !errors.Is(err, queue.ErrInvalidInput) {
		t.Fatalf("nil record err = %v, want ErrInvalidInput", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := evidence.SaveEvidence(ctx, &queue.EvidenceRecord{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("save err = %v, want context.Canceled", err)
	}
	if _, err := evidence.ListEvidence(ctx, "run"); !errors.Is(err, context.Canceled) {
		t.Fatalf("list err = %v, want context.Canceled", err)
	}
}

// 调用方给的 created_at 原样保留（UTC）：证据时间是留痕的一部分，不由读侧改写。
func TestPGEvidence_KeepsCallerCreatedAt(t *testing.T) {
	store := newStore(t)
	ctx := t.Context()
	runID := pgEvidenceRun(t, ctx, store, "k-created-at")
	at := time.Date(2026, 11, 30, 8, 30, 0, 0, time.UTC)

	saved, err := store.Evidence().SaveEvidence(ctx, &queue.EvidenceRecord{
		Kind:      queue.EvidenceKindCorrelation,
		RunID:     runID,
		Payload:   pgCorrelationPayload(runID),
		Response:  json.RawMessage(`{"method_version":"v1"}`),
		CreatedAt: at,
	})
	if err != nil {
		t.Fatalf("save: %v", err)
	}
	if !saved.CreatedAt.Equal(at) {
		t.Fatalf("created_at = %s, want %s", saved.CreatedAt, at)
	}
}

// 库不可用（池已关闭）时两件事都必须冒错，不得回空结果假装「没有证据」。
func TestPGEvidence_QueryFailureIsReported(t *testing.T) {
	dsn := os.Getenv("ORCHESTRATION_TEST_DSN")
	if dsn == "" {
		t.Skip("ORCHESTRATION_TEST_DSN is not set")
	}
	store, err := pgstore.Open(t.Context(), dsn)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	evidence := store.Evidence()
	store.Pool().Close()

	if _, err := evidence.ListEvidence(t.Context(), "run"); err == nil {
		t.Fatal("list on a closed pool must fail")
	}
	if _, err := evidence.SaveEvidence(t.Context(), &queue.EvidenceRecord{
		Kind: queue.EvidenceKindCorrelation, RunID: "run",
		Payload:  pgCorrelationPayload("run"),
		Response: json.RawMessage(`{"method_version":"v1"}`),
	}); err == nil {
		t.Fatal("save on a closed pool must fail")
	}
}
