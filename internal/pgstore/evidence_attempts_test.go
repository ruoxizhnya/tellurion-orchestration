package pgstore_test

// `run.evidence_attempts` 的 PG 腿（ORCH-V2-P1C 口径澄清）：与 internal/queue 的
// 尝试留痕同一批语义，外加两条只有真库才测得到的约束——
//   - `upstream_status` 拿不到时是 NULL、读回 0（不是伪造一个上游状态码）；
//   - 表级 CHECK 只允许 `status='failed'`：绕过 port 直接 INSERT 也必须被库挡住。

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"tellurion-orchestration/internal/pgstore"
	"tellurion-orchestration/internal/queue"
)

func pgAttempt(runID, code string) *queue.EvidenceAttempt {
	return &queue.EvidenceAttempt{
		Kind:           queue.EvidenceKindCorrelation,
		RunID:          runID,
		Status:         queue.EvidenceAttemptFailed,
		ErrorCode:      code,
		UpstreamStatus: 409,
		UpstreamCode:   "run_result_incomplete",
		Payload: []byte(`{"baseline_run_ids":["run-v1"],"candidate_run_id":"` + runID + `",
			"window":60,"threshold":0.5}`),
	}
}

func TestPGEvidenceAttempt_SaveListVerbatim(t *testing.T) {
	store := newStore(t)
	ctx := t.Context()
	evidence := store.Evidence()
	runID := pgEvidenceRun(t, ctx, store, "k-attempt")

	saved, err := evidence.SaveAttempt(ctx, pgAttempt(runID, "correlation_upstream_failed"))
	if err != nil {
		t.Fatalf("save: %v", err)
	}
	if saved.AttemptID == "" || saved.CreatedAt.IsZero() {
		t.Fatalf("saved = %+v", saved)
	}

	rows, err := evidence.ListAttempts(ctx, runID)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("rows = %d, want 1", len(rows))
	}
	got := rows[0]
	if got.Status != queue.EvidenceAttemptFailed || got.ErrorCode != "correlation_upstream_failed" {
		t.Fatalf("row = %+v", got)
	}
	if got.UpstreamStatus != 409 || got.UpstreamCode != "run_result_incomplete" {
		t.Fatalf("upstream facts lost: %+v", got)
	}
	if got.PayloadHash == "" || !strings.Contains(string(got.Payload), `"candidate_run_id"`) {
		t.Fatalf("payload coordinates not stored: %+v", got)
	}
}

// 传输层失败没有上游响应：写 0/空 ⇒ 读回 0/空（NULL 往返不伪造状态码）。
func TestPGEvidenceAttempt_TransportFailureKeepsNoUpstreamFields(t *testing.T) {
	store := newStore(t)
	ctx := t.Context()
	runID := pgEvidenceRun(t, ctx, store, "k-attempt-transport")
	rec := pgAttempt(runID, "correlation_upstream_failed")
	rec.UpstreamStatus = 0
	rec.UpstreamCode = ""

	if _, err := store.Evidence().SaveAttempt(ctx, rec); err != nil {
		t.Fatalf("save: %v", err)
	}
	rows, err := store.Evidence().ListAttempts(ctx, runID)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(rows) != 1 || rows[0].UpstreamStatus != 0 || rows[0].UpstreamCode != "" {
		t.Fatalf("transport failure must not invent upstream fields: %+v", rows)
	}
}

func TestPGEvidenceAttempt_AppendOnly(t *testing.T) {
	store := newStore(t)
	ctx := t.Context()
	runID := pgEvidenceRun(t, ctx, store, "k-attempt-append")

	for i := 0; i < 2; i++ {
		if _, err := store.Evidence().SaveAttempt(ctx, pgAttempt(runID, "correlation_upstream_failed")); err != nil {
			t.Fatalf("save %d: %v", i, err)
		}
	}
	rows, err := store.Evidence().ListAttempts(ctx, runID)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("rows = %d, want 2 (attempts are append-only)", len(rows))
	}
	if rows[0].AttemptID == rows[1].AttemptID {
		t.Fatal("append must mint distinct attempt ids")
	}
}

func TestPGEvidenceAttempt_RejectsUnknownRunAndInvalidShapes(t *testing.T) {
	store := newStore(t)
	ctx := t.Context()
	evidence := store.Evidence()

	if _, err := evidence.SaveAttempt(ctx, pgAttempt("missing", "correlation_upstream_failed")); !errors.Is(err, queue.ErrJobNotFound) {
		t.Fatalf("unknown run err = %v, want ErrJobNotFound", err)
	}

	runID := pgEvidenceRun(t, ctx, store, "k-attempt-invalid")
	bad := pgAttempt(runID, " ")
	if _, err := evidence.SaveAttempt(ctx, bad); !errors.Is(err, queue.ErrInvalidInput) {
		t.Fatalf("missing error_code err = %v, want ErrInvalidInput", err)
	}
	bad = pgAttempt(runID, "correlation_upstream_failed")
	bad.Status = "succeeded"
	if _, err := evidence.SaveAttempt(ctx, bad); !errors.Is(err, queue.ErrInvalidInput) {
		t.Fatalf("status outside failed err = %v, want ErrInvalidInput", err)
	}

	rec := pgAttempt(runID, "correlation_upstream_failed")
	rec.AttemptID = "fixed-attempt"
	if _, err := evidence.SaveAttempt(ctx, rec); err != nil {
		t.Fatalf("first save: %v", err)
	}
	if _, err := evidence.SaveAttempt(ctx, rec); !errors.Is(err, queue.ErrInvalidInput) {
		t.Fatalf("duplicate attempt id err = %v, want ErrInvalidInput", err)
	}
}

// 库层守卫：绕过 port 直接 INSERT 一个非 failed 的尝试，CHECK 必须挡住
// （port 的入参校验只是第一道；表本身也不接受「成功的尝试」）。
func TestPGEvidenceAttempt_TableRefusesNonFailedStatus(t *testing.T) {
	store := newStore(t)
	ctx := t.Context()
	runID := pgEvidenceRun(t, ctx, store, "k-attempt-check")

	_, err := store.Pool().Exec(ctx, `
		INSERT INTO run.evidence_attempts
			(attempt_id, kind, run_id, status, error_code, payload_json, payload_canonical, payload_hash)
		VALUES ('direct', 'correlation', $1, 'succeeded', 'x', '{}'::jsonb, '{}', $2)`, runID, strings.Repeat("a", 64))
	if err == nil {
		t.Fatal("table accepted a non-failed attempt; the CHECK is missing")
	}
}

func TestPGEvidenceAttempt_KeepsCallerCreatedAtAndRejectsCanceled(t *testing.T) {
	store := newStore(t)
	ctx := t.Context()
	runID := pgEvidenceRun(t, ctx, store, "k-attempt-created")
	at := time.Date(2026, 11, 30, 9, 0, 0, 0, time.UTC)
	rec := pgAttempt(runID, "correlation_upstream_failed")
	rec.CreatedAt = at

	saved, err := store.Evidence().SaveAttempt(ctx, rec)
	if err != nil {
		t.Fatalf("save: %v", err)
	}
	if !saved.CreatedAt.Equal(at) {
		t.Fatalf("created_at = %s, want %s", saved.CreatedAt, at)
	}

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := store.Evidence().SaveAttempt(canceled, rec); !errors.Is(err, context.Canceled) {
		t.Fatalf("save err = %v, want context.Canceled", err)
	}
	if _, err := store.Evidence().ListAttempts(canceled, runID); !errors.Is(err, context.Canceled) {
		t.Fatalf("list err = %v, want context.Canceled", err)
	}
	if _, err := store.Evidence().SaveAttempt(ctx, nil); !errors.Is(err, queue.ErrInvalidInput) {
		t.Fatalf("nil attempt err = %v, want ErrInvalidInput", err)
	}
}

// 池关闭后读写都必须冒错，不得回空结果假装「没失败过」。
// 这里自开一个 store：关掉共享 harness 的池会把同包后续用例一起打红。
func TestPGEvidenceAttempt_QueryFailureIsReported(t *testing.T) {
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

	if _, err := evidence.ListAttempts(t.Context(), "run"); err == nil {
		t.Fatal("list on a closed pool must fail")
	}
	if _, err := evidence.SaveAttempt(t.Context(), pgAttempt("run", "x")); err == nil {
		t.Fatal("save on a closed pool must fail")
	}
}
