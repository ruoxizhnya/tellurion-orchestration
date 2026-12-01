package replay_test

// ORCH-V2-P1A-REPLAY-JOB 的提交腿（service 层）：展开 → 入队 → 落证据。
//
// 这里钉住两条纪律：
//   - 同参数提交两次 = 两条 run + 两条证据（重放不是幂等键）；
//   - 子 run 的 `max_attempts` 恒为 1：失败就是失败，不静默重试（工单 ③）。

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"tellurion-orchestration/internal/plan"
	"tellurion-orchestration/internal/queue"
	"tellurion-orchestration/internal/replay"
)

const (
	svcDatasetHash = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	svcSpec        = `{"strategy":"momentum","seed":42,"start_date":"2024-01-02","end_date":"2024-12-31"}`
)

func newReplayService(t *testing.T) (*replay.Service, *queue.Memory, *queue.MemoryEvidence) {
	t.Helper()
	now := func() time.Time { return time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC) }
	jobs := queue.NewMemory(queue.MemoryOptions{Now: now})
	evidence := queue.NewMemoryEvidence(jobs, queue.MemoryOptions{Now: now})
	// 每次提交都要新的幂等键随机段：固定值会把第二次提交压成幂等命中，
	// 那与「同参数可再次提交」正好相反。
	var seq int
	svc := replay.New(jobs, evidence, replay.Options{NewID: func() string {
		seq++
		return "replay-key-" + strconv.Itoa(seq)
	}})
	return svc, jobs, evidence
}

func svcRequest() plan.ReplayRequest {
	return plan.ReplayRequest{
		ParentRunID: "run-parent",
		RunSpec:     json.RawMessage(svcSpec),
		Dataset: plan.ReplayDataset{
			SnapshotHash: svcDatasetHash,
			DataVersion:  "1d:2026-11-29+1250=987654#c=3f2a",
			Identity:     json.RawMessage(`{"universe":["600000.SH"]}`),
		},
		RiskRulesHash: "risk-hash",
		Params:        json.RawMessage(`{"window":20}`),
	}
}

func TestServiceSubmit_EnqueuesChildAndStoresEvidence(t *testing.T) {
	svc, jobs, evidence := newReplayService(t)
	ctx := t.Context()

	res, err := svc.Submit(ctx, svcRequest())
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	if res.RunID == "" || res.ParentRunID != "run-parent" || res.EvidenceID == "" {
		t.Fatalf("result = %+v", res)
	}

	job, err := jobs.Get(ctx, res.RunID)
	if err != nil {
		t.Fatalf("get child: %v", err)
	}
	// 重放不静默重试：租约过期一次就判失败，不回到 pending。
	if job.MaxAttempts != 1 {
		t.Fatalf("max_attempts = %d, want 1", job.MaxAttempts)
	}
	if string(job.RequestJSON) != string(mustCanonical(t, svcSpec)) {
		t.Fatalf("child request = %s, want the original run_spec", job.RequestJSON)
	}
	if !strings.HasPrefix(job.IdempotencyKey, "replay:") {
		t.Fatalf("idempotency key = %q, want replay: prefix", job.IdempotencyKey)
	}

	rows, err := evidence.ListEvidence(ctx, res.RunID)
	if err != nil {
		t.Fatalf("list evidence: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("evidence rows = %d, want 1", len(rows))
	}
	if rows[0].Kind != queue.EvidenceKindReplay || rows[0].ParentRunID != "run-parent" {
		t.Fatalf("evidence = %+v", rows[0])
	}
}

func TestServiceSubmit_SameParamsTwiceMakesTwoTasks(t *testing.T) {
	svc, jobs, evidence := newReplayService(t)
	ctx := t.Context()

	first, err := svc.Submit(ctx, svcRequest())
	if err != nil {
		t.Fatalf("first: %v", err)
	}
	second, err := svc.Submit(ctx, svcRequest())
	if err != nil {
		t.Fatalf("second: %v", err)
	}
	if first.RunID == second.RunID {
		t.Fatalf("same params must be re-submittable: both runs are %q", first.RunID)
	}
	if first.RunSpecHash != second.RunSpecHash {
		t.Fatalf("same run_spec must hash the same: %q vs %q", first.RunSpecHash, second.RunSpecHash)
	}
	for _, id := range []string{first.RunID, second.RunID} {
		if _, err := jobs.Get(ctx, id); err != nil {
			t.Fatalf("run %s: %v", id, err)
		}
		if rows, _ := evidence.ListEvidence(ctx, id); len(rows) != 1 {
			t.Fatalf("run %s has %d evidence rows, want 1", id, len(rows))
		}
	}
}

func TestServiceSubmit_RejectsIncompleteInputBeforeEnqueue(t *testing.T) {
	svc, jobs, _ := newReplayService(t)
	req := svcRequest()
	req.Dataset.SnapshotHash = ""
	if _, err := svc.Submit(t.Context(), req); !errors.Is(err, plan.ErrInvalidRequest) {
		t.Fatalf("err = %v, want plan.ErrInvalidRequest", err)
	}
	if got := len(listRuns(t, jobs)); got != 0 {
		t.Fatalf("queued runs = %d, want 0 (validation happens before enqueue)", got)
	}
}

// failingEvidence 只用来验证「入队成功但证据没落」不会被静默吞掉。
type failingEvidence struct{}

func (failingEvidence) SaveEvidence(context.Context, *queue.EvidenceRecord) (*queue.EvidenceRecord, error) {
	return nil, errors.New("disk full")
}

func (failingEvidence) ListEvidence(context.Context, string) ([]*queue.EvidenceRecord, error) {
	return nil, nil
}

func (failingEvidence) ListEvidenceBySubject(context.Context, string, string) ([]*queue.EvidenceRecord, error) {
	return nil, nil
}

func (failingEvidence) SaveAttempt(context.Context, *queue.EvidenceAttempt) (*queue.EvidenceAttempt, error) {
	return nil, errors.New("disk full")
}

func (failingEvidence) ListAttempts(context.Context, string) ([]*queue.EvidenceAttempt, error) {
	return nil, nil
}

func TestServiceSubmit_EvidenceFailureIsLoud(t *testing.T) {
	now := func() time.Time { return time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC) }
	jobs := queue.NewMemory(queue.MemoryOptions{Now: now})
	svc := replay.New(jobs, failingEvidence{}, replay.Options{})

	_, err := svc.Submit(t.Context(), svcRequest())
	if !errors.Is(err, replay.ErrEvidenceNotStored) {
		t.Fatalf("err = %v, want ErrEvidenceNotStored", err)
	}
	// 入队已经成功：报错必须点名那条 run，运维才能凭它补证（不静默、不回滚）。
	if got := len(listRuns(t, jobs)); got != 1 {
		t.Fatalf("queued runs = %d, want 1 (run was enqueued)", got)
	}
	if !strings.Contains(err.Error(), "run") {
		t.Fatalf("err = %q, want it to name the enqueued run", err)
	}
}

func TestNewRequiresDependencies(t *testing.T) {
	jobs := queue.NewMemory(queue.MemoryOptions{})
	evidence := queue.NewMemoryEvidence(jobs)
	for name, fn := range map[string]func(){
		"nil jobs":     func() { replay.New(nil, evidence) },
		"nil evidence": func() { replay.New(jobs, nil) },
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("New must panic on nil dependency")
				}
			}()
			fn()
		})
	}
}

func mustCanonical(t *testing.T, raw string) json.RawMessage {
	t.Helper()
	out, err := queue.Canonicalize(json.RawMessage(raw))
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func listRuns(t *testing.T, jobs *queue.Memory) []*queue.RunRecord {
	t.Helper()
	rows, err := jobs.List(t.Context(), queue.ListFilter{})
	if err != nil {
		t.Fatalf("list runs: %v", err)
	}
	return rows
}

// stubEnqueuer 用来钉住两种队列故障：Enqueue 报错、Enqueue 回空记录。
type stubEnqueuer struct {
	job *queue.RunRecord
	err error
}

func (s stubEnqueuer) Enqueue(context.Context, *queue.RunRecord) (*queue.RunRecord, bool, error) {
	return s.job, false, s.err
}

func TestServiceSubmit_QueueFailuresArePropagated(t *testing.T) {
	evidence := queue.NewMemoryEvidence(nil)

	boom := replay.New(stubEnqueuer{err: errors.New("queue down")}, evidence)
	if _, err := boom.Submit(t.Context(), svcRequest()); err == nil || !strings.Contains(err.Error(), "queue down") {
		t.Fatalf("enqueue error = %v, want it propagated", err)
	}

	// 队列回了空记录：没有 run id 就没有证据主体，必须 fail-loud。
	empty := replay.New(stubEnqueuer{}, evidence)
	if _, err := empty.Submit(t.Context(), svcRequest()); !errors.Is(err, replay.ErrEvidenceNotStored) {
		t.Fatalf("empty record err = %v, want ErrEvidenceNotStored", err)
	}
}
