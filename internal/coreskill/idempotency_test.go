package coreskill_test

// 幂等入口（core `c05784a`）在本仓这一侧的两条判据：
//
//  1. 每次调用都带 `Idempotency-Key`，值是 job id 的派生（重试之间恒定）；
//  2. 「第一次失败、第二次成功」时 core 只建了**一个** run —— 第二次是重放
//     （`Idempotent-Replay: true`），不是新跑一遍。
//
// 这里用一个**有状态的假 core** 模拟真入口的语义：键 → run 的映射在服务端，
// 第一次请求在建出 run 之后掐断连接（模拟超时 / 连接中断），第二次同键请求必须
// 拿回同一个 run。

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"tellurion-orchestration/internal/coreskill"
	"tellurion-orchestration/internal/queue"
)

// fakeCore 是「同键同 run」的最小实现：只认键，不认口径（口径差异由 core 的
// 用例覆盖；本仓只需要证明「重试没有变成新建」）。
type fakeCore struct {
	mu     sync.Mutex
	runs   map[string]string // idempotency key → run id
	seq    int
	keys   []string // 每次请求收到的键（按到达顺序）
	aborts int      // 还有几次请求要在「建 run 之后」掐断连接
}

func newFakeCore(aborts int) *fakeCore {
	return &fakeCore{runs: map[string]string{}, aborts: aborts}
}

func (f *fakeCore) handler(t *testing.T) http.HandlerFunc {
	t.Helper()
	return func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get("Idempotency-Key")

		f.mu.Lock()
		f.keys = append(f.keys, key)
		runID, seen := f.runs[key]
		if !seen {
			f.seq++
			runID = "core-run-" + string(rune('0'+f.seq))
			f.runs[key] = runID
		}
		abort := f.aborts > 0
		if abort {
			f.aborts--
		}
		replay := seen
		f.mu.Unlock()

		if abort {
			// 建了 run 但没把响应送到调用方：正是「重试才需要幂等」的那种失败。
			panic(http.ErrAbortHandler)
		}
		if replay {
			w.Header().Set("Idempotent-Replay", "true")
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"` + runID + `","status":"completed"}`))
	}
}

func (f *fakeCore) createdRuns() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.runs)
}

func (f *fakeCore) seenKeys() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.keys...)
}

// TestExecuteSendsIdempotencyKeyDerivedFromJobID 钉住键的形状与重放标记的解析。
func TestExecuteSendsIdempotencyKeyDerivedFromJobID(t *testing.T) {
	var gotKey string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotKey = r.Header.Get("Idempotency-Key")
		w.Header().Set("Idempotent-Replay", "true")
		_, _ = w.Write([]byte(`{"id":"core-run-1","status":"completed"}`))
	}))
	defer srv.Close()

	client, err := coreskill.New(srv.URL)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	outcome, err := client.Execute(context.Background(), queue.SkillJob{
		ID:           "0123456789abcdef0123456789abcdef",
		LockedParams: []byte(`{}`),
		RequestJSON:  []byte(`{}`),
	})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}

	want := coreskill.IdempotencyKeyFor("0123456789abcdef0123456789abcdef")
	if gotKey != want {
		t.Fatalf("Idempotency-Key = %q, want %q", gotKey, want)
	}
	// 前缀区分用途，与 core 自己的 `core-backtest:` 同一风格：裸键会和别的提交方互撞。
	if !strings.HasPrefix(gotKey, "skill-job:") {
		t.Fatalf("Idempotency-Key = %q, want a `skill-job:` prefix", gotKey)
	}
	if !outcome.Replayed {
		t.Fatal("outcome.Replayed = false, want true（core 回了 Idempotent-Replay: true）")
	}
	if outcome.CoreRunID != "core-run-1" {
		t.Fatalf("core_run_id = %q, want core-run-1", outcome.CoreRunID)
	}
}

// TestHostRetryCreatesSingleCoreRun 是本单的判据：第一次超时、第二次成功，
// core 侧只有**一个** run（第二次是重放，不是新建）。
func TestHostRetryCreatesSingleCoreRun(t *testing.T) {
	core := newFakeCore(1) // 第一次请求：建 run 后掐断连接
	srv := httptest.NewServer(core.handler(t))
	defer srv.Close()

	client, err := coreskill.New(srv.URL)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	ctx := context.Background()
	store := queue.NewMemorySkills(queue.MemoryOptions{
		Now: func() time.Time { return time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC) },
	})
	job, created, err := store.EnqueueSkill(ctx, queue.SkillJobInput{
		IdempotencyKey: "skill-run-idem",
		SkillName:      "grid-search",
		SkillVersion:   "1.2.0",
		LockedParams:   []byte(`{"fill_timing":"next_open","slippage_rate":0.00030,"commission_rate":0.0001}`),
		Request:        []byte(`{"strategy_id":"s-1","universe":"600000.SH","start_date":"2026-01-01"}`),
		SubmittedBy:    "svc-core",
	})
	if err != nil || !created {
		t.Fatalf("EnqueueSkill = %v / created=%v", err, created)
	}

	host := queue.NewSkillHost(store, client, queue.SkillHostOptions{
		WorkerID: "w-skill",
		Lease:    time.Minute,
		Now:      func() time.Time { return time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC) },
	})

	// 第一轮：core 建出 run 之后掐断连接 → 传输层失败 → 回 pending、attempts=1。
	if _, err := host.RunOnce(ctx); err != nil {
		t.Fatalf("first RunOnce: %v", err)
	}
	afterFirst, err := store.GetSkill(ctx, job.ID)
	if err != nil {
		t.Fatalf("GetSkill: %v", err)
	}
	if afterFirst.Status != queue.RunPending || afterFirst.Attempts != 1 {
		t.Fatalf("after first attempt = %s/attempts=%d, want pending/1", afterFirst.Status, afterFirst.Attempts)
	}

	// 第二轮：同键 → core 回重放（同一个 run），任务落 completed。
	if _, err := host.RunOnce(ctx); err != nil {
		t.Fatalf("second RunOnce: %v", err)
	}
	done, err := store.GetSkill(ctx, job.ID)
	if err != nil {
		t.Fatalf("GetSkill: %v", err)
	}
	if done.Status != queue.RunCompleted || done.CoreRunID != "core-run-1" {
		t.Fatalf("final = %s / %q, want completed / core-run-1", done.Status, done.CoreRunID)
	}

	// 判据本体：两次请求都带同一个键，core 侧只建了一个 run。
	if got := core.createdRuns(); got != 1 {
		t.Fatalf("core created %d runs, want 1（重试不该变成重复建 run）", got)
	}
	keys := core.seenKeys()
	if len(keys) != 2 {
		t.Fatalf("core saw %d requests, want 2", len(keys))
	}
	if keys[0] != coreskill.IdempotencyKeyFor(job.ID) || keys[1] != keys[0] {
		t.Fatalf("idempotency keys = %q, want the same derived key twice", keys)
	}
}
