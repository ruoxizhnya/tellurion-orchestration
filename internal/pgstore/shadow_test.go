package pgstore_test

// 影子车道的 PG 腿（I-V25.P4）：车道深度、保留优先级过滤、`kind=shadow` 证据。
//
// 与 internal/queue/shadow_test.go 同一批语义——尤其两条：
//   - 主车道深度**不含**影子行（影子排队不许把主任务挡在 ErrQueueFull 外面）；
//   - 影子上限独立（满只影响影子，主任务照常提交）。
//
// 无库即 skip；收工结论必须带真库输出。

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"tellurion-orchestration/internal/pgstore"
	"tellurion-orchestration/internal/queue"
)

func TestPGShadowLane(t *testing.T) {
	store := newStore(t)
	ctx := t.Context()
	opts := pgstore.Options{MaxQueueDepth: 1, MaxShadowPending: 1}
	q := store.Queue(nil, opts)
	svc := queue.NewShadowService(q, store.Evidence())
	baselineID := seedPGBaseline(t, store, q)

	req := queue.ShadowRequest{
		IdempotencyKey: "pg-shadow-1",
		RunSpec:        json.RawMessage(`{"strategy":"momentum","lookback":20}`),
		Baseline:       queue.ShadowBaseline{RunID: baselineID, RunSpecHash: "sha256:baseline"},
	}
	result, err := svc.Submit(ctx, req)
	if err != nil {
		t.Fatalf("Submit shadow: %v", err)
	}
	if result.Record.Priority != queue.ShadowPriority || result.Record.ParentJobID != "" {
		t.Fatalf("record = %+v, want shadow priority and no parent", result.Record)
	}

	// 保留优先级点查：`ListFilter.Priority` 在 PG 侧同样生效。
	priority := queue.ShadowPriority
	rows, err := q.List(ctx, queue.ListFilter{Status: queue.RunPending, Priority: &priority, Limit: 10})
	if err != nil {
		t.Fatalf("List by priority: %v", err)
	}
	if len(rows) != 1 || rows[0].ID != result.Record.ID {
		t.Fatalf("rows = %+v, want exactly the shadow run", rows)
	}

	// 主车道深度不含影子：一条主任务可以进，第二条才撞上限。
	if _, _, err := q.Enqueue(ctx, &queue.RunRecord{IdempotencyKey: "pg-primary-1", RequestJSON: json.RawMessage(`{"a":1}`)}); err != nil {
		t.Fatalf("first primary enqueue: %v", err)
	}
	if _, _, err := q.Enqueue(ctx, &queue.RunRecord{IdempotencyKey: "pg-primary-2", RequestJSON: json.RawMessage(`{"a":2}`)}); !errors.Is(err, queue.ErrQueueFull) {
		t.Fatalf("second primary error = %v, want ErrQueueFull", err)
	}

	// 影子上限独立：影子满了只影响影子。
	second := req
	second.IdempotencyKey = "pg-shadow-2"
	if _, err := svc.Submit(ctx, second); !errors.Is(err, queue.ErrShadowLaneFull) {
		t.Fatalf("second shadow error = %v, want ErrShadowLaneFull", err)
	}

	// 证据：kind=shadow，坐标齐全。
	evidenceRows, err := store.Evidence().ListEvidence(ctx, result.Record.ID)
	if err != nil {
		t.Fatalf("ListEvidence: %v", err)
	}
	if len(evidenceRows) != 1 || evidenceRows[0].Kind != queue.EvidenceKindShadow {
		t.Fatalf("evidence = %+v, want one kind=shadow row", evidenceRows)
	}
}

// TestPGShadowClaimOrder 钉住「主任务先被领取」：影子用保留优先级，Claim 按
// priority DESC 取，所以哪怕影子先入队也不会抢在主任务前面。
func TestPGShadowClaimOrder(t *testing.T) {
	store := newStore(t)
	ctx := t.Context()
	q := store.Queue(nil, pgstore.Options{})
	svc := queue.NewShadowService(q, store.Evidence())
	baselineID := seedPGBaseline(t, store, q)

	if _, err := svc.Submit(ctx, queue.ShadowRequest{
		IdempotencyKey: "pg-shadow-order",
		RunSpec:        json.RawMessage(`{"strategy":"momentum"}`),
		Baseline:       queue.ShadowBaseline{RunID: baselineID, RunSpecHash: "sha256:baseline"},
	}); err != nil {
		t.Fatalf("Submit shadow: %v", err)
	}
	primary, _, err := q.Enqueue(ctx, &queue.RunRecord{IdempotencyKey: "pg-primary-order", RequestJSON: json.RawMessage(`{"a":1}`)})
	if err != nil {
		t.Fatalf("enqueue primary: %v", err)
	}
	claimed, err := q.Claim(ctx, "w-order", time.Minute)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if claimed.ID != primary.ID {
		t.Fatalf("claimed %s (priority %d), want the primary run %s", claimed.ID, claimed.Priority, primary.ID)
	}
}

// seedPGBaseline 种一条**已收尾且带 `kind=shadow_spec` 证据**的基线 run。
//
// 口径指纹只能由 core 用实际生效值产出（V-25.P2）：收单按 baseline.run_id 读这条
// 证据搬运，所以 PG 腿也必须有它，否则只会测到「缺证据被拒」那一条。
func seedPGBaseline(t *testing.T, store *pgstore.Store, q queue.JobQueue) string {
	t.Helper()
	ctx := t.Context()
	baseline, _, err := q.Enqueue(ctx, &queue.RunRecord{
		IdempotencyKey: "pg-baseline",
		RequestJSON:    json.RawMessage(`{"strategy":"momentum"}`),
	})
	if err != nil {
		t.Fatalf("seed baseline run: %v", err)
	}
	if _, err := store.Evidence().SaveEvidence(ctx, &queue.EvidenceRecord{
		Kind:  queue.EvidenceKindShadowSpec,
		RunID: baseline.ID,
		Payload: json.RawMessage(`{"time_window":"2021-01-04~2023-12-29","universe":"index=000300.SH;pool=",` +
			`"cost":"model=linear;slippage=0.0005;fees={}","matching":"fill_timing=next_open;price_limit=ashare_10pct;t_plus=t+1;lot=100",` +
			`"turnover":{"state":"not_attached"},"hash":"sha256:shadow-spec"}`),
	}); err != nil {
		t.Fatalf("seed baseline shadow_spec evidence: %v", err)
	}
	if _, err := q.Claim(ctx, "seed-worker", time.Minute); err != nil {
		t.Fatalf("claim baseline: %v", err)
	}
	if err := q.Complete(ctx, baseline.ID, "seed-worker", string(queue.ResultCompleted), "backtest:"+baseline.ID); err != nil {
		t.Fatalf("complete baseline: %v", err)
	}
	return baseline.ID
}
