package pgstore_test

// 父作业报告指针的**真库往返**（V-27.P3 读面）。
//
// 为什么上真库：`report_ref` / `report_hash` 是 TEXT 两列 + 一条「成对」CHECK，
// 「只写空列时读回空」「同值重放不报冲突」「不同值被谓词挡住」这三件事全在 SQL 层
// —— 内存实现证明不了 CHECK 真的在，也证明不了 `report_hash IS NULL` 那个谓词真的
// 挡住了覆盖。
//
// 复现：
//
//	ORCHESTRATION_TEST_DSN='postgres://postgres:postgres@127.0.0.1:5432/tellurion_orchestration_test?sslmode=disable' \
//	  go test ./internal/pgstore -run TestParentReport -count=1 -v

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"tellurion-orchestration/internal/plan"
	"tellurion-orchestration/internal/queue"
)

// reportTestRef / reportTestHash 是一对自洽的坐标（hash = 64 位小写 hex）。
const (
	reportTestRef  = "analysis://reports/wf-parent-1.json"
	reportTestHash = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
)

// enqueueBatchParent 造一条最小的 batch 父记录（只要能让 id 存在即可）。
func enqueueBatchParent(t *testing.T, parents queue.ParentStore, key string) *queue.ParentRecord {
	t.Helper()
	ctx := context.Background()
	pp, err := plan.BuildBatchPlan(plan.BatchRequest{
		BaseRunSpec: json.RawMessage(`{"run_id":"run-1"}`),
		Grid:        map[string][]json.RawMessage{"seed": {json.RawMessage(`1`)}},
	})
	if err != nil {
		t.Fatalf("BuildBatchPlan: %v", err)
	}
	canonical, err := pp.Canonical()
	if err != nil {
		t.Fatal(err)
	}
	hash, err := pp.Hash()
	if err != nil {
		t.Fatal(err)
	}
	counts := pp.PendingCounts()
	rec, created, err := parents.EnqueueParent(ctx, &queue.ParentRecord{
		IdempotencyKey: key,
		Kind:           queue.ParentBatch,
		PlanCanonical:  string(canonical),
		PlanHash:       hash,
		Status:         queue.RunPending,
		Total:          counts.Total,
	})
	if err != nil || !created {
		t.Fatalf("EnqueueParent: created=%v err=%v", created, err)
	}
	return rec
}

// TestParentReportRoundTrip 钉住「指针 + 指纹写进去、原样读回来」。
func TestParentReportRoundTrip(t *testing.T) {
	store := newStore(t)
	ctx := context.Background()
	parents := store.Parents()

	parent := enqueueBatchParent(t, parents, "report-rt-1")

	// 落库前：两列都是 NULL（不是空串），读出来也必须是「没有报告」。
	if parent.ReportRef != "" || parent.ReportHash != "" {
		t.Fatalf("新父记录不该带报告坐标，得到 %q/%q", parent.ReportRef, parent.ReportHash)
	}

	updated, err := parents.SetParentReport(ctx, parent.ID, reportTestRef, reportTestHash)
	if err != nil {
		t.Fatalf("SetParentReport: %v", err)
	}
	if updated.ReportRef != reportTestRef || updated.ReportHash != reportTestHash {
		t.Fatalf("写回的值 = %q/%q", updated.ReportRef, updated.ReportHash)
	}

	got, err := parents.GetParent(ctx, parent.ID)
	if err != nil {
		t.Fatalf("GetParent: %v", err)
	}
	if got.ReportRef != reportTestRef || got.ReportHash != reportTestHash {
		t.Fatalf("读回 = %q/%q, want %q/%q", got.ReportRef, got.ReportHash, reportTestRef, reportTestHash)
	}
	// 落报告不得动摇父作业的身份与锁判据。
	if got.PlanHash != parent.PlanHash || got.Status != parent.Status || got.OOSStatus != queue.ParentOOSUnlocked {
		t.Fatalf("落报告改动了父记录的其它字段: %+v", got)
	}
}

// TestParentReportIsIdempotentAndImmutable 钉住写回的两条语义：
// 同值重放幂等（读面重试不该 409），不同值 409（不覆盖）。
func TestParentReportIsIdempotentAndImmutable(t *testing.T) {
	store := newStore(t)
	ctx := context.Background()
	parents := store.Parents()

	parent := enqueueBatchParent(t, parents, "report-idem-1")
	if _, err := parents.SetParentReport(ctx, parent.ID, reportTestRef, reportTestHash); err != nil {
		t.Fatalf("首次写入: %v", err)
	}

	// 同值重放：仍 200，值不变。
	again, err := parents.SetParentReport(ctx, parent.ID, reportTestRef, reportTestHash)
	if err != nil {
		t.Fatalf("同值重放必须幂等，得到 %v", err)
	}
	if again.ReportHash != reportTestHash {
		t.Fatalf("同值重放后 hash 变了: %q", again.ReportHash)
	}

	// 换一份报告（不同 hash / 不同地址）：都不许覆盖。
	for name, pair := range map[string][2]string{
		"换地址": {reportTestRef + ".v2", reportTestHash},
		"换指纹": {reportTestRef, "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := parents.SetParentReport(ctx, parent.ID, pair[0], pair[1])
			if !errors.Is(err, queue.ErrReportConflict) {
				t.Fatalf("err = %v, want ErrReportConflict", err)
			}
		})
	}

	got, err := parents.GetParent(ctx, parent.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.ReportRef != reportTestRef || got.ReportHash != reportTestHash {
		t.Fatalf("被拒的写入改动了值: %q/%q", got.ReportRef, got.ReportHash)
	}
}

// TestParentReportRejectsBadInput 钉住入参判据与未知 id（判据本身在 queue 层，
// 这腿证明真库实现没有绕过它）。
func TestParentReportRejectsBadInput(t *testing.T) {
	store := newStore(t)
	ctx := context.Background()
	parents := store.Parents()

	parent := enqueueBatchParent(t, parents, "report-bad-1")

	cases := map[string][2]string{
		"两项皆空":        {"", ""},
		"只有地址":        {reportTestRef, ""},
		"只有指纹":        {"", reportTestHash},
		"地址没有 scheme": {"reports/wf-1.json", reportTestHash},
		"指纹不是 64 hex": {reportTestRef, "not-a-sha256"},
		"指纹大写":        {reportTestRef, "0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF"},
	}
	for name, pair := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := parents.SetParentReport(ctx, parent.ID, pair[0], pair[1]); !errors.Is(err, queue.ErrInvalidInput) {
				t.Fatalf("err = %v, want ErrInvalidInput", err)
			}
		})
	}

	if _, err := parents.SetParentReport(ctx, "no-such-parent", reportTestRef, reportTestHash); !errors.Is(err, queue.ErrParentNotFound) {
		t.Fatalf("未知 id err = %v, want ErrParentNotFound", err)
	}
}
