package pgstore_test

// 测试窗锁的**真库往返**（V-27.P3）。
//
// 为什么必须上真库：锁是 JSONB、判据是带 CHECK 的 TEXT、默认值在列上——内存实现
// 全都不校验这些，只有真库能证明「写进去什么、读出来还是什么」。上一轮只跑了内存
// 实现就宣布完成，那一版等于没验：JSONB 的编码、NULL 与 `unlocked` 的区别、
// 存量行回填，全是 SQL 层的事。
//
// 复现：
//
//	ORCHESTRATION_TEST_DSN='postgres://postgres:postgres@127.0.0.1:5432/tellurion_orchestration_test?sslmode=disable' \
//	  go test ./internal/pgstore -run TestParentWindowLock -count=1 -v

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/ruoxizhnya/tellurion-contracts/run"

	"tellurion-orchestration/internal/plan"
	"tellurion-orchestration/internal/queue"
)

// lockTestDays 返回 10 个连续交易日（切 3 窗用：train 3 + gap 2 + test 2）。
func lockTestDays() []time.Time {
	start := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	days := make([]time.Time, 10)
	for i := range days {
		days[i] = start.AddDate(0, 0, i)
	}
	return days
}

func windowLockFixture(t *testing.T) run.OOSLock {
	t.Helper()
	return run.OOSLock{
		Params: run.WindowParams{TrainDays: 3, TestDays: 2, StepDays: 2, MinTrainDays: 1},
		Gap:    run.PurgeEmbargoSpec{PurgeDays: 1, EmbargoDays: 1},
		Folds: []run.LockedFold{
			{Fold: 1, TrainStart: "2026-01-02", TrainEnd: "2026-01-06", TestStart: "2026-01-09", TestEnd: "2026-01-12"},
			{Fold: 2, TrainStart: "2026-01-05", TrainEnd: "2026-01-07", TestStart: "2026-01-12", TestEnd: "2026-01-13"},
		},
		Digest: "9f2c-window-lock-digest",
	}
}

// TestParentWindowLockRoundTrip 钉住「锁与判据写进 run.parent_jobs 后原样读回」。
func TestParentWindowLockRoundTrip(t *testing.T) {
	store := newStore(t)
	ctx := context.Background()
	parents := store.Parents()

	pp, err := plan.BuildWalkForwardPlan(json.RawMessage(`{"run_id":"run-1"}`),
		plan.WindowConfig{TrainDays: 3, TestDays: 2, StepDays: 2, PurgeDays: 1, EmbargoDays: 1}, lockTestDays())
	if err != nil {
		t.Fatalf("BuildWalkForwardPlan: %v", err)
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

	lock := windowLockFixture(t)
	raw, err := json.Marshal(lock)
	if err != nil {
		t.Fatal(err)
	}
	rec := &queue.ParentRecord{
		IdempotencyKey: "wf-lock-1",
		Kind:           queue.ParentWalkForward,
		PlanCanonical:  string(canonical),
		PlanHash:       hash,
		Status:         queue.RunPending,
		Total:          counts.Total,
		TestWindowLock: raw,
		OOSStatus:      queue.ParentOOSLocked,
		OOSValid:       true,
	}
	created, isNew, err := parents.EnqueueParent(ctx, rec)
	if err != nil || !isNew {
		t.Fatalf("EnqueueParent: created=%v err=%v", created, err)
	}

	got, err := parents.GetParent(ctx, created.ID)
	if err != nil {
		t.Fatalf("GetParent: %v", err)
	}
	if got.OOSStatus != queue.ParentOOSLocked || !got.OOSValid {
		t.Fatalf("oos = %q/%v, want locked/true", got.OOSStatus, got.OOSValid)
	}
	var back run.OOSLock
	if err := json.Unmarshal(got.TestWindowLock, &back); err != nil {
		t.Fatalf("读回的锁解不开: %v", err)
	}
	// JSONB 会重排键序，所以逐字段比对（不比对原字节——那是编码细节，不是契约）。
	if back.Digest != lock.Digest || back.Gap != lock.Gap || back.Params != lock.Params {
		t.Fatalf("锁的头两段没原样读回:\n got %+v\nwant %+v", back, lock)
	}
	if len(back.Folds) != len(lock.Folds) {
		t.Fatalf("folds = %d, want %d", len(back.Folds), len(lock.Folds))
	}
	for i := range lock.Folds {
		if back.Folds[i] != lock.Folds[i] {
			t.Fatalf("fold %d 变了: got %+v want %+v", i, back.Folds[i], lock.Folds[i])
		}
	}
}

// TestParentWithoutLockReadsUnlocked 钉住 batch / 存量行的默认值：
// 没写锁的行读回来必须是 `unlocked` + false + NULL，而不是空串或 false 混着的半态。
func TestParentWithoutLockReadsUnlocked(t *testing.T) {
	store := newStore(t)
	ctx := context.Background()
	parents := store.Parents()

	pp, err := plan.BuildBatchPlan(plan.BatchRequest{
		BaseRunSpec: json.RawMessage(`{"run_id":"run-1"}`),
		Grid:        map[string][]json.RawMessage{"seed": {json.RawMessage(`1`), json.RawMessage(`2`)}},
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

	created, _, err := parents.EnqueueParent(ctx, &queue.ParentRecord{
		IdempotencyKey: "batch-nolock-1",
		Kind:           queue.ParentBatch,
		PlanCanonical:  string(canonical),
		PlanHash:       hash,
		Status:         queue.RunPending,
		Total:          counts.Total,
	})
	if err != nil {
		t.Fatalf("EnqueueParent: %v", err)
	}

	got, err := parents.GetParent(context.Background(), created.ID)
	if err != nil {
		t.Fatalf("GetParent: %v", err)
	}
	if got.OOSStatus != queue.ParentOOSUnlocked || got.OOSValid {
		t.Fatalf("oos = %q/%v, want unlocked/false", got.OOSStatus, got.OOSValid)
	}
	if len(got.TestWindowLock) != 0 {
		t.Fatalf("batch 不该有锁，得到 %s", got.TestWindowLock)
	}
}

// TestParentWindowLockRejectsInconsistentPair 钉住两根弦：`locked` 必须有锁，
// 有锁必须是 `locked` —— 否则读的人会拿到自相矛盾的一行。
//
// 这条判据由 PrepareParent 统一把关（内存与 PG 共用同一入口），所以真库这腿
// 断言的是「没有绕过路径」。
func TestParentWindowLockRejectsInconsistentPair(t *testing.T) {
	store := newStore(t)
	ctx := context.Background()
	parents := store.Parents()

	raw, err := json.Marshal(windowLockFixture(t))
	if err != nil {
		t.Fatal(err)
	}
	cases := map[string]*queue.ParentRecord{
		"locked 却没有锁":                {OOSStatus: queue.ParentOOSLocked},
		"有锁却 unlocked":               {TestWindowLock: raw, OOSStatus: queue.ParentOOSUnlocked},
		"有锁却 valid=false 且 unlocked": {TestWindowLock: raw, OOSStatus: queue.ParentOOSUnlocked, OOSValid: true},
		"未知状态":                       {OOSStatus: "sealed"},
	}
	for name, rec := range cases {
		t.Run(name, func(t *testing.T) {
			rec.IdempotencyKey = "wf-bad-" + name
			rec.Kind = queue.ParentWalkForward
			rec.PlanCanonical = `{"kind":"walkforward","windows":[]}`
			rec.PlanHash = "hash-" + name
			rec.Status = queue.RunPending
			rec.Total = 1
			if _, _, err := parents.EnqueueParent(ctx, rec); !errors.Is(err, queue.ErrInvalidInput) {
				t.Fatalf("err = %v, want ErrInvalidInput", err)
			}
		})
	}
}
