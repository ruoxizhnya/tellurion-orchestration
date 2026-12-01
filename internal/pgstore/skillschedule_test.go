package pgstore_test

// 调度触发的 PG 腿（ADR 0006）：幂等键 + 唯一索引跨实例（重启 / 多副本）成立，
// 车道深度按 trigger_kind 分开算，领取顺序 priority DESC 让显式提交先行。

import (
	"encoding/json"
	"testing"
	"time"

	"tellurion-orchestration/internal/pgstore"
	"tellurion-orchestration/internal/queue"
)

func pgSkillSchedule() queue.SkillSchedule {
	return queue.SkillSchedule{
		Name:            "nightly-grid",
		SkillName:       "grid-search",
		SkillVersion:    "1.2.0",
		LockedParams:    json.RawMessage(`{"fill_timing":"next_open","slippage_rate":0.0003}`),
		Request:         json.RawMessage(`{"strategy_id":"s-1"}`),
		IntervalSeconds: 3600,
	}
}

func TestPGSkillSchedulerDedupesAcrossInstances(t *testing.T) {
	store := newStore(t)
	ctx := t.Context()
	skills := store.SkillJobs(pgstore.Options{})

	clock := time.Date(2026, 12, 1, 2, 5, 0, 0, time.UTC)
	now := func() time.Time { return clock }
	newScheduler := func() *queue.SkillScheduler {
		sched, err := queue.NewSkillScheduler(skills, []queue.SkillSchedule{pgSkillSchedule()},
			queue.SkillSchedulerOptions{Now: now, MaxScheduledPending: 8})
		if err != nil {
			t.Fatalf("new scheduler: %v", err)
		}
		return sched
	}

	for i := 0; i < 3; i++ {
		n, err := newScheduler().Tick(ctx)
		if err != nil {
			t.Fatalf("tick %d: %v", i, err)
		}
		if i == 0 && n != 1 {
			t.Fatalf("first tick enqueued %d, want 1", n)
		}
		if i > 0 && n != 0 {
			t.Fatalf("repeat tick %d enqueued %d, want 0 (same window, new instance each time)", i, n)
		}
	}
	depth, err := skills.QueueDepth(ctx)
	if err != nil {
		t.Fatalf("depth: %v", err)
	}
	if depth.Scheduled != 1 || depth.Explicit != 0 {
		t.Fatalf("depth = %+v, want scheduled 1 / explicit 0", depth)
	}

	clock = clock.Add(time.Hour)
	if n, err := newScheduler().Tick(ctx); err != nil || n != 1 {
		t.Fatalf("next window tick = %d / %v, want 1", n, err)
	}

	// 显式提交：另一条车道，深度分开算；领取时显式优先（即便调度行先落库）。
	explicit, created, err := skills.EnqueueSkill(ctx, queue.SkillJobInput{
		IdempotencyKey: "pg-explicit-1",
		SkillName:      "grid-search",
		SkillVersion:   "1.2.0",
		LockedParams:   []byte(`{"fill_timing":"next_open"}`),
		Request:        []byte(`{"strategy_id":"s-2"}`),
		SubmittedBy:    "open-access",
	})
	if err != nil || !created {
		t.Fatalf("explicit enqueue = %v / %v", created, err)
	}
	depth, err = skills.QueueDepth(ctx)
	if err != nil {
		t.Fatalf("depth: %v", err)
	}
	if depth.Explicit != 1 || depth.Scheduled != 2 {
		t.Fatalf("depth = %+v, want explicit 1 / scheduled 2", depth)
	}

	first, err := skills.ClaimSkill(ctx, "w-skill", time.Minute)
	if err != nil || first == nil {
		t.Fatalf("claim: %v / %v", first, err)
	}
	if first.ID != explicit.ID || first.TriggerKind != queue.SkillTriggerExplicit {
		t.Fatalf("first claim = %s (%s/%d), want the explicit job",
			first.ID, first.TriggerKind, first.Priority)
	}
	second, err := skills.ClaimSkill(ctx, "w-skill", time.Minute)
	if err != nil || second == nil || second.TriggerKind != queue.SkillTriggerSchedule {
		t.Fatalf("second claim = %+v / %v, want a scheduled job", second, err)
	}
	if second.Priority != queue.SkillPriorityScheduled {
		t.Fatalf("scheduled priority = %d, want %d", second.Priority, queue.SkillPriorityScheduled)
	}
}
