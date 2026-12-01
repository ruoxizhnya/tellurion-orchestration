package queue

// 调度触发的判据（ADR 0006）：
//   - 同一窗口连续 tick 只入队一次；重启后同一窗口仍不入队（幂等键 + 唯一索引，
//     不是进程内变量）；
//   - 窗口前进才产生新行；
//   - 调度触发的行落在保留低优先级，显式提交不受影响，两条车道深度分开算；
//   - 宿主没在跑时调度车道到上限就跳过本轮（背压，不静默灌队列）。

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

func testSkillSchedule() SkillSchedule {
	return SkillSchedule{
		Name:            "nightly-grid",
		SkillName:       "grid-search",
		SkillVersion:    "1.2.0",
		LockedParams:    json.RawMessage(`{"fill_timing":"next_open","slippage_rate":0.0003}`),
		Request:         json.RawMessage(`{"strategy_id":"s-1"}`),
		IntervalSeconds: 3600,
	}
}

func newTestScheduler(t *testing.T, store SkillJobStore, now func() time.Time, schedules []SkillSchedule, opts SkillSchedulerOptions) *SkillScheduler {
	t.Helper()
	opts.Now = now
	sched, err := NewSkillScheduler(store, schedules, opts)
	if err != nil {
		t.Fatalf("new scheduler: %v", err)
	}
	return sched
}

func TestSkillSchedulerDeduplicatesWithinWindow(t *testing.T) {
	ctx := context.Background()
	clock := time.Date(2026, 12, 1, 2, 5, 0, 0, time.UTC)
	now := func() time.Time { return clock }
	store := NewMemorySkills(MemoryOptions{Now: now})
	sched := newTestScheduler(t, store, now, []SkillSchedule{testSkillSchedule()},
		SkillSchedulerOptions{MaxScheduledPending: 8})

	// 同一窗口连 tick 三次：只有第一次新建。
	for i := 0; i < 3; i++ {
		n, err := sched.Tick(ctx)
		if err != nil {
			t.Fatalf("tick %d: %v", i, err)
		}
		if i == 0 && n != 1 {
			t.Fatalf("first tick enqueued %d, want 1", n)
		}
		if i > 0 && n != 0 {
			t.Fatalf("repeat tick %d enqueued %d, want 0 (same window)", i, n)
		}
	}

	depth, err := store.QueueDepth(ctx)
	if err != nil {
		t.Fatalf("depth: %v", err)
	}
	if depth.Scheduled != 1 || depth.Explicit != 0 {
		t.Fatalf("depth = %+v, want scheduled 1 / explicit 0", depth)
	}

	// 「重启」= 新调度器实例 + 同一张表 + 同一时钟：仍然不入队。
	restarted := newTestScheduler(t, store, now, []SkillSchedule{testSkillSchedule()},
		SkillSchedulerOptions{MaxScheduledPending: 8})
	if n, err := restarted.Tick(ctx); err != nil || n != 0 {
		t.Fatalf("tick after restart = %d / %v, want 0 (idempotency must survive restart)", n, err)
	}

	// 同一 (技能, 版本, 锁定参数 hash, 窗口) 的两条配置（名字不同）也只允许一行。
	renamed := testSkillSchedule()
	renamed.Name = "nightly-grid-copy"
	copied := newTestScheduler(t, store, now, []SkillSchedule{renamed},
		SkillSchedulerOptions{MaxScheduledPending: 8})
	if n, err := copied.Tick(ctx); err != nil || n != 0 {
		t.Fatalf("same identity under another config name = %d / %v, want 0 (tuple is exclusive)", n, err)
	}

	// 窗口前进一个间隔：新键，新的一行。
	clock = clock.Add(time.Hour)
	if n, err := restarted.Tick(ctx); err != nil || n != 1 {
		t.Fatalf("next window tick = %d / %v, want 1", n, err)
	}
	depth, err = store.QueueDepth(ctx)
	if err != nil {
		t.Fatalf("depth: %v", err)
	}
	if depth.Scheduled != 2 {
		t.Fatalf("scheduled depth = %d, want 2 (one per window)", depth.Scheduled)
	}

	job, err := store.ClaimSkill(ctx, "w-skill", time.Minute)
	if err != nil || job == nil {
		t.Fatalf("claim = %v / %v, want a job", job, err)
	}
	if job.TriggerKind != SkillTriggerSchedule || job.Priority != SkillPriorityScheduled {
		t.Fatalf("claimed lane = %q/%d, want schedule/%d", job.TriggerKind, job.Priority, SkillPriorityScheduled)
	}
	if job.SubmittedBy != "scheduler:nightly-grid" {
		t.Fatalf("submitted_by = %q, want scheduler:<name>", job.SubmittedBy)
	}
}

// 显式提交不受影响：两条车道深度分开算，且显式行先被领走（即使调度行先入队）。
func TestSkillSchedulerKeepsExplicitLaneAhead(t *testing.T) {
	ctx := context.Background()
	clock := time.Date(2026, 12, 1, 2, 5, 0, 0, time.UTC)
	now := func() time.Time { return clock }
	store := NewMemorySkills(MemoryOptions{Now: now})
	sched := newTestScheduler(t, store, now, []SkillSchedule{testSkillSchedule()},
		SkillSchedulerOptions{MaxScheduledPending: 8})

	if n, err := sched.Tick(ctx); err != nil || n != 1 {
		t.Fatalf("tick = %d / %v, want 1", n, err)
	}
	explicit, created, err := store.EnqueueSkill(ctx, SkillJobInput{
		IdempotencyKey: "explicit-1",
		SkillName:      "grid-search",
		SkillVersion:   "1.2.0",
		LockedParams:   []byte(skillLockedParams),
		Request:        []byte(`{"strategy_id":"s-2"}`),
		SubmittedBy:    "open-access",
	})
	if err != nil || !created {
		t.Fatalf("explicit enqueue = %v / %v, want a new row", created, err)
	}
	if explicit.Priority != SkillPriorityExplicit || explicit.TriggerKind != SkillTriggerExplicit {
		t.Fatalf("explicit lane = %q/%d, want explicit/0", explicit.TriggerKind, explicit.Priority)
	}

	depth, err := store.QueueDepth(ctx)
	if err != nil {
		t.Fatalf("depth: %v", err)
	}
	if depth.Explicit != 1 || depth.Scheduled != 1 {
		t.Fatalf("depth = %+v, want explicit 1 / scheduled 1", depth)
	}

	first, err := store.ClaimSkill(ctx, "w-skill", time.Minute)
	if err != nil || first == nil {
		t.Fatalf("first claim = %v / %v", first, err)
	}
	if first.ID != explicit.ID {
		t.Fatalf("first claim = %s (%s), want the explicit job %s", first.ID, first.TriggerKind, explicit.ID)
	}
	second, err := store.ClaimSkill(ctx, "w-skill", time.Minute)
	if err != nil || second == nil || second.TriggerKind != SkillTriggerSchedule {
		t.Fatalf("second claim = %+v / %v, want the scheduled job", second, err)
	}
}

// 宿主没在跑：调度车道到上限就跳过本轮（不继续灌），且不报错、不假装入队。
func TestSkillSchedulerStopsAtScheduledLaneCap(t *testing.T) {
	ctx := context.Background()
	clock := time.Date(2026, 12, 1, 2, 5, 0, 0, time.UTC)
	now := func() time.Time { return clock }
	store := NewMemorySkills(MemoryOptions{Now: now})
	sched := newTestScheduler(t, store, now, []SkillSchedule{testSkillSchedule()},
		SkillSchedulerOptions{MaxScheduledPending: 1})

	if n, err := sched.Tick(ctx); err != nil || n != 1 {
		t.Fatalf("first window tick = %d / %v, want 1", n, err)
	}
	clock = clock.Add(time.Hour)
	if n, err := sched.Tick(ctx); err != nil || n != 0 {
		t.Fatalf("capped tick = %d / %v, want 0 (backpressure)", n, err)
	}
	depth, err := store.QueueDepth(ctx)
	if err != nil {
		t.Fatalf("depth: %v", err)
	}
	if depth.Scheduled != 1 {
		t.Fatalf("scheduled depth = %d, want 1 (cap holds)", depth.Scheduled)
	}
}

// 同窗口键被另一份口径占用：这是配置漂移（或键算法被改坏），必须告警而不是静默。
func TestSkillSchedulerAlarmsOnKeyConflict(t *testing.T) {
	ctx := context.Background()
	clock := time.Date(2026, 12, 1, 2, 5, 0, 0, time.UTC)
	now := func() time.Time { return clock }
	store := NewMemorySkills(MemoryOptions{Now: now})
	conf := testSkillSchedule()
	rec := &recordingAlarm{}
	sched := newTestScheduler(t, store, now, []SkillSchedule{conf},
		SkillSchedulerOptions{MaxScheduledPending: 8, Alarm: rec})

	window := SkillScheduleWindow(clock, time.Hour)
	key, err := SkillScheduleIdempotencyKey(conf, window)
	if err != nil {
		t.Fatalf("key: %v", err)
	}
	// 同键、同技能身份与锁定参数，但回测请求体不同 ⇒ ErrIdempotencyConflict。
	if _, _, err := store.EnqueueSkill(ctx, SkillJobInput{
		IdempotencyKey: key,
		SkillName:      conf.SkillName,
		SkillVersion:   conf.SkillVersion,
		LockedParams:   conf.LockedParams,
		Request:        []byte(`{"strategy_id":"different"}`),
		SubmittedBy:    "someone-else",
		TriggerKind:    SkillTriggerSchedule,
		Priority:       SkillPriorityScheduled,
	}); err != nil {
		t.Fatalf("seed conflicting row: %v", err)
	}

	n, err := sched.Tick(ctx)
	if err == nil || n != 0 {
		t.Fatalf("tick = %d / %v, want 0 + error on key conflict", n, err)
	}
	if len(rec.events) != 1 || rec.events[0].FailureKind != SkillFailureScheduleEnqueue {
		t.Fatalf("alarms = %+v, want one %s event", rec.events, SkillFailureScheduleEnqueue)
	}
	if !strings.Contains(rec.events[0].Message, "different skill run") {
		t.Fatalf("alarm message = %q, want the idempotency conflict", rec.events[0].Message)
	}
}

func TestSkillScheduleValidationFailsClosed(t *testing.T) {
	valid := testSkillSchedule()
	cases := []struct {
		name   string
		mutate func(*SkillSchedule)
	}{
		{"missing name", func(s *SkillSchedule) { s.Name = " " }},
		{"zero interval", func(s *SkillSchedule) { s.IntervalSeconds = 0 }},
		{"locked params not an object", func(s *SkillSchedule) { s.LockedParams = json.RawMessage(`[1,2]`) }},
		{"missing backtest body", func(s *SkillSchedule) { s.Request = nil }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sched := valid
			tc.mutate(&sched)
			store := NewMemorySkills()
			if _, err := NewSkillScheduler(store, []SkillSchedule{sched}, SkillSchedulerOptions{}); !errors.Is(err, ErrInvalidInput) {
				t.Fatalf("err = %v, want ErrInvalidInput", err)
			}
		})
	}

	// 重名配置：同一份配置写两遍不是「两个窗口」，是配置错误。
	store := NewMemorySkills()
	if _, err := NewSkillScheduler(store, []SkillSchedule{valid, valid}, SkillSchedulerOptions{}); err == nil {
		t.Fatal("duplicate schedule names must be rejected")
	}
}

// 车道两维在入参校验上封闭：调用方不能借 priority 把自动任务插到主任务前面。
func TestSkillJobInputLaneValidation(t *testing.T) {
	base := SkillJobInput{
		IdempotencyKey: "k-lane",
		SkillName:      "grid-search",
		SkillVersion:   "1.2.0",
		LockedParams:   []byte(skillLockedParams),
		Request:        []byte(`{"strategy_id":"s-1"}`),
	}
	cases := []struct {
		name    string
		trigger string
		prio    int
		wantErr bool
	}{
		{"explicit default", "", SkillPriorityExplicit, false},
		{"explicit named", SkillTriggerExplicit, SkillPriorityExplicit, false},
		{"schedule reserved", SkillTriggerSchedule, SkillPriorityScheduled, false},
		{"explicit cannot use reserved priority", SkillTriggerExplicit, SkillPriorityScheduled, true},
		{"schedule cannot use main priority", SkillTriggerSchedule, SkillPriorityExplicit, true},
		{"unknown trigger", "event", SkillPriorityExplicit, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := base
			in.TriggerKind = tc.trigger
			in.Priority = tc.prio
			err := in.Validate()
			if tc.wantErr && !errors.Is(err, ErrInvalidInput) {
				t.Fatalf("err = %v, want ErrInvalidInput", err)
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("err = %v, want nil", err)
			}
		})
	}
}
