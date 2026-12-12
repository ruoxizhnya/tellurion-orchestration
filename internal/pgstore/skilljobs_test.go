package pgstore_test

// `run.skill_jobs` 的真库腿（I-V40.P3）。
//
// 与内存实现**同一批**判据里最容易被 PG 破坏的两条：
//   - `locked_params_raw` 原字节往返（TEXT 列，不经 JSONB 规范化）；
//   - 租约/attempts 语义（领取 + 回收 + 耗尽）在 UPDATE 语句里与内存实现同形。
//
// 跑法见 suite_test.go 的文件头（需要 ORCHESTRATION_TEST_DSN）。

import (
	"context"
	"errors"
	"testing"
	"time"

	"tellurion-orchestration/internal/pgstore"
	"tellurion-orchestration/internal/queue"
)

const pgLockedParams = `{"fill_timing":"next_open", "slippage_rate":0.00030,"commission_rate":0.0001}`

func newSkillStore(t *testing.T) *pgstore.SkillJobs {
	t.Helper()
	return newStore(t).SkillJobs(pgstore.Options{DefaultMaxAttempts: 3})
}

func enqueueSkill(t *testing.T, store *pgstore.SkillJobs, key string, maxAttempts int) *queue.SkillJob {
	t.Helper()
	job, created, err := store.EnqueueSkill(context.Background(), queue.SkillJobInput{
		IdempotencyKey: key,
		SkillName:      "grid-search",
		SkillVersion:   "1.2.0",
		LockedParams:   []byte(pgLockedParams),
		Request:        []byte(`{"strategy_id":"s-1","start_date":"2026-01-01"}`),
		SubmittedBy:    "svc-core",
		MaxAttempts:    maxAttempts,
	})
	if err != nil {
		t.Fatalf("EnqueueSkill: %v", err)
	}
	if !created {
		t.Fatalf("EnqueueSkill(%q): created = false, want true", key)
	}
	return job
}

func TestPGSkillJobsLifecycle(t *testing.T) {
	ctx := context.Background()
	store := newSkillStore(t)
	job := enqueueSkill(t, store, "pg-skill-1", 0)

	if string(job.LockedParams) != pgLockedParams {
		t.Fatalf("locked_params = %q, want verbatim %q", job.LockedParams, pgLockedParams)
	}
	if job.SubmittedBy != "svc-core" || job.Status != queue.RunPending {
		t.Fatalf("row = %+v, want submitted_by=svc-core / pending", job)
	}
	if job.MaxAttempts != 3 {
		t.Fatalf("max_attempts = %d, want deployment default 3", job.MaxAttempts)
	}

	claimed, err := store.ClaimSkill(ctx, "w-skill", time.Minute)
	if err != nil {
		t.Fatalf("ClaimSkill: %v", err)
	}
	if claimed == nil || claimed.ID != job.ID || claimed.Status != queue.RunRunning {
		t.Fatalf("claimed = %+v, want the pending row in running", claimed)
	}
	// 再领一次：没有 pending 行 → nil（不是错误，也不会重复领到 running 的那条）。
	if again, err := store.ClaimSkill(ctx, "w-skill", time.Minute); err != nil || again != nil {
		t.Fatalf("second claim = %v / %v, want nil / nil", again, err)
	}

	if err := store.CompleteSkill(ctx, job.ID, "w-skill", queue.SkillOutcome{
		ResultStatus: queue.ResultCompleted, CoreRunID: "core-run-7",
	}); err != nil {
		t.Fatalf("CompleteSkill: %v", err)
	}
	done, err := store.GetSkill(ctx, job.ID)
	if err != nil {
		t.Fatalf("GetSkill: %v", err)
	}
	if done.Status != queue.RunCompleted || done.ResultStatus != queue.ResultCompleted || done.CoreRunID != "core-run-7" {
		t.Fatalf("done = %+v, want completed/completed/core-run-7", done)
	}
	// 原字节在完成写回之后仍然可回读（这是「口径可追」的前提）。
	if string(done.LockedParams) != pgLockedParams || len(done.LockedParamsHash) != 64 {
		t.Fatalf("done locked_params = %q / hash %q", done.LockedParams, done.LockedParamsHash)
	}
}

func TestPGSkillJobsIdempotency(t *testing.T) {
	ctx := context.Background()
	store := newSkillStore(t)
	job := enqueueSkill(t, store, "pg-skill-idem", 0)

	replay, created, err := store.EnqueueSkill(ctx, queue.SkillJobInput{
		IdempotencyKey: "pg-skill-idem",
		SkillName:      "grid-search",
		SkillVersion:   "1.2.0",
		LockedParams:   []byte(pgLockedParams),
		Request:        []byte(`{"strategy_id":"s-1","start_date":"2026-01-01"}`),
		SubmittedBy:    "svc-core",
	})
	if err != nil || created || replay.ID != job.ID {
		t.Fatalf("replay = %v / created=%v / id=%s, want original row", err, created, replay.ID)
	}

	_, _, err = store.EnqueueSkill(ctx, queue.SkillJobInput{
		IdempotencyKey: "pg-skill-idem",
		SkillName:      "grid-search",
		SkillVersion:   "1.2.0",
		LockedParams:   []byte(`{"fill_timing":"next_open","slippage_rate":0.001,"commission_rate":0.0001}`),
		Request:        []byte(`{"strategy_id":"s-1","start_date":"2026-01-01"}`),
	})
	if !errors.Is(err, queue.ErrIdempotencyConflict) {
		t.Fatalf("different locked_params under same key = %v, want ErrIdempotencyConflict", err)
	}
}

func TestPGSkillJobsRetryAndExhaustion(t *testing.T) {
	ctx := context.Background()
	store := newSkillStore(t)
	job := enqueueSkill(t, store, "pg-skill-retry", 1)

	if _, err := store.ClaimSkill(ctx, "w-skill", time.Minute); err != nil {
		t.Fatalf("ClaimSkill: %v", err)
	}
	updated, err := store.RetrySkill(ctx, job.ID, "w-skill", "core_5xx", "upstream 503")
	if err != nil {
		t.Fatalf("RetrySkill: %v", err)
	}
	if updated.Status != queue.RunFailed || updated.FailureKind != queue.SkillFailureAttemptsExhausted {
		t.Fatalf("updated = %+v, want failed/attempts_exhausted（预算 1）", updated)
	}
	if updated.Attempts != 1 || updated.ErrorCode != "core_5xx" {
		t.Fatalf("attempts/code = %d/%q, want 1/core_5xx", updated.Attempts, updated.ErrorCode)
	}
}

func TestPGSkillJobsNonRetryableFailure(t *testing.T) {
	ctx := context.Background()
	store := newSkillStore(t)
	job := enqueueSkill(t, store, "pg-skill-definitive", 3)

	if _, err := store.ClaimSkill(ctx, "w-skill", time.Minute); err != nil {
		t.Fatalf("ClaimSkill: %v", err)
	}
	if err := store.FailSkill(ctx, job.ID, "w-skill", "params_unlocked", "locked_params is required"); err != nil {
		t.Fatalf("FailSkill: %v", err)
	}
	row, err := store.GetSkill(ctx, job.ID)
	if err != nil {
		t.Fatalf("GetSkill: %v", err)
	}
	if row.Status != queue.RunFailed || row.FailureKind != queue.SkillFailureNonRetryable || row.ErrorCode != "params_unlocked" {
		t.Fatalf("row = %+v, want failed/non_retryable/params_unlocked", row)
	}
	if row.Attempts != 0 {
		t.Fatalf("attempts = %d, want 0（确定拒绝不消耗预算）", row.Attempts)
	}

	// 非 owner 写回：行已终态 → ErrInvalidTransition（不是租约判据；
	// 运行中/租约过期两态见 TestPGSkillJobsNonOwnerFencing）。
	if err := store.FailSkill(ctx, job.ID, "w-other", "x", "y"); !errors.Is(err, queue.ErrInvalidTransition) {
		t.Fatalf("fail by other worker = %v, want ErrInvalidTransition（已终态）", err)
	}
}

// TestPGSkillJobsNonOwnerFencing 钉住租约 fencing 的两种状态：原 worker 仍持
// 有效租约、以及租约已过期。两种情况都必须 ErrLeaseLost，而不是落到终态检查
// 的 ErrInvalidTransition——后者只能证明「行已经不在 running」，证明不了
// 「非 owner 不能替它收尾」。
func TestPGSkillJobsNonOwnerFencing(t *testing.T) {
	ctx := context.Background()
	base := newStore(t)
	store := base.SkillJobs(pgstore.Options{DefaultMaxAttempts: 3})
	job := enqueueSkill(t, store, "pg-skill-fencing", 3)

	claimed, err := store.ClaimSkill(ctx, "w-owner", time.Minute)
	if err != nil || claimed == nil {
		t.Fatalf("ClaimSkill = %v / %v", claimed, err)
	}

	// ① 原 worker 仍持有效租约：非 owner 的 complete / fail / retry 全部 ErrLeaseLost。
	if err := store.CompleteSkill(ctx, job.ID, "w-other", queue.SkillOutcome{
		ResultStatus: queue.ResultCompleted, CoreRunID: "core-run-x",
	}); !errors.Is(err, queue.ErrLeaseLost) {
		t.Fatalf("non-owner complete = %v, want ErrLeaseLost（租约仍有效）", err)
	}
	if err := store.FailSkill(ctx, job.ID, "w-other", "x", "y"); !errors.Is(err, queue.ErrLeaseLost) {
		t.Fatalf("non-owner fail = %v, want ErrLeaseLost（租约仍有效）", err)
	}
	if _, err := store.RetrySkill(ctx, job.ID, "w-other", "core_5xx", "y"); !errors.Is(err, queue.ErrLeaseLost) {
		t.Fatalf("non-owner retry = %v, want ErrLeaseLost（租约仍有效）", err)
	}
	row, err := store.GetSkill(ctx, job.ID)
	if err != nil {
		t.Fatalf("GetSkill: %v", err)
	}
	if row.Status != queue.RunRunning || row.WorkerID != "w-owner" || row.Attempts != 0 {
		t.Fatalf("row after fenced writes = %+v, want running / w-owner / attempts 0", row)
	}

	// ② 租约过期（确定性地把 lease_until 拨到过去，不 sleep）：owner 自己也不能再写。
	if _, err := base.Pool().Exec(ctx, `
		UPDATE run.skill_jobs SET lease_until = now() - interval '1 minute' WHERE id = $1`,
		job.ID); err != nil {
		t.Fatalf("expire lease: %v", err)
	}
	if err := store.CompleteSkill(ctx, job.ID, "w-owner", queue.SkillOutcome{
		ResultStatus: queue.ResultCompleted, CoreRunID: "core-run-x",
	}); !errors.Is(err, queue.ErrLeaseLost) {
		t.Fatalf("owner complete after expiry = %v, want ErrLeaseLost", err)
	}
	if err := store.FailSkill(ctx, job.ID, "w-owner", "x", "y"); !errors.Is(err, queue.ErrLeaseLost) {
		t.Fatalf("owner fail after expiry = %v, want ErrLeaseLost", err)
	}
	if _, err := store.RetrySkill(ctx, job.ID, "w-owner", "core_5xx", "y"); !errors.Is(err, queue.ErrLeaseLost) {
		t.Fatalf("owner retry after expiry = %v, want ErrLeaseLost", err)
	}

	// ③ 租约过期只挡住写回，不挡住回收：Reap 后回 pending，另一个 worker 能领取。
	n, err := store.ReapExpiredSkills(ctx, time.Now().UTC())
	if err != nil || n != 1 {
		t.Fatalf("ReapExpiredSkills = %d / %v, want 1", n, err)
	}
	reclaimed, err := store.ClaimSkill(ctx, "w-next", time.Minute)
	if err != nil || reclaimed == nil || reclaimed.ID != job.ID || reclaimed.WorkerID != "w-next" {
		t.Fatalf("reclaim after reap = %+v / %v, want the job held by w-next", reclaimed, err)
	}
}

func TestPGSkillJobsReapExpired(t *testing.T) {
	ctx := context.Background()
	store := newSkillStore(t)
	job := enqueueSkill(t, store, "pg-skill-reap", 3)

	claimed, err := store.ClaimSkill(ctx, "w-crashed", time.Minute)
	if err != nil || claimed == nil {
		t.Fatalf("ClaimSkill = %v / %v", claimed, err)
	}

	// 租约未过期：不动。
	if n, err := store.ReapExpiredSkills(ctx, time.Now().UTC()); err != nil || n != 0 {
		t.Fatalf("reap with live lease = %d / %v, want 0", n, err)
	}
	// 租约过期：回 pending + attempts 1。
	n, err := store.ReapExpiredSkills(ctx, time.Now().UTC().Add(2*time.Minute))
	if err != nil || n != 1 {
		t.Fatalf("reap expired = %d / %v, want 1", n, err)
	}
	row, err := store.GetSkill(ctx, job.ID)
	if err != nil {
		t.Fatalf("GetSkill: %v", err)
	}
	if row.Status != queue.RunPending || row.Attempts != 1 {
		t.Fatalf("row = %+v, want pending/attempts=1", row)
	}
}

func TestPGSkillJobsKeepsOtherLaneInvisible(t *testing.T) {
	store := newStore(t)
	if err := store.Migrate(context.Background()); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	skills := store.SkillJobs(pgstore.Options{})
	job := enqueueSkill(t, skills, "pg-skill-lane", 0)

	// 外部队列看不见技能行：`run.backtest_jobs` 里没有它，Claim 也领不到。
	q := store.Queue(nil, pgstore.Options{})
	if _, err := q.Get(context.Background(), job.ID); !errors.Is(err, queue.ErrJobNotFound) {
		t.Fatalf("main queue Get(skill job) = %v, want ErrJobNotFound", err)
	}
	if row, err := q.Claim(context.Background(), "w-main", time.Minute); err != nil || row != nil {
		t.Fatalf("main queue claim = %v / %v, want nil / nil", row, err)
	}
}
