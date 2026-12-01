package queue

// 技能宿主执行的用例（I-V40.P3 第一切片的判据）。
//
// 判据命令：`go test ./internal/queue -run TestSkillExecution -v`
//
// 钉住四件事：
//   - 成功：行落 completed + core run id，且**执行端收到的锁定参数逐字节等于提交的**；
//   - 可重试：回 pending 且 attempts+1，下一次成功；
//   - 预算耗尽：failed + `attempts_exhausted` + 告警；
//   - 对端明确拒绝（400 `params_unlocked`）：立即 failed，码原样保留，不重试。

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"
)

const skillLockedParams = `{"fill_timing":"next_open","slippage_rate":0.00030,"commission_rate":0.0001}`

var skillBaseTime = time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)

// recordingExecutor 记录每次收到的行，并按 fn 决定结论。
type recordingExecutor struct {
	calls []SkillJob
	fn    func(call int, job SkillJob) (SkillOutcome, error)
}

func (e *recordingExecutor) Execute(_ context.Context, job SkillJob) (SkillOutcome, error) {
	e.calls = append(e.calls, job)
	if e.fn != nil {
		return e.fn(len(e.calls), job)
	}
	return SkillOutcome{ResultStatus: ResultCompleted, CoreRunID: "core-run-1"}, nil
}

// recordingAlarm 记录告警事件。
type recordingAlarm struct{ events []SkillAlarmEvent }

func (a *recordingAlarm) Alarm(_ context.Context, ev SkillAlarmEvent) error {
	a.events = append(a.events, ev)
	return nil
}

// skillHarness 是一套内存实现 + 可注入时钟的装配。
type skillHarness struct {
	store *MemorySkills
	exec  *recordingExecutor
	alarm *recordingAlarm
	host  *SkillHost
	id    string
	now   time.Time
}

// newSkillHarness 建一套装配并入队一条技能运行（maxAttempts <=0 用默认预算）。
func newSkillHarness(t *testing.T, maxAttempts int) *skillHarness {
	t.Helper()
	h := &skillHarness{now: skillBaseTime}
	clock := func() time.Time { return h.now }
	h.store = NewMemorySkills(MemoryOptions{Now: clock})
	h.exec = &recordingExecutor{}
	h.alarm = &recordingAlarm{}
	h.host = NewSkillHost(h.store, h.exec, SkillHostOptions{
		WorkerID: "w-skill",
		Lease:    time.Minute,
		Alarm:    h.alarm,
		Now:      clock,
	})
	job, created, err := h.store.EnqueueSkill(context.Background(), SkillJobInput{
		IdempotencyKey: "skill-run-1",
		SkillName:      "grid-search",
		SkillVersion:   "1.2.0",
		LockedParams:   []byte(skillLockedParams),
		Request:        []byte(`{"strategy_id":"s-1","start_date":"2026-01-01"}`),
		SubmittedBy:    "svc-core",
		MaxAttempts:    maxAttempts,
	})
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	if !created {
		t.Fatal("enqueue: created = false, want true")
	}
	h.id = job.ID
	return h
}

func (h *skillHarness) runOnce(t *testing.T) {
	t.Helper()
	worked, err := h.host.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if !worked {
		t.Fatal("RunOnce reported no work, want one claimed row")
	}
}

func (h *skillHarness) get(t *testing.T) *SkillJob {
	t.Helper()
	job, err := h.store.GetSkill(context.Background(), h.id)
	if err != nil {
		t.Fatalf("GetSkill: %v", err)
	}
	return job
}

// TestSkillExecution 是本单的判据：领取 → 执行 → 写回的四个分支。
func TestSkillExecution(t *testing.T) {
	t.Run("success_keeps_locked_params_verbatim", func(t *testing.T) {
		h := newSkillHarness(t, 0)
		h.runOnce(t)

		if len(h.exec.calls) != 1 {
			t.Fatalf("executor calls = %d, want 1", len(h.exec.calls))
		}
		// **逐字节**：不是数值相等，不是键序无关——下发的就是提交的那段字节。
		if got := string(h.exec.calls[0].LockedParams); got != skillLockedParams {
			t.Fatalf("executor received locked_params = %q, want %q (verbatim)", got, skillLockedParams)
		}
		if len(h.exec.calls[0].LockedParamsHash) != 64 {
			t.Fatalf("locked_params_hash = %q, want a sha256 hex", h.exec.calls[0].LockedParamsHash)
		}

		job := h.get(t)
		if job.Status != RunCompleted || job.ResultStatus != ResultCompleted {
			t.Fatalf("status/result = %s/%s, want completed/completed", job.Status, job.ResultStatus)
		}
		if job.CoreRunID != "core-run-1" {
			t.Fatalf("core_run_id = %q, want core-run-1", job.CoreRunID)
		}
		if job.Attempts != 0 {
			t.Fatalf("attempts = %d, want 0 (first try succeeded)", job.Attempts)
		}
		if len(h.alarm.events) != 0 {
			t.Fatalf("alarm events = %d, want 0", len(h.alarm.events))
		}
	})

	t.Run("retryable_failure_returns_to_pending_then_succeeds", func(t *testing.T) {
		h := newSkillHarness(t, 0)
		h.exec.fn = func(call int, _ SkillJob) (SkillOutcome, error) {
			if call == 1 {
				return SkillOutcome{}, &SkillExecError{Retryable: true, Code: "core_unreachable", Message: "dial tcp: refused"}
			}
			return SkillOutcome{ResultStatus: ResultCompleted, CoreRunID: "core-run-2"}, nil
		}

		h.runOnce(t)
		afterFirst := h.get(t)
		if afterFirst.Status != RunPending {
			t.Fatalf("status after retryable failure = %s, want pending", afterFirst.Status)
		}
		if afterFirst.Attempts != 1 {
			t.Fatalf("attempts = %d, want 1", afterFirst.Attempts)
		}
		if afterFirst.ErrorCode != "core_unreachable" {
			t.Fatalf("error_code = %q, want core_unreachable（保留上一次失败原因）", afterFirst.ErrorCode)
		}
		if len(h.alarm.events) != 0 {
			t.Fatalf("alarm events = %d, want 0（还有预算，不该告警）", len(h.alarm.events))
		}

		h.runOnce(t)
		done := h.get(t)
		if done.Status != RunCompleted || done.CoreRunID != "core-run-2" {
			t.Fatalf("final = %s / %q, want completed / core-run-2", done.Status, done.CoreRunID)
		}
		if done.Attempts != 1 {
			t.Fatalf("attempts = %d, want 1（成功那次不计一次失败）", done.Attempts)
		}
	})

	t.Run("attempts_exhausted_fails_and_alarms", func(t *testing.T) {
		h := newSkillHarness(t, 2)
		h.exec.fn = func(int, SkillJob) (SkillOutcome, error) {
			return SkillOutcome{}, &SkillExecError{Retryable: true, Code: "core_5xx", Message: "upstream 503"}
		}

		h.runOnce(t)
		if job := h.get(t); job.Status != RunPending {
			t.Fatalf("attempt 1 status = %s, want pending", job.Status)
		}
		h.runOnce(t)

		job := h.get(t)
		if job.Status != RunFailed || job.FailureKind != SkillFailureAttemptsExhausted {
			t.Fatalf("status/failure_kind = %s/%s, want failed/attempts_exhausted", job.Status, job.FailureKind)
		}
		if job.Attempts != 2 || job.MaxAttempts != 2 {
			t.Fatalf("attempts = %d/%d, want 2/2", job.Attempts, job.MaxAttempts)
		}
		if job.ErrorCode != "core_5xx" {
			t.Fatalf("error_code = %q, want core_5xx（耗尽不覆盖最后一次失败码）", job.ErrorCode)
		}
		if len(h.alarm.events) != 1 {
			t.Fatalf("alarm events = %d, want 1", len(h.alarm.events))
		}
		if ev := h.alarm.events[0]; ev.FailureKind != SkillFailureAttemptsExhausted || ev.JobID != h.id || ev.Attempts != 2 {
			t.Fatalf("alarm = %+v, want kind=attempts_exhausted job=%s attempts=2", ev, h.id)
		}
	})

	t.Run("non_retryable_400_fails_immediately_with_code", func(t *testing.T) {
		h := newSkillHarness(t, 3)
		h.exec.fn = func(int, SkillJob) (SkillOutcome, error) {
			return SkillOutcome{}, &SkillExecError{
				Retryable: false, Code: "params_unlocked", Message: "backtest refused: locked_params is required", UpstreamStatus: 400,
			}
		}

		h.runOnce(t)
		job := h.get(t)
		if job.Status != RunFailed || job.FailureKind != SkillFailureNonRetryable {
			t.Fatalf("status/failure_kind = %s/%s, want failed/non_retryable", job.Status, job.FailureKind)
		}
		if job.ErrorCode != "params_unlocked" {
			t.Fatalf("error_code = %q, want params_unlocked（对端码原样保留）", job.ErrorCode)
		}
		if job.Attempts != 0 {
			t.Fatalf("attempts = %d, want 0（确定拒绝不消耗重试预算）", job.Attempts)
		}
		if len(h.alarm.events) != 1 || h.alarm.events[0].FailureKind != SkillFailureNonRetryable {
			t.Fatalf("alarm = %+v, want one non_retryable event", h.alarm.events)
		}

		// 再跑一轮：没有可领取的行（不会把已 failed 的行再执行一次）。
		worked, err := h.host.RunOnce(context.Background())
		if err != nil {
			t.Fatalf("second RunOnce: %v", err)
		}
		if worked {
			t.Fatal("second RunOnce claimed a row, want none（failed 行不得再执行）")
		}
	})
}

// TestSkillJobIsSeparateLane 钉住车道隔离：技能行不在 `run.backtest_jobs` 的可见面里。
//
// 这条不是形式检查：外部 worker 用冻结的 `JobQueue.Claim` 派活，如果技能行混进那张
// 表，worker 会拿一个它不认识的请求体（技能身份 + 锁定块）去执行。
func TestSkillJobIsSeparateLane(t *testing.T) {
	h := newSkillHarness(t, 0)

	main := NewMemory()
	if row, err := main.Claim(context.Background(), "w-main", time.Minute); err != nil || row != nil {
		t.Fatalf("main queue claim = %v / %v, want nil / nil（技能行不可见）", row, err)
	}
	if _, err := main.Get(context.Background(), h.id); !errors.Is(err, ErrJobNotFound) {
		t.Fatalf("main queue Get(skill job) = %v, want ErrJobNotFound", err)
	}

	claimed, err := h.store.ClaimSkill(context.Background(), "w-skill", time.Minute)
	if err != nil || claimed == nil {
		t.Fatalf("ClaimSkill = %v / %v, want one row", claimed, err)
	}
	if claimed.ID != h.id {
		t.Fatalf("ClaimSkill id = %s, want %s", claimed.ID, h.id)
	}
}

// TestSkillValidateDoesNotCheckLockedParamKeys 钉住「本仓不复制 core 的三键词表」。
//
// 校验分工：本仓只判「锁定块是 JSON 对象」（否则连原字节下发都做不到）；键是否齐全、
// 值是否是已知口径**归 core**（`tellurion:cmd/analysis/backtest_locked_params.go` 的
// 三码 `params_unlocked` / `locked_params_invalid` / `locked_params_drift`）。
//
// 所以下面这些「看着不合法」的锁定块**必须能入队**：本仓在这里多判一次，就等于
// 造了一份会与 core 漂移的第二真相（core 加键时本仓会拒掉合法请求）。
func TestSkillValidateDoesNotCheckLockedParamKeys(t *testing.T) {
	base := SkillJobInput{
		IdempotencyKey: "k",
		SkillName:      "grid-search",
		SkillVersion:   "1.0.0",
		Request:        []byte(`{}`),
	}

	for _, locked := range []string{
		`{}`,                                // 三键全缺：core 判 params_unlocked 类错误
		`{"unknown_key":1}`,                 // 未知键：core 拒绝，本仓放行
		`{"fill_timing":123}`,               // 值类型不对：core 判 invalid
		`{"slippage_rate":0.001,"extra":1}`, // 多键：同上
	} {
		in := base
		in.LockedParams = []byte(locked)
		if err := in.Validate(); err != nil {
			t.Fatalf("Validate(locked=%s) = %v, want nil（键的语义归 core）", locked, err)
		}
	}

	for _, locked := range []string{``, `null`, `[]`, `"x"`, `123`} {
		in := base
		if locked != "" {
			in.LockedParams = []byte(locked)
		}
		if err := in.Validate(); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("Validate(locked=%q) = %v, want ErrInvalidInput（非对象无法原字节下发）", locked, err)
		}
	}

	// 技能身份与版本同样是必填坐标。
	in := base
	in.LockedParams = []byte(`{}`)
	in.SkillVersion = ""
	if err := in.Validate(); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("Validate(no version) = %v, want ErrInvalidInput", err)
	}
}

// TestSkillJobIdempotency 钉住幂等判据：同键同载荷重放返回原行；
// 同键但换了锁定参数（或请求 / 技能身份）是**另一次**执行 → 冲突。
func TestSkillJobIdempotency(t *testing.T) {
	h := newSkillHarness(t, 0)
	ctx := context.Background()

	again, created, err := h.store.EnqueueSkill(ctx, SkillJobInput{
		IdempotencyKey: "skill-run-1",
		SkillName:      "grid-search",
		SkillVersion:   "1.2.0",
		LockedParams:   []byte(skillLockedParams),
		Request:        []byte(`{"strategy_id":"s-1","start_date":"2026-01-01"}`),
	})
	if err != nil || created || again.ID != h.id {
		t.Fatalf("replay = %v / created=%v / id=%s, want original row", err, created, again.ID)
	}

	_, _, err = h.store.EnqueueSkill(ctx, SkillJobInput{
		IdempotencyKey: "skill-run-1",
		SkillName:      "grid-search",
		SkillVersion:   "1.2.0",
		LockedParams:   []byte(`{"fill_timing":"next_open","slippage_rate":0.001,"commission_rate":0.0001}`),
		Request:        []byte(`{"strategy_id":"s-1","start_date":"2026-01-01"}`),
	})
	if !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("different locked_params under the same key = %v, want ErrIdempotencyConflict", err)
	}
}

// TestReapExpiredSkillJobs 钉住回收：宿主的租约过期后，行回 pending（attempts+1）；
// 预算用尽则落 failed + attempts_exhausted。
func TestReapExpiredSkillJobs(t *testing.T) {
	ctx := context.Background()

	t.Run("requeues_when_budget_remains", func(t *testing.T) {
		h := newSkillHarness(t, 3)
		if _, err := h.store.ClaimSkill(ctx, "w-crashed", time.Minute); err != nil {
			t.Fatalf("ClaimSkill: %v", err)
		}
		h.now = h.now.Add(2 * time.Minute)

		n, err := h.store.ReapExpiredSkills(ctx, h.now)
		if err != nil {
			t.Fatalf("ReapExpiredSkills: %v", err)
		}
		if n != 1 {
			t.Fatalf("reaped = %d, want 1", n)
		}
		job := h.get(t)
		if job.Status != RunPending || job.Attempts != 1 {
			t.Fatalf("status/attempts = %s/%d, want pending/1", job.Status, job.Attempts)
		}
	})

	t.Run("fails_when_budget_exhausted", func(t *testing.T) {
		h := newSkillHarness(t, 1)
		if _, err := h.store.ClaimSkill(ctx, "w-crashed", time.Minute); err != nil {
			t.Fatalf("ClaimSkill: %v", err)
		}
		h.now = h.now.Add(2 * time.Minute)

		if n, err := h.store.ReapExpiredSkills(ctx, h.now); err != nil || n != 1 {
			t.Fatalf("reaped = %d / %v, want 1", n, err)
		}
		job := h.get(t)
		if job.Status != RunFailed || job.FailureKind != SkillFailureAttemptsExhausted {
			t.Fatalf("status/failure_kind = %s/%s, want failed/attempts_exhausted", job.Status, job.FailureKind)
		}
	})

	t.Run("ignores_rows_with_live_lease", func(t *testing.T) {
		h := newSkillHarness(t, 3)
		if _, err := h.store.ClaimSkill(ctx, "w-live", time.Minute); err != nil {
			t.Fatalf("ClaimSkill: %v", err)
		}
		n, err := h.store.ReapExpiredSkills(ctx, h.now.Add(30*time.Second))
		if err != nil || n != 0 {
			t.Fatalf("reaped = %d / %v, want 0（租约未过期）", n, err)
		}
	})
}

// TestSkillHostWritesMergedEvidence 钉住证据表合并后的写入腿（ADR 0005）：
// 技能行收尾时必须同时落一条 `kind=skill`、主体 `skill_job:<job_id>` 的
// `run_evidence` 行，且七项一次查全、锁定参数原字节逐字节保住。
func TestSkillHostWritesMergedEvidence(t *testing.T) {
	ctx := context.Background()
	clock := func() time.Time { return skillBaseTime }
	skills := NewMemorySkills(MemoryOptions{Now: clock})
	evidence := NewMemoryEvidence(nil, MemoryOptions{Now: clock})
	host := NewSkillHost(skills, &recordingExecutor{}, SkillHostOptions{
		WorkerID: "w-skill",
		Lease:    time.Minute,
		Alarm:    &recordingAlarm{},
		Evidence: evidence,
		Now:      clock,
	})

	job, _, err := skills.EnqueueSkill(ctx, SkillJobInput{
		IdempotencyKey: "skill-run-evidence",
		SkillName:      "grid-search",
		SkillVersion:   "1.2.0",
		LockedParams:   []byte(skillLockedParams),
		Request:        []byte(`{"strategy_id":"s-1","start_date":"2026-01-01"}`),
		SubmittedBy:    "svc-core",
	})
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	worked, err := host.RunOnce(ctx)
	if err != nil || !worked {
		t.Fatalf("RunOnce = %v / %v, want one row executed", worked, err)
	}

	rows, err := evidence.ListEvidenceBySubject(ctx, SubjectKindSkillJob, job.ID)
	if err != nil {
		t.Fatalf("list skill evidence: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("skill evidence rows = %d, want 1", len(rows))
	}
	row := rows[0]
	if row.Kind != EvidenceKindSkill || row.SubjectKind != SubjectKindSkillJob || row.SubjectID != job.ID {
		t.Fatalf("evidence subject = %s/%s/%s, want skill/skill_job/%s", row.Kind, row.SubjectKind, row.SubjectID, job.ID)
	}
	if row.RunID != "" {
		t.Fatalf("skill evidence run_id = %q, want empty (subject is a skill job)", row.RunID)
	}

	var payload skillEvidence
	if err := json.Unmarshal(row.Payload, &payload); err != nil {
		t.Fatalf("payload: %v", err)
	}
	if payload.SkillName != "grid-search" || payload.SkillVersion != "1.2.0" || payload.SubmittedBy != "svc-core" {
		t.Fatalf("identity fields lost: %+v", payload)
	}
	// 原字节：证据上的字符串必须与提交的锁定块**逐字节**相同。
	if payload.LockedParamsRaw != skillLockedParams {
		t.Fatalf("locked_params_raw = %q, want verbatim %q", payload.LockedParamsRaw, skillLockedParams)
	}
	_, wantHash, err := CanonicalWithHash([]byte(skillLockedParams))
	if err != nil {
		t.Fatalf("hash: %v", err)
	}
	if payload.LockedParamsHash != wantHash {
		t.Fatalf("locked_params_hash = %q, want %q", payload.LockedParamsHash, wantHash)
	}
	if payload.Status != string(RunCompleted) || payload.ResultStatus != string(ResultCompleted) {
		t.Fatalf("terminal status = %s/%s, want completed/completed", payload.Status, payload.ResultStatus)
	}
	if payload.CoreRunID != "core-run-1" {
		t.Fatalf("core_run_id = %q, want core-run-1", payload.CoreRunID)
	}
	if payload.Attempts != 0 || payload.MaxAttempts != 3 {
		t.Fatalf("attempts = %d/%d, want 0/3", payload.Attempts, payload.MaxAttempts)
	}
}

// brokenEvidence 模拟证据门不可用（写入 / 读出一律失败）。
type brokenEvidence struct{ err error }

func (b brokenEvidence) SaveEvidence(context.Context, *EvidenceRecord) (*EvidenceRecord, error) {
	return nil, b.err
}

func (b brokenEvidence) ListEvidence(context.Context, string) ([]*EvidenceRecord, error) {
	return nil, b.err
}

func (b brokenEvidence) ListEvidenceBySubject(context.Context, string, string) ([]*EvidenceRecord, error) {
	return nil, b.err
}

func (b brokenEvidence) SaveAttempt(context.Context, *EvidenceAttempt) (*EvidenceAttempt, error) {
	return nil, b.err
}

func (b brokenEvidence) ListAttempts(context.Context, string) ([]*EvidenceAttempt, error) {
	return nil, b.err
}

// 证据写失败必须**能查出来**：行仍是 completed（不回 running），但 RunOnce 返回
// 错误（loop 记日志）且发一条 `evidence_not_stored` 告警。没有这条出口，证据缺失
// 会静默消失。
func TestSkillHostEvidenceWriteFailureIsAlarmed(t *testing.T) {
	ctx := context.Background()
	clock := func() time.Time { return skillBaseTime }
	store := NewMemorySkills(MemoryOptions{Now: clock})
	alarm := &recordingAlarm{}
	host := NewSkillHost(store, &recordingExecutor{}, SkillHostOptions{
		WorkerID: "w-skill",
		Lease:    time.Minute,
		Alarm:    alarm,
		Evidence: brokenEvidence{err: errors.New("evidence store down")},
		Now:      clock,
	})

	job, _, err := store.EnqueueSkill(ctx, SkillJobInput{
		IdempotencyKey: "skill-evidence-down",
		SkillName:      "grid-search",
		SkillVersion:   "1.2.0",
		LockedParams:   []byte(skillLockedParams),
		Request:        []byte(`{"strategy_id":"s-1"}`),
		SubmittedBy:    "svc-core",
	})
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	worked, err := host.RunOnce(ctx)
	if !worked || err == nil {
		t.Fatalf("RunOnce = %v / %v, want worked with the evidence error surfaced", worked, err)
	}

	row, getErr := store.GetSkill(ctx, job.ID)
	if getErr != nil {
		t.Fatalf("get: %v", getErr)
	}
	if row.Status != RunCompleted {
		t.Fatalf("row status = %s, want completed (evidence failure must not reopen the run)", row.Status)
	}
	if len(alarm.events) != 1 || alarm.events[0].FailureKind != SkillFailureEvidenceNotStored {
		t.Fatalf("alarms = %+v, want one %s event", alarm.events, SkillFailureEvidenceNotStored)
	}
	if alarm.events[0].Code != "evidence_write_failed" {
		t.Fatalf("alarm code = %q, want evidence_write_failed", alarm.events[0].Code)
	}
}

// TestSkillHostRunStopsWithContext 钉住 loop 的退出：ctx 取消后 Run 返回，不再领取。
func TestSkillHostRunStopsWithContext(t *testing.T) {
	h := newSkillHarness(t, 0)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		h.host.Run(ctx, time.Millisecond)
		close(done)
	}()
	time.Sleep(20 * time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("SkillHost.Run did not return after context cancellation")
	}

	job := h.get(t)
	if job.Status != RunCompleted {
		t.Fatalf("status = %s, want completed（loop 应该跑完一轮再退出）", job.Status)
	}
	if !bytes.Equal(job.LockedParams, []byte(skillLockedParams)) {
		t.Fatalf("stored locked_params = %q, want verbatim %q", job.LockedParams, skillLockedParams)
	}
}
