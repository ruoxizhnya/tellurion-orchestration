package queue

// `run.skill_jobs` 的进程内实现（技能宿主执行，I-V40.P3）。
//
// 与 `Memory` 的分工：这张表是**另一条车道**，所以它有自己的锁与自己的 map，
// 不共享 `Memory.jobs`——共享就等于让外部 `Claim` 看得见技能行（ADR 0005）。
//
// 行为与 PG 实现逐条同形（领取顺序、租约判据、attempts 语义），否则同一份配置
// 在两个实现下会跑出两种结论。

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

// MemorySkills 是 SkillJobStore 的进程内实现：进程重启即丢（仅单机 / 测试用）。
type MemorySkills struct {
	mu     sync.Mutex
	jobs   map[string]*SkillJob
	byKey  map[string]string // idempotency_key → job id
	now    func() time.Time
	newID  func() string
	maxAtt int
}

// 编译期断言：方法集少一个就是实现方全红。
var _ SkillJobStore = (*MemorySkills)(nil)

// NewMemorySkills 构造内存技能队列。opts 最多取第一个非零项（与 NewMemory 同形）。
func NewMemorySkills(opts ...MemoryOptions) *MemorySkills {
	var o MemoryOptions
	if len(opts) > 0 {
		o = opts[0]
	}
	m := &MemorySkills{
		jobs:   make(map[string]*SkillJob),
		byKey:  make(map[string]string),
		now:    o.Now,
		newID:  o.NewID,
		maxAtt: ResolveMaxAttempts(o.DefaultMaxAttempts, 0),
	}
	if m.now == nil {
		m.now = time.Now
	}
	if m.newID == nil {
		m.newID = randomID
	}
	return m
}

// EnqueueSkill 见 SkillJobStore 的契约注释。
//
// 幂等判据 = 幂等键 + 请求 hash + 锁定参数 hash + 技能身份（名/版本）：同键但
// 后三者任一不同 → ErrIdempotencyConflict。只比请求 hash 是不够的：同一份回测
// 请求配另一套锁定参数，是**另一次**技能执行。
func (m *MemorySkills) EnqueueSkill(ctx context.Context, in SkillJobInput) (*SkillJob, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if err := in.Validate(); err != nil {
		return nil, false, err
	}
	in = in.Normalize()
	canonical, requestHash, err := CanonicalWithHash(in.Request)
	if err != nil {
		return nil, false, err
	}
	_, lockedHash, err := CanonicalWithHash(in.LockedParams)
	if err != nil {
		return nil, false, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	key := strings.TrimSpace(in.IdempotencyKey)
	if id, ok := m.byKey[key]; ok {
		existing := m.jobs[id]
		if existing.RequestHash != requestHash || existing.LockedParamsHash != lockedHash ||
			existing.SkillName != strings.TrimSpace(in.SkillName) ||
			existing.SkillVersion != strings.TrimSpace(in.SkillVersion) ||
			existing.TriggerKind != in.TriggerKind || existing.Priority != in.Priority {
			return nil, false, fmt.Errorf("%w: key %q reused with a different skill run", ErrIdempotencyConflict, key)
		}
		out := existing.Clone()
		return &out, false, nil
	}

	row := &SkillJob{
		ID:               m.newID(),
		IdempotencyKey:   key,
		SkillName:        strings.TrimSpace(in.SkillName),
		SkillVersion:     strings.TrimSpace(in.SkillVersion),
		LockedParams:     append([]byte(nil), in.LockedParams...),
		LockedParamsHash: lockedHash,
		RequestJSON:      canonical,
		RequestHash:      requestHash,
		SubmittedBy:      strings.TrimSpace(in.SubmittedBy),
		TriggerKind:      in.TriggerKind,
		Priority:         in.Priority,
		Status:           RunPending,
		MaxAttempts:      ResolveMaxAttempts(m.maxAtt, in.MaxAttempts),
		CreatedAt:        m.now().UTC(),
	}
	if _, dup := m.jobs[row.ID]; dup {
		return nil, false, fmt.Errorf("%w: duplicate skill job id %q", ErrInvalidInput, row.ID)
	}
	m.jobs[row.ID] = row
	m.byKey[key] = row.ID
	out := row.Clone()
	return &out, true, nil
}

// ClaimSkill 见 SkillJobStore 的契约注释。顺序：created_at 升序 → id 升序。
func (m *MemorySkills) ClaimSkill(ctx context.Context, workerID string, lease time.Duration) (*SkillJob, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(workerID) == "" || lease <= 0 {
		return nil, fmt.Errorf("%w: worker_id and positive lease are required", ErrInvalidInput)
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	var pending []*SkillJob
	for _, j := range m.jobs {
		if j.Status == RunPending {
			pending = append(pending, j)
		}
	}
	if len(pending) == 0 {
		return nil, nil
	}
	sort.Slice(pending, func(a, b int) bool {
		// 车道优先：priority DESC（调度触发是保留低值，永远排在显式提交之后），
		// 同车道再按 created_at → id，与 PG 实现逐键同形。
		if pending[a].Priority != pending[b].Priority {
			return pending[a].Priority > pending[b].Priority
		}
		if !pending[a].CreatedAt.Equal(pending[b].CreatedAt) {
			return pending[a].CreatedAt.Before(pending[b].CreatedAt)
		}
		return pending[a].ID < pending[b].ID
	})

	best := pending[0]
	at := m.now().UTC()
	best.Status = RunRunning
	best.WorkerID = workerID
	best.LeaseUntil = at.Add(lease)
	if best.StartedAt.IsZero() {
		best.StartedAt = at
	}
	out := best.Clone()
	return &out, nil
}

// CompleteSkill 见 SkillJobStore 的契约注释。
func (m *MemorySkills) CompleteSkill(ctx context.Context, id, workerID string, outcome SkillOutcome) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := outcome.Validate(); err != nil {
		return err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	row, ok := m.jobs[id]
	if !ok {
		return fmt.Errorf("%w: %s", ErrJobNotFound, id)
	}
	// 同终态同载荷 → nil（重放收敛）；同终态不同载荷 → 冲突（不许覆盖）。
	if row.Status == RunCompleted {
		if row.ResultStatus == outcome.ResultStatus && row.CoreRunID == outcome.CoreRunID {
			return nil
		}
		return fmt.Errorf("%w: %s already completed with a different payload", ErrInvalidTransition, id)
	}
	if err := m.checkRunningLocked(row, workerID); err != nil {
		return err
	}

	row.Status = RunCompleted
	row.ResultStatus = outcome.ResultStatus
	row.CoreRunID = strings.TrimSpace(outcome.CoreRunID)
	row.FailureKind = ""
	row.ErrorCode = ""
	row.ErrorMessage = ""
	row.LeaseUntil = time.Time{}
	row.CompletedAt = m.now().UTC()
	return nil
}

// RetrySkill 见 SkillJobStore 的契约注释。返回更新后的行。
func (m *MemorySkills) RetrySkill(ctx context.Context, id, workerID, code, message string) (*SkillJob, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	row, err := m.runningLocked(id, workerID)
	if err != nil {
		return nil, err
	}
	row.Attempts++
	row.ErrorCode = code
	row.ErrorMessage = message
	row.LeaseUntil = time.Time{}
	if row.Attempts >= row.MaxAttempts {
		row.Status = RunFailed
		row.FailureKind = SkillFailureAttemptsExhausted
		row.CompletedAt = m.now().UTC()
	} else {
		row.Status = RunPending
	}
	out := row.Clone()
	return &out, nil
}

// FailSkill 见 SkillJobStore 的契约注释。
func (m *MemorySkills) FailSkill(ctx context.Context, id, workerID, code, message string) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	row, err := m.runningLocked(id, workerID)
	if err != nil {
		return err
	}
	row.Status = RunFailed
	row.FailureKind = SkillFailureNonRetryable
	row.ErrorCode = code
	row.ErrorMessage = message
	row.LeaseUntil = time.Time{}
	row.CompletedAt = m.now().UTC()
	return nil
}

// GetSkill 见 SkillJobStore 的契约注释。
func (m *MemorySkills) GetSkill(ctx context.Context, id string) (*SkillJob, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	row, ok := m.jobs[id]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrJobNotFound, id)
	}
	out := row.Clone()
	return &out, nil
}

// QueueDepth 见 SkillJobStore 的契约注释。
func (m *MemorySkills) QueueDepth(ctx context.Context) (SkillQueueDepth, error) {
	if err := ctx.Err(); err != nil {
		return SkillQueueDepth{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var out SkillQueueDepth
	for _, row := range m.jobs {
		if row.Status != RunPending {
			continue
		}
		if row.TriggerKind == SkillTriggerSchedule {
			out.Scheduled++
		} else {
			out.Explicit++
		}
	}
	return out, nil
}

// ReapExpiredSkills 见 SkillJobStore 的契约注释。判据 `lease_until <= now`（含等于）。
func (m *MemorySkills) ReapExpiredSkills(ctx context.Context, now time.Time) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	at := now
	if at.IsZero() {
		at = m.now()
	}
	at = at.UTC()

	m.mu.Lock()
	defer m.mu.Unlock()

	n := 0
	for _, row := range m.jobs {
		if row.Status != RunRunning || row.LeaseUntil.IsZero() || at.Before(row.LeaseUntil) {
			continue
		}
		row.Attempts++
		row.LeaseUntil = time.Time{}
		if row.Attempts >= row.MaxAttempts {
			row.Status = RunFailed
			row.FailureKind = SkillFailureAttemptsExhausted
			row.CompletedAt = at
		} else {
			row.Status = RunPending
		}
		n++
	}
	return n, nil
}

// runningLocked 取一条**正在被 workerID 持租约**的行。
func (m *MemorySkills) runningLocked(id, workerID string) (*SkillJob, error) {
	row, ok := m.jobs[id]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrJobNotFound, id)
	}
	if err := m.checkRunningLocked(row, workerID); err != nil {
		return nil, err
	}
	return row, nil
}

// checkRunningLocked 是「这条行现在能被这个 owner 改」的判据。
//
// 三条错误与 PG 实现同口径：未知 id 由调用方先判；终态 / 非 running →
// ErrInvalidTransition；非 owner / 租约过期 → ErrLeaseLost（worker 拿到它必须立即停手）。
func (m *MemorySkills) checkRunningLocked(row *SkillJob, workerID string) error {
	if row.Terminal() {
		return fmt.Errorf("%w: %s is %s", ErrInvalidTransition, row.ID, row.Status)
	}
	if row.Status != RunRunning {
		return fmt.Errorf("%w: %s is %s", ErrInvalidTransition, row.ID, row.Status)
	}
	if row.WorkerID != workerID || (!row.LeaseUntil.IsZero() && !m.now().UTC().Before(row.LeaseUntil)) {
		return fmt.Errorf("%w: %s is not held by %s", ErrLeaseLost, row.ID, workerID)
	}
	return nil
}
