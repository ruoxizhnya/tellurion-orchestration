package queue

// `EvidenceStore` 的内存实现（单进程 / 测试装配）。
//
// 与 `MemoryArtifacts` 同构：先归一、再落库、出库一律深拷贝。差异只有一条——证据
// 只追加，因此没有「同 key 冲突」分支，`EvidenceID` 由调用方或本实现生成。

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// MemoryEvidence 是 `EvidenceStore` 的内存实现。
type MemoryEvidence struct {
	mu       sync.Mutex
	rows     []*EvidenceRecord
	attempts []*EvidenceAttempt
	now      func() time.Time
	newID    func() string
	// runs 用来复刻 PG 的外键语义；nil = 不做存在性检查（仅测试构造允许）。
	runs *Memory
}

var _ EvidenceStore = (*MemoryEvidence)(nil)

// NewMemoryEvidence 构造内存证据门。`runs` 非 nil 时，写入前会像 PG 外键一样检查
// run 是否存在（两套实现同一个报错，避免「内存绿 / PG 红」）。
func NewMemoryEvidence(runs *Memory, opts ...MemoryOptions) *MemoryEvidence {
	var o MemoryOptions
	if len(opts) > 0 {
		o = opts[0]
	}
	m := &MemoryEvidence{runs: runs, now: o.Now, newID: o.NewID}
	if m.now == nil {
		m.now = time.Now
	}
	if m.newID == nil {
		m.newID = randomID
	}
	return m
}

// SaveEvidence 追加一行证据（先归一、再检查主体 run、最后生成 id / 时间）。
func (m *MemoryEvidence) SaveEvidence(ctx context.Context, rec *EvidenceRecord) (*EvidenceRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if rec == nil {
		return nil, fmt.Errorf("%w: nil evidence record", ErrInvalidInput)
	}
	row := rec.Clone()
	if row.EvidenceID == "" {
		row.EvidenceID = m.newID()
	}
	row.CreatedAt = m.now().UTC()
	if err := PrepareEvidence(&row); err != nil {
		return nil, err
	}
	if m.runs != nil && row.RunID != "" {
		// 内存实现没有外键：显式查一次，和 PG 的 23503 映射到同一个 ErrJobNotFound。
		// 技能证据（主体是 skill_job）没有 run_id，这里不查——它的主体由
		// `run.skill_jobs` 的行证明，PG 侧也没有跨表外键。
		if _, err := m.runs.Get(ctx, row.RunID); err != nil {
			return nil, err
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	for _, existing := range m.rows {
		if existing.EvidenceID == row.EvidenceID {
			// 与 PG 的主键冲突同一条报错：证据只追加，但不能有两条同一个 id
			// （那会让「按 id 引用证据」产生二义）。
			return nil, fmt.Errorf("%w: duplicate evidence id %q", ErrInvalidInput, row.EvidenceID)
		}
	}
	m.rows = append(m.rows, &row)
	return cloneEvidence(&row), nil
}

// ListEvidence 返回指向 runID 的证据，按写入顺序（追加即序，不做二义排序）。
//
// 旧读面：只看 `run_id`。技能证据没有 run_id，因此永远不会出现在这里——
// 要按主体（含技能行）查，用 ListEvidenceBySubject。
func (m *MemoryEvidence) ListEvidence(ctx context.Context, runID string) ([]*EvidenceRecord, error) {
	return m.listEvidence(ctx, func(rec *EvidenceRecord) bool { return rec.RunID == runID })
}

// ListEvidenceBySubject 返回指向某个主体（run / skill_job）的证据，按写入顺序。
//
// 与 ListEvidence 是同一张表的两个入口：主体是 run 时两者结果一致（主体归一后
// `run_id == subject_id`），主体是 skill_job 时只有这里查得到。
func (m *MemoryEvidence) ListEvidenceBySubject(ctx context.Context, subjectKind, subjectID string) ([]*EvidenceRecord, error) {
	return m.listEvidence(ctx, func(rec *EvidenceRecord) bool {
		return rec.SubjectKind == subjectKind && rec.SubjectID == subjectID
	})
}

func (m *MemoryEvidence) listEvidence(ctx context.Context, match func(*EvidenceRecord) bool) ([]*EvidenceRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]*EvidenceRecord, 0, len(m.rows))
	for _, row := range m.rows {
		if match(row) {
			out = append(out, cloneEvidence(row))
		}
	}
	return out, nil
}

func cloneEvidence(rec *EvidenceRecord) *EvidenceRecord {
	if rec == nil {
		return nil
	}
	out := rec.Clone()
	return &out
}

// SaveAttempt 追加一条失败尝试（与 SaveEvidence 同构：先归一、再查主体、后生成 id）。
func (m *MemoryEvidence) SaveAttempt(ctx context.Context, rec *EvidenceAttempt) (*EvidenceAttempt, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if rec == nil {
		return nil, fmt.Errorf("%w: nil evidence attempt", ErrInvalidInput)
	}
	row := rec.Clone()
	if row.AttemptID == "" {
		row.AttemptID = m.newID()
	}
	row.CreatedAt = m.now().UTC()
	if err := PrepareEvidenceAttempt(&row); err != nil {
		return nil, err
	}
	if m.runs != nil {
		if _, err := m.runs.Get(ctx, row.RunID); err != nil {
			return nil, err
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	for _, existing := range m.attempts {
		if existing.AttemptID == row.AttemptID {
			return nil, fmt.Errorf("%w: duplicate evidence attempt id %q", ErrInvalidInput, row.AttemptID)
		}
	}
	m.attempts = append(m.attempts, &row)
	out := row.Clone()
	return &out, nil
}

// ListAttempts 返回指向 runID 的失败尝试，按写入顺序（追加即序）。
func (m *MemoryEvidence) ListAttempts(ctx context.Context, runID string) ([]*EvidenceAttempt, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]*EvidenceAttempt, 0, len(m.attempts))
	for _, row := range m.attempts {
		if row.RunID == runID {
			clone := row.Clone()
			out = append(out, &clone)
		}
	}
	return out, nil
}
