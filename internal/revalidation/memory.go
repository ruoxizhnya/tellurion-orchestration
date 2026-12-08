package revalidation

// 证据账本的进程内实现（单机 / 测试用；重启即丢）。
//
// 与 `pgstore.Evidence` 同口径：写入前走 `queue.PrepareEvidence`（payload 归一 +
// 按 kind 校验必填坐标 + 主体归一），出库深拷贝；未知主体返回空切片（不是错误，
// 与 queue 的读面同一约定）。它**不模拟** PG 的外键：主体是策略定义，没有对应表。

import (
	"context"
	"sync"
	"time"

	"tellurion-orchestration/internal/queue"
)

// MemoryEvidence 是 EvidenceStore 的进程内实现。
type MemoryEvidence struct {
	mu      sync.Mutex
	now     func() time.Time
	records []*queue.EvidenceRecord
	byID    map[string]*queue.EvidenceRecord
}

// 编译期断言：方法集少一个就是实现方全红。
var _ EvidenceStore = (*MemoryEvidence)(nil)

// MemoryOptions 是可注入项。
type MemoryOptions struct {
	// Now 返回当前时间（默认 time.Now；测试固定时钟）。
	Now func() time.Time
}

// NewMemoryEvidence 构造内存账本。
func NewMemoryEvidence(opts MemoryOptions) *MemoryEvidence {
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	return &MemoryEvidence{now: now, byID: make(map[string]*queue.EvidenceRecord)}
}

// SaveEvidence 见 EvidenceStore 契约。
func (m *MemoryEvidence) SaveEvidence(_ context.Context, rec *queue.EvidenceRecord) (*queue.EvidenceRecord, error) {
	if rec == nil {
		return nil, ErrInvalidRequest
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	in := rec.Clone()
	if in.EvidenceID == "" {
		in.EvidenceID = queue.NewRunID()
	}
	if in.CreatedAt.IsZero() {
		in.CreatedAt = m.now().UTC()
	}
	if err := queue.PrepareEvidence(&in); err != nil {
		return nil, err
	}
	if _, ok := m.byID[in.EvidenceID]; ok {
		return nil, ErrInvalidRequest
	}
	m.byID[in.EvidenceID] = &in
	m.records = append(m.records, &in)
	return cloneEvidence(in), nil
}

// ListEvidenceBySubject 见 EvidenceStore 契约（按写入顺序；未知主体 = 空切片）。
func (m *MemoryEvidence) ListEvidenceBySubject(_ context.Context, subjectKind, subjectID string) ([]*queue.EvidenceRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]*queue.EvidenceRecord, 0, len(m.records))
	for _, record := range m.records {
		if record.SubjectKind == subjectKind && record.SubjectID == subjectID {
			out = append(out, cloneEvidence(*record))
		}
	}
	return out, nil
}

// Len 返回总行数（测试用：幂等用例要断言「只写了一行」）。
func (m *MemoryEvidence) Len() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.records)
}

func cloneEvidence(in queue.EvidenceRecord) *queue.EvidenceRecord {
	out := in.Clone()
	return &out
}
