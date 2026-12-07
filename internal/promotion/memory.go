package promotion

// Store 的进程内实现（单机 / 测试用；重启即丢）。与 pgstore.Promotion 同口径：
// 只追加、ID 升序分配、出库深拷贝、身份判重在写侧完成（实现间语义不漂移）。

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// MemoryOptions 是内存实现的装配项。
type MemoryOptions struct {
	// Now 是时钟（created_at / 例外到期判定都走它）；nil = time.Now。
	Now func() time.Time
}

// MemoryStore 是 Store 的进程内实现。
type MemoryStore struct {
	mu          sync.Mutex
	now         func() time.Time
	nextID      int64
	transitions map[string][]TransitionRecord // definition_hash → ID 升序
	reviews     map[string][]ReviewRecord     // definition_hash → ID 升序
	reviewIDs   map[string]int                // review_id → 定义内下标（判重）
}

// 编译期断言：方法集少一个就是实现方全红。
var _ Store = (*MemoryStore)(nil)

// NewMemoryStore 构造内存账本。
func NewMemoryStore(opts MemoryOptions) *MemoryStore {
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	return &MemoryStore{
		now:         now,
		transitions: make(map[string][]TransitionRecord),
		reviews:     make(map[string][]ReviewRecord),
		reviewIDs:   make(map[string]int),
	}
}

// AppendTransition 见 Store 契约。
func (m *MemoryStore) AppendTransition(_ context.Context, rec TransitionRecord) (TransitionRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, row := range m.transitions[rec.Transition.DefinitionHash] {
		if row.TransitionHash == rec.TransitionHash {
			return TransitionRecord{}, fmt.Errorf("%w: transition_hash %s already recorded",
				ErrConflict, rec.TransitionHash)
		}
	}
	m.nextID++
	rec.ID = m.nextID
	rec.CreatedAt = m.now().UTC()
	m.transitions[rec.Transition.DefinitionHash] =
		append(m.transitions[rec.Transition.DefinitionHash], rec)
	return rec.Clone(), nil
}

// FindTransition 见 Store 契约。
func (m *MemoryStore) FindTransition(_ context.Context, definitionHash, transitionHash string) (*TransitionRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, row := range m.transitions[definitionHash] {
		if row.TransitionHash == transitionHash {
			out := row.Clone()
			return &out, nil
		}
	}
	return nil, nil
}

// ListTransitions 见 Store 契约。
func (m *MemoryStore) ListTransitions(_ context.Context, definitionHash string) ([]TransitionRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	rows := m.transitions[definitionHash]
	out := make([]TransitionRecord, 0, len(rows))
	for _, row := range rows {
		out = append(out, row.Clone())
	}
	return out, nil
}

// AppendReview 见 Store 契约（幂等判据在写侧：同 review_id 同载荷 created=false，
// 不同载荷 ErrConflict）。
func (m *MemoryStore) AppendReview(_ context.Context, rec ReviewRecord) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	rows := m.reviews[rec.DefinitionHash]
	for _, row := range rows {
		if row.ReviewID != rec.ReviewID {
			continue
		}
		if row.SamePayload(rec) {
			return false, nil
		}
		return false, fmt.Errorf("%w: review_id %s already recorded with a different payload",
			ErrConflict, rec.ReviewID)
	}
	m.nextID++
	in := rec
	in.ID = m.nextID
	in.CreatedAt = m.now().UTC()
	m.reviews[in.DefinitionHash] = append(rows, in)
	m.reviewIDs[in.ReviewID] = len(rows)
	return true, nil
}

// FindReview 见 Store 契约。
func (m *MemoryStore) FindReview(_ context.Context, reviewID string) (*ReviewRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, rows := range m.reviews {
		for _, row := range rows {
			if row.ReviewID == reviewID {
				out := row.Clone()
				return &out, nil
			}
		}
	}
	return nil, nil
}

// ListReviews 见 Store 契约。
func (m *MemoryStore) ListReviews(_ context.Context, definitionHash string) ([]ReviewRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	rows := m.reviews[definitionHash]
	out := make([]ReviewRecord, 0, len(rows))
	for _, row := range rows {
		out = append(out, row.Clone())
	}
	return out, nil
}
