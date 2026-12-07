package forwardpaper

// Store 的进程内实现（单机 / 测试用；重启即丢）。与 pgstore.ForwardPaper 同口径：
// spec 冲突在写侧判定、run 行幂等 upsert、SetState CAS、出库深拷贝——两个实现的
// 语义不漂移，差异只允许出现在「多进程原子性」这一层。

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"

	cfp "github.com/ruoxizhnya/tellurion-contracts/forwardpaper"
)

// MemoryStore 是 Store 的进程内实现。
type MemoryStore struct {
	mu      sync.Mutex
	specs   map[string]Spec        // paper_id → spec
	states  map[string]State       // paper_id → 物化运行态
	reasons map[string]string      // paper_id → state_reason
	byHash  map[string]string      // spec_hash → paper_id（指纹唯一）
	runs    map[string][]RunRecord // paper_id → trading_day 升序
}

// 编译期断言：方法集少一个就是实现方全红。
var _ Store = (*MemoryStore)(nil)

// NewMemoryStore 构造内存 store。
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		specs:   make(map[string]Spec),
		states:  make(map[string]State),
		reasons: make(map[string]string),
		byHash:  make(map[string]string),
		runs:    make(map[string][]RunRecord),
	}
}

// SaveSpec 见 Store 契约。
func (m *MemoryStore) SaveSpec(_ context.Context, spec Spec) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if existing, ok := m.specs[spec.PaperID]; ok {
		if existing.SpecHash == spec.SpecHash {
			return false, nil
		}
		return false, fmt.Errorf("%w: paper_id %s 已注册为另一份 spec（既有 %s ≠ 本次 %s）；spec 一经 registered 不可改，改 = 新 paper_id",
			ErrPaperIDConflict, spec.PaperID, existing.SpecHash, spec.SpecHash)
	}
	if otherID, ok := m.byHash[spec.SpecHash]; ok {
		return false, fmt.Errorf("%w: spec_hash %s 已被 paper_id %s 注册（同一份预注册指纹只能有一个身份）",
			ErrSpecHashConflict, spec.SpecHash, otherID)
	}
	m.specs[spec.PaperID] = cloneSpec(spec)
	m.states[spec.PaperID] = cfp.StateRegistered
	m.reasons[spec.PaperID] = ""
	m.byHash[spec.SpecHash] = spec.PaperID
	return true, nil
}

// GetSpec 见 Store 契约。
func (m *MemoryStore) GetSpec(_ context.Context, paperID string) (SpecRow, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	spec, ok := m.specs[paperID]
	if !ok {
		return SpecRow{}, fmt.Errorf("%w: %s", ErrPaperNotFound, paperID)
	}
	return SpecRow{Spec: cloneSpec(spec), State: m.states[paperID], Reason: m.reasons[paperID]}, nil
}

// ListSpecsByDefinition 见 Store 契约。
func (m *MemoryStore) ListSpecsByDefinition(_ context.Context, definitionHash string) ([]SpecRow, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]SpecRow, 0, 2)
	for paperID, spec := range m.specs {
		if strings.TrimSpace(spec.DefinitionHash) != definitionHash {
			continue
		}
		out = append(out, SpecRow{Spec: cloneSpec(spec), State: m.states[paperID], Reason: m.reasons[paperID]})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Spec.RegisteredAt != out[j].Spec.RegisteredAt {
			return out[i].Spec.RegisteredAt > out[j].Spec.RegisteredAt
		}
		return out[i].Spec.PaperID > out[j].Spec.PaperID
	})
	return out, nil
}

// SetState 见 Store 契约（CAS：当前态 ≠ from 即拒，不静默覆盖）。
func (m *MemoryStore) SetState(_ context.Context, paperID string, from, to State, reason string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.specs[paperID]; !ok {
		return fmt.Errorf("%w: %s", ErrPaperNotFound, paperID)
	}
	if cur := m.states[paperID]; cur != from {
		return fmt.Errorf("%w: paper %s 当前态是 %s，请求的 from=%s", ErrInvalidTransition, paperID, cur, from)
	}
	m.states[paperID] = to
	m.reasons[paperID] = reason
	return nil
}

// SaveRun 见 Store 契约（同日幂等读回，不追加、不覆盖）。
func (m *MemoryStore) SaveRun(_ context.Context, rec RunRecord) (RunRecord, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	rows := m.runs[rec.PaperID]
	for _, row := range rows {
		if row.TradingDay == rec.TradingDay {
			return cloneRun(row), false, nil
		}
	}
	in := cloneRun(rec)
	m.runs[rec.PaperID] = append(rows, in)
	return cloneRun(in), true, nil
}

// ListRuns 见 Store 契约（trading_day 升序）。
func (m *MemoryStore) ListRuns(_ context.Context, paperID string) ([]RunRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	rows := m.runs[paperID]
	out := make([]RunRecord, 0, len(rows))
	for _, row := range rows {
		out = append(out, cloneRun(row))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].TradingDay < out[j].TradingDay })
	return out, nil
}

// cloneSpec 深拷贝（StopConditions 是切片，出库 / 入参不共享底层数组）。
func cloneSpec(s Spec) Spec {
	out := s
	out.StopConditions = append([]cfp.StopCondition(nil), s.StopConditions...)
	return out
}

// cloneRun 深拷贝（Metrics 是 map，同理）。
func cloneRun(r RunRecord) RunRecord {
	out := r
	if r.Metrics != nil {
		out.Metrics = make(map[string]float64, len(r.Metrics))
		for k, v := range r.Metrics {
			out.Metrics[k] = v
		}
	}
	return out
}
