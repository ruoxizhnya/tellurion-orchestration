package dualrun

// Store 的进程内实现（单机 / 测试用；重启即丢）。与 pgstore.DualRun 同口径：
// spec 冲突在写侧判定、日行幂等读回、SetState CAS、出库深拷贝——两个实现的语义
// 不漂移，差异只允许出现在「多进程原子性」这一层。

import (
	"context"
	"fmt"
	"sort"
	"sync"
)

// MemoryStore 是 Store 的进程内实现。
type MemoryStore struct {
	mu       sync.Mutex
	specs    map[string]Spec              // dual_run_id → spec
	states   map[string]State             // dual_run_id → 物化运行态
	reasons  map[string]string            // dual_run_id → state_reason
	byHash   map[string]string            // spec_hash → dual_run_id（指纹唯一）
	days     map[string][]DayRow          // dual_run_id → trading_day 升序
	switches map[string][]AuthoritySwitch // dual_run_id → 追加顺序
	bySwID   map[string]AuthoritySwitch   // switch_id → 行（主键）
}

// 编译期断言：方法集少一个就是实现方全红。
var _ Store = (*MemoryStore)(nil)

// NewMemoryStore 构造内存 store。
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		specs:    make(map[string]Spec),
		states:   make(map[string]State),
		reasons:  make(map[string]string),
		byHash:   make(map[string]string),
		days:     make(map[string][]DayRow),
		switches: make(map[string][]AuthoritySwitch),
		bySwID:   make(map[string]AuthoritySwitch),
	}
}

// SaveSpec 见 Store 契约。
func (m *MemoryStore) SaveSpec(_ context.Context, spec Spec) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if existing, ok := m.specs[spec.DualRunID]; ok {
		if existing.SpecHash == spec.SpecHash {
			return false, nil
		}
		return false, fmt.Errorf("%w: dual_run_id %s 已注册为另一份 spec（既有 %s ≠ 本次 %s）；spec 一经 registered 不可改，改 = 新 dual_run_id",
			ErrSpecConflict, spec.DualRunID, existing.SpecHash, spec.SpecHash)
	}
	if otherID, ok := m.byHash[spec.SpecHash]; ok {
		return false, fmt.Errorf("%w: spec_hash %s 已被 dual_run_id %s 注册（同一份预注册指纹只能有一个身份）",
			ErrSpecConflict, spec.SpecHash, otherID)
	}
	m.specs[spec.DualRunID] = spec
	m.states[spec.DualRunID] = StateRegistered
	m.reasons[spec.DualRunID] = ""
	m.byHash[spec.SpecHash] = spec.DualRunID
	return true, nil
}

// GetSpec 见 Store 契约。
func (m *MemoryStore) GetSpec(_ context.Context, dualRunID string) (SpecRow, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	spec, ok := m.specs[dualRunID]
	if !ok {
		return SpecRow{}, fmt.Errorf("%w: %s", ErrSpecNotFound, dualRunID)
	}
	return SpecRow{Spec: spec, State: m.states[dualRunID], Reason: m.reasons[dualRunID]}, nil
}

// SetState 见 Store 契约（CAS：当前态 ≠ from 即拒，不静默覆盖）。
func (m *MemoryStore) SetState(_ context.Context, dualRunID string, from, to State, reason string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.specs[dualRunID]; !ok {
		return fmt.Errorf("%w: %s", ErrSpecNotFound, dualRunID)
	}
	if cur := m.states[dualRunID]; cur != from {
		return fmt.Errorf("%w: dual run %s 当前态是 %s，请求的 from=%s", ErrInvalidTransition, dualRunID, cur, from)
	}
	m.states[dualRunID] = to
	m.reasons[dualRunID] = reason
	return nil
}

// SaveDay 见 Store 契约（同日幂等读回，不追加、不覆盖）。
func (m *MemoryStore) SaveDay(_ context.Context, rec DailyRecord, hash string) (DayRow, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.specs[rec.DualRunID]; !ok {
		return DayRow{}, false, fmt.Errorf("%w: %s", ErrSpecNotFound, rec.DualRunID)
	}
	rows := m.days[rec.DualRunID]
	for _, row := range rows {
		if row.Record.TradingDay == rec.TradingDay {
			return cloneDayRow(row), false, nil
		}
	}
	in := DayRow{Record: cloneDaily(rec), Hash: hash}
	m.days[rec.DualRunID] = append(rows, in)
	return cloneDayRow(in), true, nil
}

// ListDays 见 Store 契约（trading_day 升序）。
func (m *MemoryStore) ListDays(_ context.Context, dualRunID string) ([]DayRow, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	rows := m.days[dualRunID]
	out := make([]DayRow, 0, len(rows))
	for _, row := range rows {
		out = append(out, cloneDayRow(row))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Record.TradingDay < out[j].Record.TradingDay })
	return out, nil
}

// SaveSwitch 见 Store 契约（同 switch_id 同指纹幂等，不同指纹冲突）。
func (m *MemoryStore) SaveSwitch(_ context.Context, sw AuthoritySwitch) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if existing, ok := m.bySwID[sw.SwitchID]; ok {
		if existing.SwitchHash == sw.SwitchHash {
			return false, nil
		}
		return false, fmt.Errorf("%w: switch_id %s 已记录为另一份裁决（既有 %s ≠ 本次 %s）",
			ErrSwitchConflict, sw.SwitchID, existing.SwitchHash, sw.SwitchHash)
	}
	m.bySwID[sw.SwitchID] = sw
	m.switches[sw.DualRunID] = append(m.switches[sw.DualRunID], sw)
	return true, nil
}

// ListSwitches 见 Store 契约（追加顺序）。
func (m *MemoryStore) ListSwitches(_ context.Context, dualRunID string) ([]AuthoritySwitch, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	rows := m.switches[dualRunID]
	out := make([]AuthoritySwitch, 0, len(rows))
	out = append(out, rows...)
	return out, nil
}

// cloneDayRow 深拷贝一行日账（两张链的 decision_ids 与结论的两个切片都不共享底层数组）。
func cloneDayRow(row DayRow) DayRow {
	return DayRow{Record: cloneDaily(row.Record), Hash: row.Hash}
}

// cloneDaily 深拷贝日账（切片出库 / 入参不共享）。
func cloneDaily(r DailyRecord) DailyRecord {
	out := r
	out.Candidate = cloneChainDay(r.Candidate)
	out.Authority = cloneChainDay(r.Authority)
	out.Diff = cloneDiff(r.Diff)
	return out
}

// cloneChainDay 深拷贝一条链的当日事实。
func cloneChainDay(c ChainDay) ChainDay {
	out := c
	out.DecisionIDs = append([]string(nil), c.DecisionIDs...)
	if c.Equity != nil {
		equity := *c.Equity
		out.Equity = &equity
	}
	return out
}

// cloneDiff 深拷贝差异结论。
func cloneDiff(d DiffConclusion) DiffConclusion {
	out := d
	out.ExceedItems = append([]ExceedItem(nil), d.ExceedItems...)
	out.AttributedTo = append([]Attribution(nil), d.AttributedTo...)
	return out
}
