package research

// 协议主账的存储 port 与进程内实现。
//
// 三张表的纪律（设计 §4.1）：协议/课题**只插不改**；trial **只追加**，
// 重试 = 同 trial_id 新 attempt。任何 UPDATE / DELETE 能力都不在 port 上——
// 「不可变」如果只写在文档里，读代码的人就有机会绕过它。

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

// StoredSpec 是 `run.research_specs` 的一行。
type StoredSpec struct {
	ResearchID  string
	Version     string
	ContentHash string
	Canonical   string
	Spec        ResearchSpec
	CreatedAt   time.Time
}

// StoredProtocol 是 `run.research_protocols` 的一行。
//
// **没有 parent_job_id**：设计 §4.1 明确该列只在 trial 行上（replay 时才产生）。
// 主账行是冻结身份，不随运行进展改写。
type StoredProtocol struct {
	ProtocolID  string
	Version     string
	ContentHash string
	Canonical   string
	Protocol    ResearchProtocol
	FrozenAt    time.Time
}

// Trial 是 `run.research_trials` 的一行（一次 attempt）。
type Trial struct {
	ProtocolHash    string `json:"protocol_hash"`
	ProtocolID      string `json:"protocol_id"`
	ProtocolVersion string `json:"protocol_version"`
	TrialID         string `json:"trial_id"`
	Attempt         int    `json:"attempt"`
	ParentJobID     string `json:"parent_job_id,omitempty"`
	RunID           string `json:"run_id,omitempty"`
	AgentRunID      string `json:"agent_run_id,omitempty"`
	// DefinitionHash 是本行绑定的策略定义身份（M1 T6；64 位小写 hex）。
	// 空 = M0 遗留行没有定义身份（DB 里是 NULL），**不是**「默认定义」。
	DefinitionHash string `json:"definition_hash,omitempty"`
	Status         string `json:"status"`
	Reason         string `json:"reason,omitempty"`
	// IdempotencyKey 是 replay 提交的幂等键（唯一索引；空 = 非 replay 行）。
	IdempotencyKey string    `json:"-"`
	CreatedAt      time.Time `json:"created_at"`
}

// TrialRecord 是读面的一份 trial（含全部 attempt，按 attempt 升序）。
type TrialRecord struct {
	ProtocolRef ProtocolRef `json:"protocol_ref"`
	TrialID     string      `json:"trial_id"`
	Attempts    []Trial     `json:"attempts"`
}

// Store 是协议主账的读写门。没有 Update / Delete：不可变是 port 的形状。
type Store interface {
	// SaveSpec 插一条课题；同 (id, version) 同 hash ⇒ saved=false（幂等）；
	// 同 (id, version) 不同 hash ⇒ ErrConflict。同 hash 不同 (id, version) ⇒ 也冲突
	// （UNIQUE content_hash 的语义：一份字节只能有一个身份）。
	SaveSpec(ctx context.Context, rec StoredSpec) (bool, error)
	// GetSpec 未知身份 ⇒ ErrNotFound。
	GetSpec(ctx context.Context, researchID, version string) (*StoredSpec, error)

	// SaveProtocol 插一条协议；幂等/冲突语义与 SaveSpec 相同。
	SaveProtocol(ctx context.Context, rec StoredProtocol) (bool, error)
	// GetProtocol 未知身份 ⇒ ErrNotFound。
	GetProtocol(ctx context.Context, protocolID, version string) (*StoredProtocol, error)

	// AppendTrial 追加一条 attempt；(protocol_hash, trial_id, attempt) 重复且载荷相同
	// ⇒ created=false；重复但载荷不同 ⇒ ErrConflict。idempotency_key 非空时按它去重：
	// 同键重复提交 ⇒ created=false（**不增加计数**，设计 §5.2 第 4 条）。
	AppendTrial(ctx context.Context, t Trial) (bool, error)
	// FindByReplayKey 按幂等键查回既有 attempt；未知键 ⇒ (nil, nil)。
	FindByReplayKey(ctx context.Context, key string) (*Trial, error)
	// ListTrials 返回协议下全部 attempt，按 created_at → trial_id → attempt 升序。
	ListTrials(ctx context.Context, protocolHash string) ([]Trial, error)
	// GetTrial 返回某 trial 的全部 attempt（按 attempt 升序）；未知 ⇒ ErrNotFound。
	GetTrial(ctx context.Context, trialID string) ([]Trial, error)
	// CountAttempts 返回**attempt 总行数**（预算口径；失败与重试都计入，设计 §5.2）。
	CountAttempts(ctx context.Context, protocolHash string) (int, error)
}

// MemoryStore 是 Store 的进程内实现（单机 / 测试用；重启即丢）。
type MemoryStore struct {
	mu        sync.Mutex
	specs     map[string]StoredSpec     // researchID|version
	specHash  map[string]string         // content_hash -> identity
	protocols map[string]StoredProtocol // protocolID|version
	protoHash map[string]string         // content_hash -> identity
	trials    []Trial
	replayKey map[string]int // idempotency_key -> trials index
}

// 编译期断言：方法集少一个就是实现方全红。
var (
	_ Store            = (*MemoryStore)(nil)
	_ CoordinateLookup = (*MemoryStore)(nil)
)

// NewMemoryStore 构造内存主账。
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		specs:     make(map[string]StoredSpec),
		specHash:  make(map[string]string),
		protocols: make(map[string]StoredProtocol),
		protoHash: make(map[string]string),
		replayKey: make(map[string]int),
	}
}

func identityKey(id, version string) string { return id + "|" + version }

// SaveSpec 见 Store 的契约注释。
func (m *MemoryStore) SaveSpec(ctx context.Context, rec StoredSpec) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	key := identityKey(rec.ResearchID, rec.Version)
	if existing, ok := m.specs[key]; ok {
		if existing.ContentHash == rec.ContentHash {
			return false, nil
		}
		return false, fmt.Errorf("%w: %s %s registered with %s, got %s",
			ErrConflict, rec.ResearchID, rec.Version, existing.ContentHash, rec.ContentHash)
	}
	if other, ok := m.specHash[rec.ContentHash]; ok && other != key {
		return false, fmt.Errorf("%w: content_hash %s already belongs to %s", ErrConflict, rec.ContentHash, other)
	}
	m.specs[key] = rec
	m.specHash[rec.ContentHash] = key
	return true, nil
}

// GetSpec 见 Store 的契约注释。
func (m *MemoryStore) GetSpec(ctx context.Context, researchID, version string) (*StoredSpec, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	rec, ok := m.specs[identityKey(researchID, version)]
	if !ok {
		return nil, fmt.Errorf("%w: research spec %s/%s", ErrNotFound, researchID, version)
	}
	out := rec
	return &out, nil
}

// SaveProtocol 见 Store 的契约注释。
func (m *MemoryStore) SaveProtocol(ctx context.Context, rec StoredProtocol) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	key := identityKey(rec.ProtocolID, rec.Version)
	if existing, ok := m.protocols[key]; ok {
		if existing.ContentHash == rec.ContentHash {
			return false, nil
		}
		return false, fmt.Errorf("%w: %s %s registered with %s, got %s",
			ErrConflict, rec.ProtocolID, rec.Version, existing.ContentHash, rec.ContentHash)
	}
	if other, ok := m.protoHash[rec.ContentHash]; ok && other != key {
		return false, fmt.Errorf("%w: content_hash %s already belongs to %s", ErrConflict, rec.ContentHash, other)
	}
	m.protocols[key] = rec
	m.protoHash[rec.ContentHash] = key
	return true, nil
}

// GetProtocol 见 Store 的契约注释。
func (m *MemoryStore) GetProtocol(ctx context.Context, protocolID, version string) (*StoredProtocol, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	rec, ok := m.protocols[identityKey(protocolID, version)]
	if !ok {
		return nil, fmt.Errorf("%w: research protocol %s/%s", ErrNotFound, protocolID, version)
	}
	out := rec
	return &out, nil
}

// AppendTrial 见 Store 的契约注释。
func (m *MemoryStore) AppendTrial(ctx context.Context, t Trial) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if strings.TrimSpace(t.TrialID) == "" || t.Attempt <= 0 {
		return false, fmt.Errorf("%w: trial_id and positive attempt are required", ErrInvalidInput)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if key := strings.TrimSpace(t.IdempotencyKey); key != "" {
		if idx, ok := m.replayKey[key]; ok {
			existing := m.trials[idx]
			if existing.TrialID != t.TrialID || existing.Attempt != t.Attempt {
				return false, fmt.Errorf("%w: idempotency key %q already used by %s#%d",
					ErrConflict, key, existing.TrialID, existing.Attempt)
			}
			// 同键同 attempt 但载荷不同 ⇒ 冲突（幂等不等于允许覆盖）。
			if existing.ParentJobID != t.ParentJobID || existing.RunID != t.RunID ||
				existing.DefinitionHash != t.DefinitionHash ||
				existing.Status != t.Status || existing.Reason != t.Reason {
				return false, fmt.Errorf("%w: idempotency key %q replayed with a different payload",
					ErrConflict, key)
			}
			return false, nil
		}
	}
	// T6：同一 (protocol_hash, trial_id) 已有非 NULL definition_hash 时，新 attempt
	// 必须相等；不同定义 = 换了实验。legacy NULL 不约束（也不被回填）。
	if bound := strings.TrimSpace(t.DefinitionHash); bound != "" {
		for i := range m.trials {
			e := m.trials[i]
			if e.ProtocolHash == t.ProtocolHash && e.TrialID == t.TrialID &&
				strings.TrimSpace(e.DefinitionHash) != "" && e.DefinitionHash != bound {
				return false, fmt.Errorf("%w: trial %s is bound to %s, attempt carries %s",
					ErrStrategyDefinitionMismatch, t.TrialID, e.DefinitionHash, bound)
			}
		}
	}
	for i := range m.trials {
		e := m.trials[i]
		if e.ProtocolHash != t.ProtocolHash || e.TrialID != t.TrialID || e.Attempt != t.Attempt {
			continue
		}
		// 同一个 attempt 只允许一条：载荷不同 ⇒ 冲突（不许覆盖旧 attempt）。
		if e.ParentJobID != t.ParentJobID || e.RunID != t.RunID ||
			e.DefinitionHash != t.DefinitionHash ||
			e.Status != t.Status || e.Reason != t.Reason {
			return false, fmt.Errorf("%w: attempt %s#%d already recorded with different payload",
				ErrConflict, t.TrialID, t.Attempt)
		}
		if key := strings.TrimSpace(t.IdempotencyKey); key != "" {
			m.replayKey[key] = i
		}
		return false, nil
	}
	m.trials = append(m.trials, t)
	if key := strings.TrimSpace(t.IdempotencyKey); key != "" {
		m.replayKey[key] = len(m.trials) - 1
	}
	return true, nil
}

// FindByReplayKey 见 Store 的契约注释。
func (m *MemoryStore) FindByReplayKey(ctx context.Context, key string) (*Trial, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	idx, ok := m.replayKey[strings.TrimSpace(key)]
	if !ok {
		return nil, nil
	}
	out := m.trials[idx]
	return &out, nil
}

// ListTrials 见 Store 的契约注释。
func (m *MemoryStore) ListTrials(ctx context.Context, protocolHash string) ([]Trial, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]Trial, 0, len(m.trials))
	for _, t := range m.trials {
		if t.ProtocolHash == protocolHash {
			out = append(out, t)
		}
	}
	sort.Slice(out, func(a, b int) bool {
		if !out[a].CreatedAt.Equal(out[b].CreatedAt) {
			return out[a].CreatedAt.Before(out[b].CreatedAt)
		}
		if out[a].TrialID != out[b].TrialID {
			return out[a].TrialID < out[b].TrialID
		}
		return out[a].Attempt < out[b].Attempt
	})
	return out, nil
}

// GetTrial 见 Store 的契约注释。
func (m *MemoryStore) GetTrial(ctx context.Context, trialID string) ([]Trial, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]Trial, 0, 4)
	for _, t := range m.trials {
		if t.TrialID == trialID {
			out = append(out, t)
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%w: trial %s", ErrNotFound, trialID)
	}
	sort.Slice(out, func(a, b int) bool { return out[a].Attempt < out[b].Attempt })
	return out, nil
}

// CountAttempts 见 Store 的契约注释。
func (m *MemoryStore) CountAttempts(ctx context.Context, protocolHash string) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for _, t := range m.trials {
		if t.ProtocolHash == protocolHash {
			n++
		}
	}
	return n, nil
}

// TrialsByCoordinates 见 CoordinateLookup（可选能力，不在 Store 接口上）。
//
// 旧读面用它判断「这条 run / 父作业是不是研究注册产生的」；命中即返回全部 attempt
// （按账本顺序），由 service 取最新一次。
func (m *MemoryStore) TrialsByCoordinates(ctx context.Context, runIDs, parentJobIDs []string) ([]Trial, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	runs := make(map[string]struct{}, len(runIDs))
	for _, id := range runIDs {
		if id != "" {
			runs[id] = struct{}{}
		}
	}
	parents := make(map[string]struct{}, len(parentJobIDs))
	for _, id := range parentJobIDs {
		if id != "" {
			parents[id] = struct{}{}
		}
	}
	out := make([]Trial, 0, 4)
	for _, t := range m.trials {
		_, hitRun := runs[t.RunID]
		_, hitParent := parents[t.ParentJobID]
		if (t.RunID != "" && hitRun) || (t.ParentJobID != "" && hitParent) {
			out = append(out, t)
		}
	}
	return out, nil
}
