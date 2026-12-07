// Package research 是 V3.0 M0-01 在 orchestration 的编排腿：协议主账、不可变版本、
// trial 操作计数与三态结论映射。
//
// 形状一律来自 `tellurion-contracts/research`（v0.26.1，已发布 tag）：本包**不再
// 自带一份 wire 形状**——两个仓各写一份 canonical/hash，会让「同一条协议在两个仓
// 算出两个 hex」成为常态。这里只保留编排独有的事：
//
//   - 存储主账（`run.research_*`，只插不改；trial 只追加）；
//   - replay 折装（把冻结协议交给既有 `parents.SubmitWalkForward`，不复制切窗）；
//   - 预算闸（按 **attempt** 计，重试也占预算）；
//   - 三态结论（读既有 `run.run_evidence(kind=oos)`，不建第二证据账）。
//
// 契约层已保证的判据（未知字段 / 枚举 / 非 v1 / hash 不符 / 小数归一 / 引用分型）
// 由 `contracts.Validate()` + `contracts.Hash()` 执行；本包只把它们的错误归一成本仓
// 的哨兵，供 HTTP 层映射错误码。
package research

import (
	"errors"
	"fmt"
	"time"

	ctreng "github.com/ruoxizhnya/tellurion-contracts/engine"
	ctr "github.com/ruoxizhnya/tellurion-contracts/research"
	ctrrun "github.com/ruoxizhnya/tellurion-contracts/run"
)

// 契约形状的别名（本包不再定义第二份）。
type (
	ResearchSpec     = ctr.ResearchSpec
	ResearchProtocol = ctr.ResearchProtocol
	ResearchContext  = ctr.ResearchContext
	ProtocolRef      = ctr.ProtocolRef
	ObjectRef        = ctr.SpecRef
	SnapshotRef      = ctr.SnapshotRef
	BaseRunSpec      = ctr.BaseRunSpec
	WalkForwardPlan  = ctr.WFAPlan
	PurgeEmbargo     = ctrrun.PurgeEmbargoSpec
	TrialBudget      = ctr.TrialBudget
	Scalar           = ctr.Scalar
)

// 冻结词表（类型与契约同源；本仓只在比对与序列化时用）。
const (
	RegistrationRetrospectiveReplay ctr.RegistrationMode    = ctr.RegistrationRetrospectiveReplay
	EligibilityResearchOnly         ctr.EvidenceEligibility = ctr.EvidenceResearchOnly
	PITNotAsserted                                          = string(ctr.PITNotAsserted)
	V1                                                      = ctr.VersionV1
	CountingRuleAttempts                                    = ctr.CountingRuleAttempts
	// FillTimingNextOpen 是协议 base_run_spec 的成交时点词表（引擎冻结口径）。
	FillTimingNextOpen = ctreng.FillTimingNextOpen
)

// 结论与 trial 状态词表（编排所有，契约不定义）。
const (
	StatusPassed            = "passed"
	StatusFailed            = "failed"
	StatusInconclusive      = "inconclusive"
	StatusEnvironmentFailed = "environment_failed"
	StatusUncovered         = "uncovered"

	TrialStatusRegistered = "registered"
	TrialStatusSubmitted  = "submitted"
)

// 哨兵错误：HTTP 层按 docs/api-schema.md 的错误码表折成具体状态码。
var (
	ErrInvalidInput         = errors.New("research: invalid input")
	ErrHashMismatch         = errors.New("research: content_hash does not match the canonical bytes")
	ErrRefNotFound          = errors.New("research: referenced object not found")
	ErrRefHashMismatch      = errors.New("research: referenced object content_hash does not match")
	ErrConflict             = errors.New("research: identity already registered with different content")
	ErrNotFound             = errors.New("research: not found")
	ErrTrialBudgetExhausted = errors.New("research: trial budget exhausted")
	ErrLegacyUnfrozen       = errors.New("research: legacy/unfrozen evidence is not promotion-eligible")
	ErrCalendarUnavailable  = errors.New("research: trading calendar source is not available")
	ErrSubmitterUnavailable = errors.New("research: walk-forward submitter is not configured")
	ErrReplayAttemptFailed  = errors.New("research: the idempotent replay refers to a failed attempt")
	// T6：策略定义身份的请求侧校验与坐标侧一致性（三态见 binding.go）。
	ErrDefinitionHashRequired     = errors.New("research: definition_hash is required")
	ErrDefinitionHashInvalid      = errors.New("research: definition_hash must be 64 lowercase hex characters")
	ErrStrategyDefinitionMismatch = errors.New("research: strategy definition does not match the trial's bound definition")
	// V3 M2 T2：报告证据的定义归属。`ErrDefinitionUnbound` = 查不到（run 没有
	// research trial 行，或那一行是 M0 遗留的 NULL）——这是**结论**，409；
	// `ErrDefinitionReaderUnavailable` = 查不了（store 没有坐标查询能力 / 账本读失败）
	// ——这是**读不到**，503。两者不得互相冒充（readmodel 的 fail-closed 口径）。
	ErrDefinitionUnbound           = errors.New("research: the run is not bound to a strategy definition")
	ErrDefinitionReaderUnavailable = errors.New("research: the research trial ledger cannot resolve the run's definition binding")
	// C1：replay 前的票池成员解析门（判据见 universe.go）。
	ErrUniverseResolverUnavailable = errors.New("research: universe member resolver is not available")
	ErrUniverseUnavailable         = errors.New("research: universe membership is unavailable or incomplete")
	ErrUniverseNotResearchOnly     = errors.New("research: universe resolution is not research-only")
)

// ValidateObjectRef 校验三元组形状（契约实现 + 本仓哨兵归一）。
func ValidateObjectRef(field string, ref ObjectRef) error {
	if err := ref.Validate(); err != nil {
		return fmt.Errorf("%w: %s: %v", ErrInvalidInput, field, err)
	}
	return nil
}

// ValidateSpec 校验 ResearchSpec 的完整形状（契约 Validate 含 hash 比对）。
//
// hash 不符单独归成 ErrHashMismatch，让 HTTP 层能回 `hash_mismatch` 而不是笼统的
// invalid_params；其余一律 ErrInvalidInput。
func ValidateSpec(s ResearchSpec) error {
	if err := s.Validate(); err != nil {
		return classifySpecError(s.ContentHash, ResearchSpecHash(s), err)
	}
	return nil
}

// ValidateProtocol 校验协议自洽（refs 形状 / 冻结值 / 预算 / 词表 / hash）。
// owner 仓的读取（ref 存在性与 hash 一致）在 service 层做。
func ValidateProtocol(p ResearchProtocol) error {
	if err := p.Validate(); err != nil {
		return classifySpecError(p.ContentHash, ResearchProtocolHash(p), err)
	}
	return nil
}

// classifySpecError：先把「声明 hash 与重算 hash 不一致」分流出来，其余归 invalid。
func classifySpecError(declared, recomputed string, err error) error {
	if recomputed != "" && declared != "" && declared != recomputed {
		return fmt.Errorf("%w: declared %s, recomputed %s", ErrHashMismatch, declared, recomputed)
	}
	return fmt.Errorf("%w: %v", ErrInvalidInput, err)
}

// ResearchSpecHash 计算课题的 content_hash（契约唯一实现）。
func ResearchSpecHash(s ResearchSpec) string {
	h, err := s.Hash()
	if err != nil {
		// 形状非法时契约返回错误；调用方应先 Validate。这里返回空串，让比对失败。
		return ""
	}
	return h
}

// ResearchProtocolHash 计算协议的 content_hash（契约唯一实现）。
func ResearchProtocolHash(p ResearchProtocol) string {
	h, err := p.Hash()
	if err != nil {
		return ""
	}
	return h
}

// ResearchSpecCanonical 返回课题的 canonical 字节（契约唯一实现）。
func ResearchSpecCanonical(s ResearchSpec) []byte {
	b, err := s.CanonicalBytes()
	if err != nil {
		return nil
	}
	return b
}

// ResearchProtocolCanonical 返回协议的 canonical 字节（契约唯一实现）。
func ResearchProtocolCanonical(p ResearchProtocol) []byte {
	b, err := p.CanonicalBytes()
	if err != nil {
		return nil
	}
	return b
}

// ProtocolRefHash 计算协议引用的身份 hash。
func ProtocolRefHash(r ProtocolRef) string {
	h, err := r.Hash()
	if err != nil {
		return ""
	}
	return h
}

// VerifySpecHash 校验客户端声明的 hash 与服务端重算一致。
func VerifySpecHash(s ResearchSpec) error {
	got := ResearchSpecHash(s)
	if got == "" {
		return fmt.Errorf("%w: research spec cannot be canonicalized", ErrInvalidInput)
	}
	if got != s.ContentHash {
		return fmt.Errorf("%w: declared %s, recomputed %s", ErrHashMismatch, s.ContentHash, got)
	}
	return nil
}

// VerifyProtocolHash 校验客户端声明的 hash 与服务端重算一致。
func VerifyProtocolHash(p ResearchProtocol) error {
	got := ResearchProtocolHash(p)
	if got == "" {
		return fmt.Errorf("%w: research protocol cannot be canonicalized", ErrInvalidInput)
	}
	if got != p.ContentHash {
		return fmt.Errorf("%w: declared %s, recomputed %s", ErrHashMismatch, p.ContentHash, got)
	}
	return nil
}

// formatStamp 把服务端时间格式化成设计要求的 RFC3339 UTC 秒级 `Z`。
func formatStamp(t time.Time) string {
	return t.UTC().Truncate(time.Second).Format("2006-01-02T15:04:05Z")
}

// 标量构造器转发到契约实现（本包不复制十进制纪律）。
func NewStringScalar(v string) (Scalar, error) { return ctr.NewStringScalar(v) }

// NewNumberScalar 见契约同名函数。
func NewNumberScalar(v float64) (Scalar, error) { return ctr.NewNumberScalar(v) }

// NewBoolScalar 见契约同名函数。
func NewBoolScalar(v bool) Scalar { return ctr.NewBoolScalar(v) }
