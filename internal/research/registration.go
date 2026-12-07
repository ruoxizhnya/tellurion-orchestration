package research

// 旧读面的 registration 标记（M0 出口 #4：旧 run / artifact / evidence 永久可读，
// 且**明确**标 `legacy` / `unfrozen`）。
//
// 判据只有一条：**这条对象是不是研究协议路径产生的** —— 研究账本
// （`run.research_trials`）里有没有一行命中它的坐标（`run_id` 或 `parent_job_id`）。
//
//   - 命中 ⇒ research 对象：`registration_mode` / `evidence_eligibility` 取**冻结协议的
//     原值**（不猜、不写死），`legacy=false`、`unfrozen=false`；
//   - 未命中 ⇒ 旧对象：`registration_mode=legacy_unfrozen`、`legacy=true`、`unfrozen=true`；
//   - 账本读不到 / store 没实现坐标查询 ⇒ **保守判成 legacy**（绝不把旧对象说成预注册），
//     并用 `reason` 区分「真的没有注册」与「读不到」，不静默。
//
// 标记是 additive 的：旧字段一个不动、语义不改（设计 §10.1）。判定失败**不返回 error**：
// 旧读面必须永久可读，研究账本坏了不能把旧对象读面一起拖成 5xx。

import (
	"context"
	"errors"
)

// RegistrationModeLegacyUnfrozen 是旧对象的显式标记词（与 agent 侧轮次读面同词）。
const RegistrationModeLegacyUnfrozen = "legacy_unfrozen"

// reason 词表（稳定短码；调用方据此区分「没有注册」与「读不到」）。
const (
	// ReasonNoResearchRegistration：账本读得到，这条坐标上没有研究 trial。
	ReasonNoResearchRegistration = "no_research_registration"
	// ReasonLedgerUnconfigured：store 没实现坐标查询能力，判不出来。
	ReasonLedgerUnconfigured = "research_ledger_unconfigured"
	// ReasonLedgerUnreachable：账本读失败（连接 / 扫描）。
	ReasonLedgerUnreachable = "research_ledger_unreachable"
	// ReasonProtocolUnreachable：trial 命中但冻结协议读不回，取不到注册身份。
	ReasonProtocolUnreachable = "research_protocol_unreachable"
	// ReasonResearchRegistered：研究注册对象，且具备晋级资格（未来版本才有）。
	ReasonResearchRegistered = "research_registered"
	// ReasonNotPromotionEligible：研究注册对象，但按 M0 判据不可晋级。
	ReasonNotPromotionEligible = "not_promotion_eligible"
)

// Registration 是旧读面新增的 registration 标记。
//
// `evidence_eligibility` 在旧对象上**省略**（不发明契约词表之外的枚举值）；
// 旧对象靠 `registration_mode=legacy_unfrozen` + 两个布尔量表达。
type Registration struct {
	RegistrationMode    string `json:"registration_mode"`
	EvidenceEligibility string `json:"evidence_eligibility,omitempty"`
	Legacy              bool   `json:"legacy"`
	Unfrozen            bool   `json:"unfrozen"`
	PromotionEligible   bool   `json:"promotion_eligible"`
	TrialID             string `json:"trial_id,omitempty"`
	Reason              string `json:"reason,omitempty"`
	// T6（additive）：这条坐标绑定的策略定义身份与绑定状态。字段缺省按三态填，
	// 既有字段与 JSON 语义不动（设计 §10.1 additive）。
	DefinitionHash string       `json:"definition_hash,omitempty"`
	BindingState   BindingState `json:"binding_state,omitempty"`
	BindingReason  string       `json:"binding_reason,omitempty"`
	// EventKernel 恒 false：本仓没有事件引擎（capability.go 的 absent 单一出口）。
	EventKernel bool `json:"event_kernel"`
}

// LegacyRegistration 造一个旧对象标记（reason 说明为什么判成 legacy）。
func LegacyRegistration(reason string) Registration {
	return Registration{
		RegistrationMode:  RegistrationModeLegacyUnfrozen,
		Legacy:            true,
		Unfrozen:          true,
		PromotionEligible: false,
		Reason:            reason,
		// 旧对象没有 research trial 行可绑定义身份：按 M0 遗留口径，
		// 只能是 unbound_legacy，绝不是 verified。
		BindingState:  BindingUnboundLegacy,
		BindingReason: reason,
		EventKernel:   EventKernelAvailable(),
	}
}

// Coordinate 是一条旧读面对象的坐标。
//
// run 读面填 RunID + 它的 ParentJobID（replay 只记父作业，子 run 要靠父作业才知道
// 自己是不是研究对象）；父作业读面只填 ParentJobID。
type Coordinate struct {
	RunID       string
	ParentJobID string
}

// CoordinateLookup 是 Store 的**可选**能力：按一组坐标查研究账本里的 trial 行。
//
// 用可选接口而不是往 `Store` 上加方法：既有实现（Memory / PG / 测试替身）不必改，
// 没实现它的 store 只是「判不出来」⇒ 保守判 legacy。
type CoordinateLookup interface {
	TrialsByCoordinates(ctx context.Context, runIDs, parentJobIDs []string) ([]Trial, error)
}

// RegistrationOf 判定单条坐标。见 Registrations。
func (s *Service) RegistrationOf(ctx context.Context, runID, parentJobID string) Registration {
	return s.Registrations(ctx, []Coordinate{{RunID: runID, ParentJobID: parentJobID}})[0]
}

// Registrations 批量判定一组坐标的 registration 标记（返回切片与 coords 同序）。
//
// 任何失败都落成 legacy 标记 + 可区分的 reason，**不返回 error**（旧读面必须可读）。
func (s *Service) Registrations(ctx context.Context, coords []Coordinate) []Registration {
	out := make([]Registration, len(coords))
	if len(coords) == 0 {
		return out
	}
	lookup, ok := s.store.(CoordinateLookup)
	if !ok {
		for i := range out {
			out[i] = LegacyRegistration(ReasonLedgerUnconfigured)
		}
		return out
	}
	runIDs := make([]string, 0, len(coords))
	parentIDs := make([]string, 0, len(coords))
	for _, c := range coords {
		if c.RunID != "" {
			runIDs = append(runIDs, c.RunID)
		}
		if c.ParentJobID != "" {
			parentIDs = append(parentIDs, c.ParentJobID)
		}
	}
	trials, err := lookup.TrialsByCoordinates(ctx, runIDs, parentIDs)
	if err != nil {
		for i := range out {
			out[i] = LegacyRegistration(ReasonLedgerUnreachable)
		}
		return out
	}
	// 每个坐标取 attempt 最大的那一行（重试后旧 attempt 仍在账本里，标记跟最新一次）。
	byRun := make(map[string]Trial, len(trials))
	byParent := make(map[string]Trial, len(trials))
	for _, t := range trials {
		if t.RunID != "" {
			if cur, ok := byRun[t.RunID]; !ok || t.Attempt > cur.Attempt {
				byRun[t.RunID] = t
			}
		}
		if t.ParentJobID != "" {
			if cur, ok := byParent[t.ParentJobID]; !ok || t.Attempt > cur.Attempt {
				byParent[t.ParentJobID] = t
			}
		}
	}
	protos := make(map[string]*StoredProtocol, 4)
	tried := make(map[string]bool, 4)
	for i, c := range coords {
		t, hit := byRun[c.RunID]
		if !hit && c.ParentJobID != "" {
			t, hit = byParent[c.ParentJobID]
		}
		if !hit {
			out[i] = LegacyRegistration(ReasonNoResearchRegistration)
			continue
		}
		proto, perr := s.protocolOf(ctx, protos, tried, t)
		if perr != nil {
			out[i] = LegacyRegistration(ReasonProtocolUnreachable)
			continue
		}
		out[i] = s.registrationOfTrial(ctx, t, proto)
	}
	return out
}

// protocolOf 读冻结协议（同一 (id, version) 只读一次）。
func (s *Service) protocolOf(ctx context.Context, cache map[string]*StoredProtocol, tried map[string]bool, t Trial) (*StoredProtocol, error) {
	key := t.ProtocolID + "|" + t.ProtocolVersion
	if tried[key] {
		if cached := cache[key]; cached != nil {
			return cached, nil
		}
		// 同一 key 上一轮读失败：不重复打账本，按「读不到」处理。
		return nil, errProtocolUnreachable
	}
	tried[key] = true
	rec, err := s.store.GetProtocol(ctx, t.ProtocolID, t.ProtocolVersion)
	if err != nil {
		return nil, err
	}
	cache[key] = rec
	return rec, nil
}

// registrationOfTrial 把「trial 行 + 冻结协议」折成 research 标记。
//
// 晋级资格走 `CheckPromotionEligibility` —— 这条判据今天是**唯一**的晋级闸，
// 读面把它显式暴露出来，调用方不必自己再实现一遍（也不必猜）。
//
// 策略定义绑定**经唯一 accessor 的同一判定实现**（bindingOf）：行内 NULL ⇒
// unbound_legacy；无解析器 ⇒ unverified；解析器与行内不一致 / 读失败 ⇒ unverified
// 且 reason 写明（本读面不返回 error——旧读面必须可读，但仍绝不写 verified）。
func (s *Service) registrationOfTrial(ctx context.Context, t Trial, proto *StoredProtocol) Registration {
	mode := string(proto.Protocol.RegistrationMode)
	elig := string(proto.Protocol.EvidenceEligibility)
	reg := Registration{
		RegistrationMode:    mode,
		EvidenceEligibility: elig,
		Legacy:              false,
		Unfrozen:            false,
		TrialID:             t.TrialID,
		Reason:              ReasonResearchRegistered,
		EventKernel:         EventKernelAvailable(),
	}
	if bound, err := s.bindingOf(ctx, t, proto); err != nil {
		reg.DefinitionHash = t.DefinitionHash
		reg.BindingState = BindingUnverified
		reg.BindingReason = err.Error()
	} else {
		reg.DefinitionHash = bound.DefinitionHash
		reg.BindingState = bound.State
		reg.BindingReason = bound.Reason
	}
	if err := CheckPromotionEligibility(mode, elig); err != nil {
		reg.PromotionEligible = false
		reg.Reason = ReasonNotPromotionEligible
		return reg
	}
	reg.PromotionEligible = true
	return reg
}

// errProtocolUnreachable 是坐标查询内部的哨兵（不外泄：读面只看到 reason）。
var errProtocolUnreachable = errors.New("research: frozen protocol is unreachable")
