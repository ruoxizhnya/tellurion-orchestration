package research

// Batch / Event 两侧的 **同版本绑定**（V3 M1 T6，设计 §6）。
//
// 本仓没有事件引擎（core 已注册 `event_kernel` 但 K3 权威切换未完成，见 capability.go），
// 因此「同版本」在本仓只落成两件事：
//
//   - **装配层绑定**：trial 行上的 `definition_hash` 是唯一记账值，`Replay` 写入、
//     读面只读取它（本仓不复制 strategy 的 hash 算法，只比对字符串）；
//   - **进程内双入口**：Batch 入口（`Replay` 的读回）与 Event 入口（`EventBinding`）
//     都只经 `DefinitionBinding` 取数——不各自查库、不各自算 hash（§3.4 唯一实现）。
//
// 三态**不许互借**：没有解析器就是 `unverified`，行上没有 hash 就是
// `unbound_legacy`；任何一侧都不能把「没验证」写成 `verified`。

import (
	"context"
	"fmt"
	"strings"
)

// BindingState 是一条 trial 行的策略定义绑定状态（三态，见设计 §6.1 / §6.3）。
type BindingState string

const (
	// BindingVerified：解析器注入且解析值与行内 hash 逐字相等。
	BindingVerified BindingState = "verified"
	// BindingUnverified：没有解析器，只做了「请求自带 hash」的记账。
	BindingUnverified BindingState = "unverified"
	// BindingUnboundLegacy：行里没有 hash（M0 遗留），永不得视为 verified。
	BindingUnboundLegacy BindingState = "unbound_legacy"
)

// Binding 是一次绑定判定的结果。
type Binding struct {
	DefinitionHash string       `json:"definition_hash"`
	State          BindingState `json:"binding_state"`
	// Source 标明这个判定从哪来：resolver / request_only / legacy_row。
	Source string `json:"source"`
	Reason string `json:"reason,omitempty"`
}

// DefinitionResolver 解出某份策略定义的 definition_hash。
//
// **算法归 strategy**：本仓只把解析结果与行内 hash 比对，不重算、不复制字段序。
// 本仓没有 strategy 定义读面，解析器由装配层注入（缺席 ⇒ 只能 `unverified`）。
type DefinitionResolver interface {
	ResolveDefinitionHash(ctx context.Context, strategyID, definitionRef string) (string, error)
}

// ValidateDefinitionHash 校验请求自带的 definition_hash（64 位小写 hex）。
func ValidateDefinitionHash(h string) error {
	h = strings.TrimSpace(h)
	if h == "" {
		return ErrDefinitionHashRequired
	}
	if len(h) != 64 {
		return fmt.Errorf("%w: length %d", ErrDefinitionHashInvalid, len(h))
	}
	for i := 0; i < len(h); i++ {
		c := h[i]
		if (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') {
			continue
		}
		return fmt.Errorf("%w: offset %d is %q", ErrDefinitionHashInvalid, i, string(c))
	}
	return nil
}

// DefinitionBinding 是**唯一**的绑定 accessor（Batch 与 Event 都只调它）。
//
// attempt <= 0 取该 trial 的最新 attempt；指定 attempt 不存在 ⇒ ErrNotFound。
// 判定顺序是刻意的：行内 hash 为空优先判 legacy（不因解析器在场就把它升级成
// verified）；其次看解析器是否注入；只有解析器在场且逐字相等才是 verified。
func (s *Service) DefinitionBinding(ctx context.Context, trialID string, attempt int) (Binding, error) {
	attempts, err := s.store.GetTrial(ctx, strings.TrimSpace(trialID))
	if err != nil {
		return Binding{}, err
	}
	row := attempts[len(attempts)-1]
	if attempt > 0 {
		found := false
		for _, a := range attempts {
			if a.Attempt == attempt {
				row, found = a, true
				break
			}
		}
		if !found {
			return Binding{}, fmt.Errorf("%w: trial %s attempt %d", ErrNotFound, trialID, attempt)
		}
	}
	return s.bindingOf(ctx, row, nil)
}

// bindingOf 是唯一判定实现；proto 非 nil 时复用调用方已读到的冻结协议。
func (s *Service) bindingOf(ctx context.Context, t Trial, proto *StoredProtocol) (Binding, error) {
	if strings.TrimSpace(t.DefinitionHash) == "" {
		return Binding{
			State:  BindingUnboundLegacy,
			Source: "legacy_row",
			Reason: "row has no definition_hash (M0 legacy); never verified",
		}, nil
	}
	if s.o.DefinitionResolver == nil {
		return Binding{
			DefinitionHash: t.DefinitionHash,
			State:          BindingUnverified,
			Source:         "request_only",
			Reason:         "no definition resolver wired",
		}, nil
	}
	if proto == nil {
		loaded, err := s.store.GetProtocol(ctx, t.ProtocolID, t.ProtocolVersion)
		if err != nil {
			return Binding{}, fmt.Errorf("research: definition binding: %w", err)
		}
		proto = loaded
	}
	// 冻结协议是唯一可用的显式坐标：本仓没有 strategy 定义读面，解析器按
	// (strategy, 冻结协议坐标) 取值；本仓只比对，不重算。
	resolved, err := s.o.DefinitionResolver.ResolveDefinitionHash(
		ctx, proto.Protocol.BaseRunSpec.Strategy, proto.ProtocolID+"/"+proto.Version)
	if err != nil {
		return Binding{}, fmt.Errorf("research: resolve definition hash: %w", err)
	}
	resolved = strings.TrimSpace(resolved)
	if resolved != t.DefinitionHash {
		return Binding{
				DefinitionHash: t.DefinitionHash,
				State:          BindingUnverified,
				Source:         "resolver",
				Reason:         fmt.Sprintf("resolver returned %s, row has %s", resolved, t.DefinitionHash),
			}, fmt.Errorf("%w: trial %s#%d bound to %s, resolver says %s",
				ErrStrategyDefinitionMismatch, t.TrialID, t.Attempt, t.DefinitionHash, resolved)
	}
	return Binding{
		DefinitionHash: t.DefinitionHash,
		State:          BindingVerified,
		Source:         "resolver",
	}, nil
}

// EventBinding 是 Event 入口的**进程内**同版本读点。
//
// 本仓无事件引擎；这是装配层同版本的进程内入口，真栈 Event 权威归 M3/ADR-044
// K2–K4。它与 Batch 入口只经 DefinitionBinding 取数，不各自查库、不各自算 hash。
func (s *Service) EventBinding(ctx context.Context, trialID string, attempt int) (Binding, error) {
	return s.DefinitionBinding(ctx, trialID, attempt)
}
