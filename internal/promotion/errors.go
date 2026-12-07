package promotion

// 策略晋级账本的具名错误（V3 M2 T3，2026-12-07；词表见 docs/api-schema.md §2）。
//
// 每个哨兵对应一个对外承诺的 wire code，HTTP 层（internal/httpapi classify）
// 按 `errors.Is` 折状态码——顺序不得被通用兜底（ErrInvalidRequest → invalid_params）
// 吞掉。语义对表设计 v3-0-m2-implementation-design §3.2 / §3.3 与 C-4。
import (
	"errors"
	"fmt"
)

// ErrInvalidRequest 是调用方请求形状错误（缺坐标 / 词表外取值 / 契约 Validate 不过）
// ——400 `invalid_params`。
var ErrInvalidRequest = errors.New("promotion: invalid request")

// ErrRoleSeparationViolation 是 C-4 的角色分离冲突：同一 `definition_hash` 下，
// 同一 reviewer 占了两个不同身份（investment reviewer / technical reviewer /
// approver 三元组）。带**有限期**例外（reason + expires_at，未过期）才放行
// ——409 `role_separation_violation`。
var ErrRoleSeparationViolation = errors.New("promotion: role separation violation")

// ErrAgentCannotApprove：`agent:` 前缀身份签 approved —— 400
// `agent_cannot_approve`（C-4：agent 只能 proposed / challenged，不得 approved）。
var ErrAgentCannotApprove = errors.New("promotion: agent cannot approve")

// ErrStageMismatch：请求的 from 不等于账本派生的当前态 —— 409 `stage_mismatch`。
// 迁移必须从真实当前态出发；「从记忆里的旧阶段出发」是分叉，不是重试。
var ErrStageMismatch = errors.New("promotion: stage mismatch")

// ErrSkipLevel：目标阶段既不是 Next(from) 也不是 Prev(from)（跳级 / 多级回退）
// ——409 `skip_level`。阶梯只允许相邻前进一步或回退一步，无破例。
var ErrSkipLevel = errors.New("promotion: skip level")

// ErrMissingEvidence：目标阶段的准入行不齐（缺一即拒，报文逐项点名）
// ——409 `missing_evidence`。不存在「默认允许」。
var ErrMissingEvidence = errors.New("promotion: missing evidence")

// ErrForwardPaperSpecMissing：→ forward_paper 的准入查不到 definition_hash 相符
// 且 state ∈ {registered, running} 的 FP spec（或 FP 控制面未接线）——fail-closed
// 拒绝（不得放行占位）——409 `forward_paper_spec_missing`。
var ErrForwardPaperSpecMissing = errors.New("promotion: forward paper spec missing")

// ErrForwardPaperNotFinished：→ champion_candidate 时该定义的 FP 最新态未终结
// （registered / running 未完成；aborted 是中止、不得据此晋级）。完成（completed）
// 或按预注册停止（stopped）才算 finished —— 409 `forward_paper_not_finished`。
var ErrForwardPaperNotFinished = errors.New("promotion: forward paper not finished")

// ErrConflict 是账本层的身份冲突：同 review_id 不同载荷（内容派生身份不允许
// 「换内容重用身份」）——409 `idempotency_conflict`（与队列幂等键同一档语义）。
var ErrConflict = errors.New("promotion: identity conflict")

// missingEvidence 把逐项点名的缺失清单折成 ErrMissingEvidence（报文保留全部项）。
func missingEvidence(items []string) error {
	return fmt.Errorf("%w: %s", ErrMissingEvidence, joinMissing(items))
}

func joinMissing(items []string) string {
	out := ""
	for i, item := range items {
		if i > 0 {
			out += "；"
		}
		out += item
	}
	return out
}
