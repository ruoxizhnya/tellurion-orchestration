package promotion

// Store 是策略晋级账本（`run.strategy_promotions` + `run.promotion_reviews`）的
// 读写门（V3 M2 T3）。两个实现：MemoryStore（进程内 / 测试）与 pgstore.Promotion。
//
// 纪律（设计 v3-0-m2-implementation-design §2 C-1 / §6）：
//   - **只追加**：两张表没有 UPDATE / DELETE；回退是新增一行，不是改旧行；
//   - **当前态派生不物化**：store 不存 status，调用方用 ListTransitions 的
//     最大 id 行自己派生；
//   - **身份不自算**：transition_hash / review_id 由调用方按 contracts 派生后
//     原样落库；store 只按它判重，不复算、不改写。

import (
	"context"
	"strings"
	"time"

	cp "github.com/ruoxizhnya/tellurion-contracts/promotion"
	rv "github.com/ruoxizhnya/tellurion-contracts/review"
)

// TransitionRecord 是 `run.strategy_promotions` 的一行（append-only 账本行）。
type TransitionRecord struct {
	// ID 是追加顺序（PG BIGSERIAL / 内存自增）；当前态 = 定义下最大 ID 行的 To。
	ID int64 `json:"id"`
	// LadderVersion 逐行携带阶梯口径（固定 contracts promotion.LadderVersion）。
	LadderVersion string `json:"ladder_version"`
	// TransitionHash 是迁移行的内容指纹（contracts Transition.ContentHash，本仓不复算）。
	TransitionHash string `json:"transition_hash"`
	// Transition 是迁移行本体（contracts promotion.Transition 原样记账）。
	Transition cp.Transition `json:"transition"`
	CreatedAt  time.Time     `json:"created_at"`
}

// Clone 深拷贝（Transition 的 EvidenceRefs 是切片，出库 / 入参不共享底层数组）。
func (t TransitionRecord) Clone() TransitionRecord {
	out := t
	out.Transition.EvidenceRefs = append([]string(nil), t.Transition.EvidenceRefs...)
	return out
}

// ReviewRecord 是 `run.promotion_reviews` 的一行（append-only；最新一行生效）。
// 内嵌 contracts review.Attestation（wire 字段原样透传，不复制第二份形状）。
type ReviewRecord struct {
	// ID 是追加顺序（每身份的最新声明 = ID 最大行；旧行保留不覆盖）。
	ID int64 `json:"id"`
	rv.Attestation
	// 角色分离的**有限期例外**留痕（C-4：破例必须有 reason + 到期时刻；
	// 过期即拒）。无例外时两者为零值 / nil。
	ExceptionReason    string     `json:"exception_reason,omitempty"`
	ExceptionExpiresAt *time.Time `json:"exception_expires_at,omitempty"`
	CreatedAt          time.Time  `json:"created_at"`
}

// Clone 深拷贝（Attestation 的 ChallengeRefs 是切片，出库 / 入参不共享底层数组）。
func (r ReviewRecord) Clone() ReviewRecord {
	out := r
	out.Attestation.ChallengeRefs = append([]string(nil), r.Attestation.ChallengeRefs...)
	if r.ExceptionExpiresAt != nil {
		t := *r.ExceptionExpiresAt
		out.ExceptionExpiresAt = &t
	}
	return out
}

// SamePayload 判两条声明是否「同载荷」（幂等判据：同 review_id 同载荷 ⇒ created=false）。
// 比对**全部**字段——review_id 只覆盖身份七项，reason / report_* / challenge_refs
// 漂了就是另一份声明，不得冒充幂等命中。导出给两个实现共用（判据只有一份）。
func (r ReviewRecord) SamePayload(other ReviewRecord) bool {
	a, b := r.Attestation, other.Attestation
	if a.ReviewID != b.ReviewID || a.Chain != b.Chain || a.DefinitionHash != b.DefinitionHash ||
		a.EvidenceID != b.EvidenceID || a.Reviewer != b.Reviewer || a.Role != b.Role ||
		a.Decision != b.Decision || a.Reason != b.Reason || a.ReportRef != b.ReportRef ||
		a.ReportHash != b.ReportHash || a.DecidedAt != b.DecidedAt ||
		len(a.ChallengeRefs) != len(b.ChallengeRefs) {
		return false
	}
	for i := range a.ChallengeRefs {
		if a.ChallengeRefs[i] != b.ChallengeRefs[i] {
			return false
		}
	}
	return true
}

// identityOf 是 C-4 的身份三元组：investment reviewer / technical reviewer 各是一个
// 身份，approver 是第三个身份（chain 任意——批准是对整体晋级的，不分链）。
func identityOf(a rv.Attestation) string {
	if a.Role == rv.RoleApprover {
		return "approver"
	}
	return "reviewer:" + string(a.Chain)
}

// Store 是两张账本表的读写门。
type Store interface {
	// AppendTransition 追加一条迁移行（ID 由实现分配、升序唯一）。
	// transition_hash 已存在 ⇒ ErrConflict（幂等命中由服务层先查 FindTransition）。
	AppendTransition(ctx context.Context, rec TransitionRecord) (TransitionRecord, error)
	// FindTransition 按内容指纹找既有迁移行；没有 ⇒ (nil, nil)。
	FindTransition(ctx context.Context, definitionHash, transitionHash string) (*TransitionRecord, error)
	// ListTransitions 返回该定义的**全部**迁移行，按 ID 升序（当前态派生的唯一输入）。
	ListTransitions(ctx context.Context, definitionHash string) ([]TransitionRecord, error)

	// AppendReview 追加一条复核声明。同 review_id 同载荷 ⇒ (created=false, nil)；
	// 同 review_id 不同载荷 ⇒ ErrConflict（内容派生身份不许换内容重用）。
	AppendReview(ctx context.Context, rec ReviewRecord) (bool, error)
	// FindReview 按声明身份找既有行；没有 ⇒ (nil, nil)。
	FindReview(ctx context.Context, reviewID string) (*ReviewRecord, error)
	// ListReviews 返回该定义的**全部**声明，按 ID 升序（每链最新 = ID 最大行）。
	ListReviews(ctx context.Context, definitionHash string) ([]ReviewRecord, error)
}

// RoleException 是 C-4 的有限期分离例外（沿用 domain.SignOff 口径的语义）：
// 破例必须写原因 + 到期时刻；到期之后同样的同人声明一律拒（过期即拒）。
// 例外事实落账留痕（exception_reason / exception_expires_at 两列）。
type RoleException struct {
	// Reason 是破例原因（必填；空白 = 没有例外）。
	Reason string `json:"reason"`
	// ExpiresAt 是到期时刻（RFC3339；零值 / 不可解析 = 没有有效例外）。
	ExpiresAt string `json:"expires_at"`
}

// valid 判例外是否**当前有效**（now 之前未到期 + 原因非空 + 时刻可解析）。
func (e *RoleException) valid(now time.Time) bool {
	if e == nil {
		return false
	}
	if strings.TrimSpace(e.Reason) == "" {
		return false
	}
	expires, err := time.Parse(time.RFC3339, e.ExpiresAt)
	if err != nil {
		return false
	}
	return now.Before(expires)
}
