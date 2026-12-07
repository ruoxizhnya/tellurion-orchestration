package research

// 三态结论映射（设计 §6）。
//
// 输入**原样消费 core 的 `overall_pass` 与指标**（OOS 证据行）；本包不重算任何
// 指标、不改写 failed。映射的硬约束：
//   - 缺锁 / 报告未完成 / 窗口不可判 ⇒ `inconclusive`（不是失败，也不是通过）；
//   - 样本外成交 = 0 ⇒ `inconclusive`（与旧 E-V44-2 的 20 天窗反例同口径）；
//   - 依赖故障 ⇒ `environment_failed`（单列，不计入策略失败或成功率）；
//   - 证据读不到 ⇒ `inconclusive`（不得借 `absent` 或默认通过）；
//   - 未执行 ⇒ `uncovered`。
//
// 「样本外成交数」当前**不在 contracts 的 OOSPayload 里**（只有 windows / gap /
// 四个窗口参数）。所以本包用 `Trades *int` 表达三态：nil = 本次读不到 ⇒ 结论
// 只能是 inconclusive（不得因为「没读到」就判 passed）。core 在 OOS 载荷补成交数
// 之前，读面把 reason 写成 `trade_count_unavailable` —— 这是如实登记的后续联调项，
// 不是默认值。

import (
	"fmt"
	"strings"
)

// OOSReport 是结论映射的输入（可从 `run.run_evidence(kind=oos)` 的载荷折出来）。
type OOSReport struct {
	// Status 是窗锁状态：只有 `locked` 才能继续判三态。
	Status string
	// Valid 是窗锁校验结论（core 签发方写入，不由调用方自评）。
	Valid bool
	// Completed 是报告完成标志：completed=false 是半成品，不入结论。
	Completed bool
	// Passed 是 core 的 `overall_pass` 原值。
	Passed bool
	// Windows / IsolationGapDays / 四个窗口参数必须为正。
	Windows          int
	IsolationGapDays int
	TrainDays        int
	TestDays         int
	StepDays         int
	// Trades 是样本外成交数；nil = 本次读不到（三态显式表达，不折成 0）。
	Trades     *int
	ReportRef  string
	ReportHash string
}

// Conclusion 是读面结论对象（只读；引用既有 OOS 证据行，不建第二证据账）。
type Conclusion struct {
	Status      string      `json:"status"`
	Reason      string      `json:"reason"`
	ReportRef   string      `json:"report_ref,omitempty"`
	ReportHash  string      `json:"report_hash,omitempty"`
	ProtocolRef ProtocolRef `json:"protocol_ref"`
	TrialRef    TrialRef    `json:"trial_ref"`
}

// TrialRef 是结论指向的 trial/attempt 坐标。
type TrialRef struct {
	TrialID string `json:"trial_id"`
	Attempt int    `json:"attempt"`
}

// ClassifyOOS 把一份 OOS 报告映射成三态结论。判定顺序即设计 §6.1 的表格顺序：
// 先判「能不能判」（锁 / 完成 / 窗口），再判成交数，最后才看 passed。
func ClassifyOOS(r OOSReport) (string, string) {
	switch {
	case strings.TrimSpace(r.Status) != "locked" || !r.Valid:
		return StatusInconclusive, "window_lock_incomplete"
	case !r.Completed:
		return StatusInconclusive, "oos_report_incomplete"
	case r.Windows <= 0 || r.IsolationGapDays <= 0 ||
		r.TrainDays <= 0 || r.TestDays <= 0 || r.StepDays <= 0:
		return StatusInconclusive, "oos_window_undecidable"
	case r.Trades == nil:
		// 读不到成交数 ≠ 有成交：不得据此判 passed（设计 §6.1「样本外成交 >0」）。
		return StatusInconclusive, "trade_count_unavailable"
	case *r.Trades == 0:
		return StatusInconclusive, "no_out_of_sample_trades"
	case r.Passed:
		return StatusPassed, "overall_pass"
	default:
		// 负结论原样保留：failed 是策略结论，不是平台失败。
		return StatusFailed, "overall_pass_false"
	}
}

// EnvironmentConclusion 是依赖故障的单列结论（设计 §6.1）。
//
// 它**不是**策略失败：core 不可达 / data 不可达 / DB 故障都从这里出，
// 不允许把 failed 改写成 environment_failed，也不允许反过来。
func EnvironmentConclusion(reason string) (string, string) {
	if strings.TrimSpace(reason) == "" {
		reason = "dependency_unavailable"
	}
	return StatusEnvironmentFailed, reason
}

// UncoveredConclusion 是「未执行」的结论（设计 §6.1）。
func UncoveredConclusion(reason string) (string, string) {
	if strings.TrimSpace(reason) == "" {
		reason = "not_executed"
	}
	return StatusUncovered, reason
}

// validateConclusionStatus 只判词表；写库前兜底（防止上游误写别的状态）。
func validateConclusionStatus(status string) error {
	switch status {
	case StatusPassed, StatusFailed, StatusInconclusive, StatusEnvironmentFailed, StatusUncovered:
		return nil
	default:
		return fmt.Errorf("%w: unknown conclusion status %q", ErrInvalidInput, status)
	}
}

// CheckPromotionEligibility 是「这份结论能不能晋级」的唯一判据（设计 §1.3 / §6.3）。
//
// M0 的两条硬约束：
//   - `legacy/unfrozen`（空 registration_mode，旧探索/旧报告）**永远**不可晋级；
//   - `research_only` 结论即使 `passed` 也不产生 champion 资格（ADR-052）。
//
// 返回 nil 只对「未来版本里显式声明为预注册且具备晋级资格」的组合成立；M0 的
// 词表（retrospective_replay / research_only）在任何组合下都不会返回 nil。
func CheckPromotionEligibility(registrationMode, eligibility string) error {
	if registrationMode == "" || eligibility == "" {
		return fmt.Errorf("%w: evidence has no registration identity (legacy/unfrozen)", ErrLegacyUnfrozen)
	}
	if eligibility == string(EligibilityResearchOnly) {
		return fmt.Errorf("%w: research_only evidence cannot be promoted even when passed", ErrLegacyUnfrozen)
	}
	if registrationMode == string(RegistrationRetrospectiveReplay) {
		return fmt.Errorf("%w: retrospective_replay is a link-validation replay, not a pre-registration", ErrLegacyUnfrozen)
	}
	// 未来版本的晋级组合（本仓 M0 不产生）：预注册 + 非 research_only。
	return nil
}
