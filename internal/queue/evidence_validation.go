package queue

// 三类**策略级报告证据**的载荷形状与入账校验（V3 M2 T2，2026-12-07）。
//
// 与 B1 的两类结论证据（`shadow_comparison` / `oos`）分工一致：写入口只回答
// 「这条报告合格且已写」，三态读面归 `evidencebundle`（策略级 bundle）与
// `evidence_pack`（run 级证据包）。本文件不做三态。
//
// 为什么这三类必须带 `definition_hash`：报告是 analytics 对**某一版策略定义**的裁决，
// 而账本一行只挂在 run 上。run ↔ 策略定义的绑定记在 `research_trials.definition_hash`
// （M1 T6）。写入时若不做「报告声明的定义 == run 绑定的定义」这一比对，任何一条别人
// 的报告都能挂到自己的 run 上、再被当成自己的结论去晋级 —— 这正是要消灭的伪造面。
// 比对本身在 `research.AssertReportDefinition`（唯一绑定判据）里做；本文件只校验形状，
// 不复制第二套绑定语义。
//
// 三条字段判据沿用既有报告类证据的口径（不新造）：
//   - `report_ref` 必须可寻址（`scheme://...`），裸路径不算坐标；
//   - `report_hash` 是报告规范 JSON 的 sha256（64 位小写 hex）；
//   - `completed` 必须为 true：半成品不得作为结论证据入账。
//
// 结论词表（闭集，未列取值一律拒）：
//   - `batch_event_diff`：`consistent` / `inconsistent_attributed` / `inconclusive`
//     （T2 施工单冻结的三值。设计 §3.1 提到「四类闭集」，但本期只接受这三个取值：
//     未冻结的取值写入即拒 = fail-closed，放宽须先改单，不得就地把词表加宽）；
//   - `investment_validation` / `technical_validation`：`approved` / `rejected` /
//     `challenged` / `incomplete`（设计 §3.3 的复核四态）。

import (
	"encoding/json"
	"fmt"
	"strings"
)

// 差异归因结论的三值（见文件头的词表说明）。
const (
	// DiffConsistent：Batch 与 Event 两侧一致。
	DiffConsistent = "consistent"
	// DiffInconsistentAttributed：不一致但已归因（可入账，可用于晋级闸）。
	DiffInconsistentAttributed = "inconsistent_attributed"
	// DiffInconclusive：结论不确定（可入账，但晋级闸不得据此晋级）。
	DiffInconclusive = "inconclusive"
)

// 复核四态（与设计 §3.3 的 `decision` 同词）。
const (
	// ReviewApproved：通过。
	ReviewApproved = "approved"
	// ReviewRejected：否决。
	ReviewRejected = "rejected"
	// ReviewChallenged：提出质疑（复核链上的挑战，不是结论）。
	ReviewChallenged = "challenged"
	// ReviewIncomplete：复核未做完（缺项）。
	ReviewIncomplete = "incomplete"
)

// diffConclusions 是差异归因的结论闭集（冻结顺序）。
var diffConclusions = []string{DiffConsistent, DiffInconsistentAttributed, DiffInconclusive}

// reviewConclusions 是复核结论的闭集（冻结顺序）。
var reviewConclusions = []string{ReviewApproved, ReviewRejected, ReviewChallenged, ReviewIncomplete}

// reportPayload 是三类报告共用的字段集。
//
// 三个 wire 类型（见下）逐字段相同，靠 `kind` 区分语义 —— 差异只在结论闭集。
// 共用一份校验实现是为了让「同一份报告挂在三个类目下」不会各自漂移出一套判据。
type reportPayload struct {
	ReportRef      string `json:"report_ref"`
	ReportHash     string `json:"report_hash"`
	Conclusion     string `json:"conclusion"`
	Completed      bool   `json:"completed"`
	DefinitionHash string `json:"definition_hash"`
}

// BatchEventDiffPayload 是 `kind=batch_event_diff` 的载荷。
type BatchEventDiffPayload struct {
	ReportRef      string `json:"report_ref"`
	ReportHash     string `json:"report_hash"`
	Conclusion     string `json:"conclusion"`
	Completed      bool   `json:"completed"`
	DefinitionHash string `json:"definition_hash"`
}

// Validate 校验差异归因证据的形状（错误归 `ErrInvalidInput`，handler 回 400）。
func (p BatchEventDiffPayload) Validate() error {
	return validateReportPayload("batch_event_diff", reportPayload(p), diffConclusions)
}

// InvestmentValidationPayload 是 `kind=investment_validation` 的载荷。
type InvestmentValidationPayload struct {
	ReportRef      string `json:"report_ref"`
	ReportHash     string `json:"report_hash"`
	Conclusion     string `json:"conclusion"`
	Completed      bool   `json:"completed"`
	DefinitionHash string `json:"definition_hash"`
}

// Validate 校验投资验证证据的形状。
func (p InvestmentValidationPayload) Validate() error {
	return validateReportPayload("investment_validation", reportPayload(p), reviewConclusions)
}

// TechnicalValidationPayload 是 `kind=technical_validation` 的载荷。
type TechnicalValidationPayload struct {
	ReportRef      string `json:"report_ref"`
	ReportHash     string `json:"report_hash"`
	Conclusion     string `json:"conclusion"`
	Completed      bool   `json:"completed"`
	DefinitionHash string `json:"definition_hash"`
}

// Validate 校验技术验证证据的形状。
func (p TechnicalValidationPayload) Validate() error {
	return validateReportPayload("technical_validation", reportPayload(p), reviewConclusions)
}

// validateReportPayload 是三类报告共用的形状校验。
//
// 顺序是刻意的：先必填（缺哪项就点名），再坐标可寻址，再两个 hex 身份，再完成标志，
// 最后结论闭集 —— 「结论不合法」不该遮住「报告坐标是裸字符串」这种更基础的错。
func validateReportPayload(kind string, p reportPayload, allowed []string) error {
	for _, field := range []struct{ name, value string }{
		{"report_ref", p.ReportRef},
		{"report_hash", p.ReportHash},
		{"conclusion", p.Conclusion},
		{"definition_hash", p.DefinitionHash},
	} {
		if strings.TrimSpace(field.value) == "" {
			return fmt.Errorf("%w: %s.%s is required", ErrInvalidInput, kind, field.name)
		}
	}
	if !strings.Contains(p.ReportRef, "://") {
		return fmt.Errorf("%w: %s.report_ref must be addressable (scheme://...), got %q",
			ErrInvalidInput, kind, p.ReportRef)
	}
	if err := requireLowerHex(kind+".report_hash", p.ReportHash); err != nil {
		return err
	}
	if err := requireLowerHex(kind+".definition_hash", p.DefinitionHash); err != nil {
		return err
	}
	if !p.Completed {
		return fmt.Errorf("%w: %s.completed=false 的报告不得作为证据入账（半成品不能冒充结论）",
			ErrInvalidInput, kind)
	}
	for _, want := range allowed {
		if p.Conclusion == want {
			return nil
		}
	}
	return fmt.Errorf("%w: %s.conclusion 只能是 %s，得到 %q",
		ErrInvalidInput, kind, strings.Join(allowed, " / "), p.Conclusion)
}

// requireLowerHex 校验「64 位小写 hex」身份字段（本仓报告类证据统一口径）。
//
// 与 `research.ValidateDefinitionHash` 同判据，但本包不引 research（research 依赖本包，
// 反向引用会成环）：判据只有「长度 + 字符集」两行，不是第二套身份算法。
func requireLowerHex(field, value string) error {
	value = strings.TrimSpace(value)
	if len(value) != 64 {
		return fmt.Errorf("%w: %s must be 64 lowercase hex characters, got %d characters",
			ErrInvalidInput, field, len(value))
	}
	for i := 0; i < len(value); i++ {
		c := value[i]
		if (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') {
			continue
		}
		return fmt.Errorf("%w: %s must be 64 lowercase hex characters, offset %d is %q",
			ErrInvalidInput, field, i, string(c))
	}
	return nil
}

// validateBatchEventDiffPayload：解码 + 归一到本仓哨兵（handler 据此回 400）。
func validateBatchEventDiffPayload(raw json.RawMessage) error {
	var payload BatchEventDiffPayload
	if err := decodeEvidencePayload(raw, &payload); err != nil {
		return err
	}
	return invalidPayload(payload.Validate())
}

// validateInvestmentValidationPayload 同上。
func validateInvestmentValidationPayload(raw json.RawMessage) error {
	var payload InvestmentValidationPayload
	if err := decodeEvidencePayload(raw, &payload); err != nil {
		return err
	}
	return invalidPayload(payload.Validate())
}

// validateTechnicalValidationPayload 同上。
func validateTechnicalValidationPayload(raw json.RawMessage) error {
	var payload TechnicalValidationPayload
	if err := decodeEvidencePayload(raw, &payload); err != nil {
		return err
	}
	return invalidPayload(payload.Validate())
}
