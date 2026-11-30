package queue

// `run.evidence_attempts` 的 port、DTO 与入参校验（ORCH-V2-P1C 口径澄清）。
//
// 为什么失败尝试不进 `run.run_evidence`：那张表的语义是「上游说了什么」，读它的人
// 会把每一行当原文读。失败尝试（尤其传输层失败）根本没有上游原文，混进去等于让
// 「我们没打通」冒充「上游这么说」。所以另开一张只追加的留痕表：
//   - `status` 今天只有 `failed`（成功会写成一条证据，不在这里）；
//   - `error_code` 是本仓词表（如 `correlation_upstream_failed`），
//     `upstream_status` / `upstream_code` 原样带上游的，拿不到就不填（0 / 空）；
//   - `payload_*` 记录**调用坐标**（发出去的是什么），与证据表的 payload 同构但
//     不要求 `method_version`——上游失败时本来就没拿到口径标识。
//
// 判据：门禁侧「证据非空」= 做过且有原文；「尝试非空」= 做过但失败；两者都空 =
// 没做。三态互斥，不靠日志推断。

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// EvidenceAttemptStatus 是失败尝试的结局。今天只有 failed：成功不写尝试表。
type EvidenceAttemptStatus string

// EvidenceAttemptFailed 是唯一的尝试结局（拿不到可用原文的调用）。
const EvidenceAttemptFailed EvidenceAttemptStatus = "failed"

// EvidenceAttempt 是 `run.evidence_attempts` 的一行。
type EvidenceAttempt struct {
	AttemptID      string                `json:"attempt_id"`
	Kind           EvidenceKind          `json:"kind"`
	RunID          string                `json:"run_id"`
	Status         EvidenceAttemptStatus `json:"status"`
	ErrorCode      string                `json:"error_code"`
	UpstreamStatus int                   `json:"upstream_status,omitempty"`
	UpstreamCode   string                `json:"upstream_code,omitempty"`
	Payload        json.RawMessage       `json:"payload"`
	PayloadHash    string                `json:"payload_hash"`
	CreatedAt      time.Time             `json:"created_at"`
}

// Clone 深拷贝（Payload 是切片，出库/入参都不能共享底层数组）。
func (a EvidenceAttempt) Clone() EvidenceAttempt {
	out := a
	if a.Payload != nil {
		out.Payload = append(json.RawMessage(nil), a.Payload...)
	}
	return out
}

// PrepareEvidenceAttempt 是**两个实现共用**的入参校验与归一。
//
// 与 PrepareEvidence 的分工：这里不校验上游原文（失败尝试没有原文），只校验
// 「这是一次可追溯的失败」——主体、结局、错误码、调用坐标。
func PrepareEvidenceAttempt(rec *EvidenceAttempt) error {
	if rec == nil {
		return fmt.Errorf("%w: nil evidence attempt", ErrInvalidInput)
	}
	if strings.TrimSpace(rec.RunID) == "" {
		return fmt.Errorf("%w: run_id is required", ErrInvalidInput)
	}
	if rec.Kind != EvidenceKindCorrelation {
		return fmt.Errorf("%w: unknown evidence attempt kind %q", ErrInvalidInput, rec.Kind)
	}
	if rec.Status != EvidenceAttemptFailed {
		return fmt.Errorf("%w: attempt status must be %q, got %q", ErrInvalidInput, EvidenceAttemptFailed, rec.Status)
	}
	if strings.TrimSpace(rec.ErrorCode) == "" {
		return fmt.Errorf("%w: error_code is required", ErrInvalidInput)
	}
	if rec.UpstreamStatus < 0 {
		return fmt.Errorf("%w: upstream_status must not be negative", ErrInvalidInput)
	}
	if len(bytes.TrimSpace(rec.Payload)) == 0 {
		return fmt.Errorf("%w: payload is required", ErrInvalidInput)
	}
	canonical, err := Canonicalize(rec.Payload)
	if err != nil {
		return fmt.Errorf("%w: payload: %v", ErrInvalidInput, err)
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(canonical, &obj); err != nil || obj == nil {
		return fmt.Errorf("%w: payload must be a JSON object", ErrInvalidInput)
	}
	if err := validateAttemptPayload(rec.RunID, obj); err != nil {
		return err
	}
	rec.Payload = canonical
	rec.PayloadHash = hashBytes(canonical)
	return nil
}

// validateAttemptPayload 校验调用坐标。与相关性证据同口径，唯一差别是
// `method_version` 可缺省（失败时往往拿不到），给了就必须是非空文本。
func validateAttemptPayload(runID string, obj map[string]json.RawMessage) error {
	baselines, err := requireStringArray(obj, "baseline_run_ids")
	if err != nil {
		return err
	}
	if len(baselines) == 0 {
		return fmt.Errorf("%w: baseline_run_ids must not be empty", ErrInvalidInput)
	}
	if err := requireText(obj, "candidate_run_id"); err != nil {
		return err
	}
	if got := textValue(obj, "candidate_run_id"); got != runID {
		return fmt.Errorf("%w: candidate_run_id %q does not match attempt run_id %q", ErrInvalidInput, got, runID)
	}
	window, err := requireInt(obj, "window")
	if err != nil {
		return err
	}
	if window <= 0 {
		return fmt.Errorf("%w: window must be positive", ErrInvalidInput)
	}
	if err := requireNumber(obj, "threshold"); err != nil {
		return err
	}
	if raw, ok := obj["method_version"]; ok {
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return fmt.Errorf("%w: method_version must be a string", ErrInvalidInput)
		}
		if strings.TrimSpace(s) == "" {
			return fmt.Errorf("%w: method_version must not be empty", ErrInvalidInput)
		}
	}
	return nil
}
