package httpapi

// `POST /api/runs/jobs/{id}/correlation-evidence`（ORCH-V2-P1C-CORRELATION-EVIDENCE）。
//
// 一次调用 = 一次「取证据」：把调用坐标交给 analytics，拿回原文，连同坐标一起
// 落进 `run.run_evidence`（kind=correlation）。本仓的职责边界是「只调度、只搬运
// 证据、不解释结果」：
//   - 上游响应**原字节**存（`response_text`），`response_hash = sha256(原字节)`；
//   - 上游的结论字段只是原文的一部分，本层既不读也不据此分支（工单 ③）；
//   - 上游失败（传输层 / 非 2xx / 缺 method_version）⇒ 502 + 上游码，
//     **不写任何证据**——尤其不写一条「默认通过」；同时把这次失败尝试落进
//     `run.evidence_attempts`（只追加、status=failed、带错误码与上游码），
//     门禁侧据此区分「没做校验」与「做了但上游失败」（证据表保持纯净）。
//
// 为什么不是异步任务：相关性是只读分析，结论就是证据本身；把一次同步取值包成
// 队列任务只会让「失败重试」变成隐式行为，而工单 ③ 要求失败就是失败。

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"strings"

	"tellurion-orchestration/internal/correlation"
	"tellurion-orchestration/internal/queue"
)

// CorrelationRunner 是 P1c 的上游调用面（由 internal/correlation.Client 实现）。
// 收窄成单方法：处理器只需要「送一次、拿回原文」，不需要知道重试/连接池。
type CorrelationRunner interface {
	Correlate(ctx context.Context, req correlation.Request) (correlation.Response, error)
}

// correlationRequest 是端点入参；candidate 来自路径，不在体内重复。
//
// `Threshold` 用指针：缺省与显式 0 是两件事（0 不是合法阈值），解码成 float64
// 会把「没写」伪装成「写了 0」。
type correlationRequest struct {
	BaselineRunIDs []string `json:"baseline_run_ids"`
	Window         int      `json:"window"`
	Threshold      *float64 `json:"threshold"`
}

// correlationEvidenceBody 是成功响应（201）。
type correlationEvidenceBody struct {
	EvidenceID    string `json:"evidence_id"`
	RunID         string `json:"run_id"`
	Kind          string `json:"kind"`
	MethodVersion string `json:"method_version"`
	ResponseHash  string `json:"response_hash"`
}

// upstreamErrorBody 是上游失败的响应体：保留上游状态码与错误码原文，
// 以及这次失败尝试在 `run.evidence_attempts` 里的 id（门禁侧凭它查留痕）。
type upstreamErrorBody struct {
	Error          string `json:"error"`
	Code           string `json:"code"`
	UpstreamStatus int    `json:"upstream_status,omitempty"`
	UpstreamCode   string `json:"upstream_code,omitempty"`
	AttemptID      string `json:"attempt_id,omitempty"`
}

// serveCorrelationEvidence 见 docs/api-schema.md §1「相关性证据」。
func (s *Server) serveCorrelationEvidence(w http.ResponseWriter, r *http.Request) {
	candidate := r.PathValue("id")
	var req correlationRequest
	if err := decodeBody(w, r, &req); err != nil {
		writeInvalidParams(w, err)
		return
	}
	if err := validateCorrelationRequest(req); err != nil {
		writeInvalidParams(w, err)
		return
	}
	// 候选 run 必须存在：未知 run 是 404，不该花一次上游调用去换同一个结论。
	if _, err := s.q.Get(r.Context(), candidate); err != nil {
		writeError(w, err)
		return
	}

	upstream, err := s.correlation.Correlate(r.Context(), correlation.Request{
		BaselineRunIDs: req.BaselineRunIDs,
		CandidateRunID: candidate,
		Window:         req.Window,
		Threshold:      *req.Threshold,
	})
	if err != nil {
		log.Printf("httpapi: correlation upstream call failed for %s: %v", candidate, err)
		s.writeAttemptFailure(w, r, req, candidate, "correlation_upstream_failed",
			"analytics call failed", correlation.Response{})
		return
	}
	if upstream.StatusCode < 200 || upstream.StatusCode >= 300 {
		log.Printf("httpapi: correlation upstream rejected %s: status=%d body=%s",
			candidate, upstream.StatusCode, truncate(string(upstream.Body), 512))
		s.writeAttemptFailure(w, r, req, candidate, "correlation_upstream_failed",
			"analytics rejected the correlation request", upstream)
		return
	}
	methodVersion, ok := correlation.MethodVersion(upstream.Body)
	if !ok {
		// 2xx 却缺口径标识：上游没按契约扩展。fail-closed——没有 method_version 的
		// 证据无法复现结论，存下来只会变成一条「看着像证据」的文本。
		s.writeAttemptFailure(w, r, req, candidate, "correlation_upstream_invalid",
			"analytics response is missing method_version", upstream)
		return
	}

	payload, err := correlationPayload(req, candidate, methodVersion)
	var saved *queue.EvidenceRecord
	if err == nil {
		saved, err = s.evidence.SaveEvidence(r.Context(), &queue.EvidenceRecord{
			Kind:     queue.EvidenceKindCorrelation,
			RunID:    candidate,
			Payload:  payload,
			Response: upstream.Body,
		})
	}
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, correlationEvidenceBody{
		EvidenceID:    saved.EvidenceID,
		RunID:         saved.RunID,
		Kind:          string(saved.Kind),
		MethodVersion: methodVersion,
		ResponseHash:  saved.ResponseHash,
	})
}

// writeAttemptFailure 落一条**失败尝试**留痕，再写 502。
//
// 为什么不写证据：证据表只装上游原文（见 docs/adr/0002）。尝试落不进
// `run.evidence_attempts` 时改成 500 `evidence_attempt_not_stored`——「上游失败」
// 与「失败痕迹丢失」是两件事，静默回 502 会让门禁以为留痕在。
func (s *Server) writeAttemptFailure(w http.ResponseWriter, r *http.Request,
	req correlationRequest, candidate, code, msg string, upstream correlation.Response) {
	upstreamCode := correlation.ErrorCode(upstream.Body)
	attemptID, err := s.recordAttempt(r.Context(), req, candidate, code, upstream.StatusCode, upstreamCode)
	if err != nil {
		log.Printf("httpapi: correlation attempt not recorded for %s (upstream code %q): %v",
			candidate, code, err)
		writeJSON(w, http.StatusInternalServerError, upstreamErrorBody{
			Error:          "analytics failure could not be recorded as an evidence attempt",
			Code:           "evidence_attempt_not_stored",
			UpstreamStatus: upstream.StatusCode,
			UpstreamCode:   upstreamCode,
		})
		return
	}
	writeJSON(w, http.StatusBadGateway, upstreamErrorBody{
		Error:          msg,
		Code:           code,
		UpstreamStatus: upstream.StatusCode,
		UpstreamCode:   upstreamCode,
		AttemptID:      attemptID,
	})
}

// recordAttempt 把「发出去的坐标 + 失败码」写成一条只追加的尝试留痕。
func (s *Server) recordAttempt(ctx context.Context, req correlationRequest,
	candidate, errorCode string, upstreamStatus int, upstreamCode string) (string, error) {
	payload, err := json.Marshal(struct {
		BaselineRunIDs []string `json:"baseline_run_ids"`
		CandidateRunID string   `json:"candidate_run_id"`
		Window         int      `json:"window"`
		Threshold      float64  `json:"threshold"`
	}{
		BaselineRunIDs: req.BaselineRunIDs,
		CandidateRunID: candidate,
		Window:         req.Window,
		Threshold:      *req.Threshold,
	})
	if err != nil {
		return "", err
	}
	saved, err := s.evidence.SaveAttempt(ctx, &queue.EvidenceAttempt{
		Kind:           queue.EvidenceKindCorrelation,
		RunID:          candidate,
		Status:         queue.EvidenceAttemptFailed,
		ErrorCode:      errorCode,
		UpstreamStatus: upstreamStatus,
		UpstreamCode:   upstreamCode,
		Payload:        payload,
	})
	if err != nil {
		return "", err
	}
	return saved.AttemptID, nil
}

// validateCorrelationRequest 与 queue.PrepareEvidence 同口径，但**早于**上游调用：
// 参数错的请求不该消耗一次分析，更不该在上游留下调用记录。
func validateCorrelationRequest(req correlationRequest) error {
	if len(req.BaselineRunIDs) == 0 {
		return errInvalidParams("baseline_run_ids must not be empty")
	}
	for _, id := range req.BaselineRunIDs {
		if strings.TrimSpace(id) == "" {
			return errInvalidParams("baseline_run_ids must not contain empty ids")
		}
	}
	if req.Window <= 0 {
		return errInvalidParams("window must be positive")
	}
	if req.Threshold == nil {
		return errInvalidParams("threshold is required")
	}
	return nil
}

// correlationPayload 折出证据坐标（canonical 由存储层归一）。
func correlationPayload(req correlationRequest, candidate, methodVersion string) (json.RawMessage, error) {
	return json.Marshal(struct {
		BaselineRunIDs []string `json:"baseline_run_ids"`
		CandidateRunID string   `json:"candidate_run_id"`
		Window         int      `json:"window"`
		Threshold      float64  `json:"threshold"`
		MethodVersion  string   `json:"method_version"`
	}{
		BaselineRunIDs: req.BaselineRunIDs,
		CandidateRunID: candidate,
		Window:         req.Window,
		Threshold:      *req.Threshold,
		MethodVersion:  methodVersion,
	})
}

// truncate 截断日志里的上游原文（只用于日志，不是证据）。
func truncate(s string, limit int) string {
	if len(s) <= limit {
		return s
	}
	return s[:limit] + "…"
}

// errInvalidParams 是 400 `invalid_params` 的载荷错误（writeInvalidParams 直接
// 用它写 body，不经过 classify）。
func errInvalidParams(msg string) error { return errors.New(msg) }
