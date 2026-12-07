package httpapi

// `GET /api/runs/{id}/evidence`：证据坐标的只读面（P1a② / P1c③）。
//
// 证据是**只追加的审计流水**（同一 run 可以有多条：重放两次、相关性复核两次），
// 所以读面回 `{run_id, evidence:[…]}` 而不是单条——压成一条等于让调用方以为
// 「只有最后一次」。`response` 是上游原文（`json.RawMessage`），
// `response_hash = sha256(原文)`，调用方据此验证拿到的是同一份字节。

import (
	"encoding/json"
	"net/http"
	"time"

	"tellurion-orchestration/internal/queue"
	"tellurion-orchestration/internal/research"
)

// evidenceView 是一条证据的 wire 形状。`payload` / `response` 原样透出：
// 本层不改写坐标，也不重编码上游原文（`json.RawMessage` 只做紧凑化）。
type evidenceView struct {
	EvidenceID string `json:"evidence_id"`
	Kind       string `json:"kind"`
	// SubjectKind / SubjectID 是主体坐标（run 或 skill_job）。主体是 run 时
	// `run_id` 同时给出；技能证据没有 run_id，故它 omitempty。
	SubjectKind  string          `json:"subject_kind,omitempty"`
	SubjectID    string          `json:"subject_id,omitempty"`
	RunID        string          `json:"run_id,omitempty"`
	ParentRunID  string          `json:"parent_run_id,omitempty"`
	Payload      json.RawMessage `json:"payload"`
	PayloadHash  string          `json:"payload_hash"`
	Response     json.RawMessage `json:"response,omitempty"`
	ResponseHash string          `json:"response_hash,omitempty"`
	CreatedAt    *time.Time      `json:"created_at"`
}

// evidenceListBody 是读面的响应体。
type evidenceListBody struct {
	RunID    string         `json:"run_id"`
	Evidence []evidenceView `json:"evidence"`
	// Registration 是 M0 出口 #4 的 registration 标记（additive）。
	Registration research.Registration `json:"registration"`
}

func evidenceViewOf(rec *queue.EvidenceRecord) evidenceView {
	return evidenceView{
		EvidenceID:   rec.EvidenceID,
		Kind:         string(rec.Kind),
		SubjectKind:  rec.SubjectKind,
		SubjectID:    rec.SubjectID,
		RunID:        rec.RunID,
		ParentRunID:  rec.ParentRunID,
		Payload:      rec.Payload,
		PayloadHash:  rec.PayloadHash,
		Response:     rec.Response,
		ResponseHash: rec.ResponseHash,
		CreatedAt:    timePtr(rec.CreatedAt),
	}
}

// serveEvidence 见 docs/api-schema.md §1「证据坐标」。
//
// 先 `q.Get` 再列证据：未知 run → 404 `job_not_found`（与其它 run 子资源同语义），
// 已知 run 但没证据 → 200 空数组（「没记过」是一个可观测事实，不是错误）。
func (s *Server) serveEvidence(w http.ResponseWriter, r *http.Request, runID string) {
	job, err := s.q.Get(r.Context(), runID)
	if err != nil {
		writeError(w, err)
		return
	}
	rows, err := s.evidence.ListEvidence(r.Context(), runID)
	if err != nil {
		writeError(w, err)
		return
	}
	views := make([]evidenceView, 0, len(rows))
	for _, rec := range rows {
		views = append(views, evidenceViewOf(rec))
	}
	writeJSON(w, http.StatusOK, evidenceListBody{
		RunID:        runID,
		Evidence:     views,
		Registration: s.registrationOf(r.Context(), job.ID, job.ParentJobID),
	})
}

// evidenceAttemptView 是一条失败尝试的 wire 形状（`GET …/evidence-attempts`）。
//
// 它**不是证据**：没有上游原文（`payload` 是我们发出去的调用坐标），只回答
// 「这次校验发过、但没拿到可用原文」。门禁侧的三态判定：
// 证据非空 = 做过且有原文；尝试非空 = 做过但失败；两者皆空 = 没做。
type evidenceAttemptView struct {
	AttemptID      string          `json:"attempt_id"`
	Kind           string          `json:"kind"`
	RunID          string          `json:"run_id"`
	Status         string          `json:"status"`
	ErrorCode      string          `json:"error_code"`
	UpstreamStatus int             `json:"upstream_status,omitempty"`
	UpstreamCode   string          `json:"upstream_code,omitempty"`
	Payload        json.RawMessage `json:"payload"`
	PayloadHash    string          `json:"payload_hash"`
	CreatedAt      *time.Time      `json:"created_at"`
}

// evidenceAttemptListBody 是失败尝试读面的响应体。
type evidenceAttemptListBody struct {
	RunID    string                `json:"run_id"`
	Attempts []evidenceAttemptView `json:"attempts"`
	// Registration 是 M0 出口 #4 的 registration 标记（additive）。
	Registration research.Registration `json:"registration"`
}

func evidenceAttemptViewOf(rec *queue.EvidenceAttempt) evidenceAttemptView {
	return evidenceAttemptView{
		AttemptID:      rec.AttemptID,
		Kind:           string(rec.Kind),
		RunID:          rec.RunID,
		Status:         string(rec.Status),
		ErrorCode:      rec.ErrorCode,
		UpstreamStatus: rec.UpstreamStatus,
		UpstreamCode:   rec.UpstreamCode,
		Payload:        rec.Payload,
		PayloadHash:    rec.PayloadHash,
		CreatedAt:      timePtr(rec.CreatedAt),
	}
}

// serveEvidenceAttempts 见 docs/api-schema.md §1「证据坐标」。
//
// 与 serveEvidence 同形：未知 run → 404，没失败过 → 200 空数组。
func (s *Server) serveEvidenceAttempts(w http.ResponseWriter, r *http.Request, runID string) {
	job, err := s.q.Get(r.Context(), runID)
	if err != nil {
		writeError(w, err)
		return
	}
	rows, err := s.evidence.ListAttempts(r.Context(), runID)
	if err != nil {
		writeError(w, err)
		return
	}
	views := make([]evidenceAttemptView, 0, len(rows))
	for _, rec := range rows {
		views = append(views, evidenceAttemptViewOf(rec))
	}
	writeJSON(w, http.StatusOK, evidenceAttemptListBody{
		RunID:        runID,
		Attempts:     views,
		Registration: s.registrationOf(r.Context(), job.ID, job.ParentJobID),
	})
}
