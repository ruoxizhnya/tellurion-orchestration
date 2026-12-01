package httpapi

// 技能运行面：`POST /api/runs/skills`、`GET /api/runs/skills/{id}` 与
// `GET /api/runs/skills/{id}/evidence`（I-V40.P3 / ADR 0005 证据表合并）。
//
// 口径（docs/adr/0005-skill-host-execution.md）：
//   - 这是**本仓任务面**，与 `POST /api/runs/shadow` 同一先例：形状归本仓
//     （docs/api-schema.md §1「技能运行」），不进 contracts；
//   - 执行 wire 不是本仓发明的：宿主把技能行上的锁定参数**原字节**与调用方给的
//     回测请求体拼起来，打 core 的 `POST /api/backtest`（`contracts.BacktestRequest`
//     + API 层 `locked_params`，两者都已存在）；
//   - 鉴权与既有 runs 端点完全一致（service 角色 + 限流），并且把放行时的调用方
//     身份落到行的 `submitted_by` 上——「谁提交了这次技能运行」必须可追；
//   - 读面把一行的七件证据原样答出：技能名/版本、锁定参数（原字节 + hash）、
//     提交人、尝试次数、终态与错误码、对端 core run id；
//   - 证据合并后，同七项也落在 `run.run_evidence`（kind=skill，主体
//     `skill_job:<job_id>`）。两个读面来源同一份坐标，不要求调用方拼表。

import (
	"encoding/json"
	"errors"
	"net/http"

	"tellurion-orchestration/internal/queue"
)

// skillSubmitRequest 是 `POST /api/runs/skills` 的请求体。
//
//	{
//	  "idempotency_key": "...",
//	  "skill_name": "grid-search",
//	  "skill_version": "1.2.0",
//	  "locked_params": {"fill_timing": "next_open", "slippage_rate": 0.001, "commission_rate": 0.0003},
//	  "backtest": { ...core POST /api/backtest 的请求体... },
//	  "max_attempts": 3
//	}
//
// `locked_params` 与 `backtest` 都是 `json.RawMessage`：本层**不重新编码**它们
// （重新编码会改键序与数字文本，逐字节可比的原样下发就没了）。
type skillSubmitRequest struct {
	IdempotencyKey string          `json:"idempotency_key"`
	SkillName      string          `json:"skill_name"`
	SkillVersion   string          `json:"skill_version"`
	LockedParams   json.RawMessage `json:"locked_params"`
	Backtest       json.RawMessage `json:"backtest"`
	MaxAttempts    int             `json:"max_attempts,omitempty"`
}

// skillSubmitBody 是 202 新建 / 200 幂等重放的响应体。
type skillSubmitBody struct {
	JobID            string `json:"job_id"`
	Status           string `json:"status"`
	SkillName        string `json:"skill_name"`
	SkillVersion     string `json:"skill_version"`
	LockedParamsHash string `json:"locked_params_hash"`
	SubmittedBy      string `json:"submitted_by"`
	MaxAttempts      int    `json:"max_attempts"`
	IdempotentReplay bool   `json:"idempotent_replay,omitempty"`
}

// submitSkill 见 docs/api-schema.md §1「技能运行」。
func (s *Server) submitSkill(w http.ResponseWriter, r *http.Request) {
	var req skillSubmitRequest
	if err := decodeBody(w, r, &req); err != nil {
		writeInvalidParams(w, err)
		return
	}
	// 提交人取自鉴权闸放行时的身份；开放装配（无身份概念）归一成 open-access，
	// 与限流分桶同一个词——行上永远有一个可读的答案，不留空串。
	submittedBy := rateKey(principalOfRequest(r))

	job, created, err := s.skills.EnqueueSkill(r.Context(), queue.SkillJobInput{
		IdempotencyKey: req.IdempotencyKey,
		SkillName:      req.SkillName,
		SkillVersion:   req.SkillVersion,
		LockedParams:   req.LockedParams,
		Request:        req.Backtest,
		SubmittedBy:    submittedBy,
		MaxAttempts:    req.MaxAttempts,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	code := http.StatusAccepted
	if !created {
		code = http.StatusOK
	}
	writeJSON(w, code, skillSubmitBody{
		JobID:            job.ID,
		Status:           string(job.Status),
		SkillName:        job.SkillName,
		SkillVersion:     job.SkillVersion,
		LockedParamsHash: job.LockedParamsHash,
		SubmittedBy:      job.SubmittedBy,
		MaxAttempts:      job.MaxAttempts,
		IdempotentReplay: !created,
	})
}

// getSkill 返回一行技能运行的完整证据面（`queue.SkillJob` 的 JSON 形状即契约）。
func (s *Server) getSkill(w http.ResponseWriter, r *http.Request) {
	job, err := s.skills.GetSkill(r.Context(), r.PathValue("id"))
	if err != nil {
		if errors.Is(err, queue.ErrJobNotFound) {
			writeJSON(w, http.StatusNotFound, errorBody{Error: err.Error(), Code: "skill_job_not_found"})
			return
		}
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, job)
}

// skillEvidenceListBody 是 `GET /api/runs/skills/{id}/evidence` 的响应体。
type skillEvidenceListBody struct {
	JobID    string         `json:"job_id"`
	Evidence []evidenceView `json:"evidence"`
}

// getSkillEvidence 返回一条技能运行在 `run.run_evidence` 里的证据行（kind=skill）。
//
// 与 `GET /api/runs/{id}/evidence` 同形：未知技能行 → 404 `skill_job_not_found`，
// 已知但还没收尾（没有证据）→ 200 空数组。**跨表合并不改读法**：调用方仍然一次
// 查全七项，不需要拼 `run.skill_jobs`。
func (s *Server) getSkillEvidence(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := s.skills.GetSkill(r.Context(), id); err != nil {
		if errors.Is(err, queue.ErrJobNotFound) {
			writeJSON(w, http.StatusNotFound, errorBody{Error: err.Error(), Code: "skill_job_not_found"})
			return
		}
		writeError(w, err)
		return
	}
	rows, err := s.evidence.ListEvidenceBySubject(r.Context(), queue.SubjectKindSkillJob, id)
	if err != nil {
		writeError(w, err)
		return
	}
	views := make([]evidenceView, 0, len(rows))
	for _, rec := range rows {
		views = append(views, evidenceViewOf(rec))
	}
	writeJSON(w, http.StatusOK, skillEvidenceListBody{JobID: id, Evidence: views})
}
