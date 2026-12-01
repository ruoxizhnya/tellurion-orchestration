package httpapi

// 影子任务的提交面：`POST /api/runs/shadow`（I-V25.P4）。
//
// 只有**显式提交**才生成影子任务——不做自动影子。自动影子属 P2b（需 P2a 通过 +
// 动态选包 ADR Accepted）；机制先建、开关仍关（docs/TASKS.md 的
// `ORCH-V2-P2B-SHADOW-JOB`）。
//
// 请求形状归本仓（docs/api-schema.md §1「影子任务」）：编排面只搬运坐标——候选
// run 参数（已按基线口径锁好）、基线 run 身份、口径锁指纹——不解释、不判定 Δ。
//
// 隔离（ADR 0004）：影子行不写 `parent_job_id`（不进任何父汇总）、用保留低优先级
// 车道（主车道还有 pending 就不会被领取）、且**不占**主车道深度。

import (
	"encoding/json"
	"errors"
	"net/http"

	"tellurion-orchestration/internal/queue"
)

// shadowSubmitRequest 是 `POST /api/runs/shadow` 的请求体。
//
//	{
//	  "idempotency_key": "...",
//	  "run_spec": {已按基线口径锁好的候选 RunSpec},
//	  "baseline": {"run_id": "...", "run_spec_hash": "..."},
//	  "max_attempts": 3
//	}
//
// **没有 `shadow_spec_hash`**（V-25.P2）：口径指纹由 core 在基线 run 完成时用
// 实际生效值产出、落成 `kind=shadow_spec` 证据，收单按 `baseline.run_id` 读出
// 搬运。调用方自带 hash 会被 `decodeBody` 的 DisallowUnknownFields 判 400 ——
// 那正是「自称口径相同」的口子，不接受。
type shadowSubmitRequest struct {
	IdempotencyKey string          `json:"idempotency_key"`
	RunSpec        json.RawMessage `json:"run_spec"`
	Baseline       struct {
		RunID       string `json:"run_id"`
		RunSpecHash string `json:"run_spec_hash"`
	} `json:"baseline"`
	MaxAttempts int `json:"max_attempts,omitempty"`
}

// shadowSubmitBody 是 202 新建 / 200 幂等重放的响应体：影子 run 身份 + 证据 id。
type shadowSubmitBody struct {
	RunID            string `json:"run_id"`
	Status           string `json:"status"`
	Priority         int    `json:"priority"`
	ShadowSpecHash   string `json:"shadow_spec_hash"`
	EvidenceID       string `json:"evidence_id"`
	IdempotentReplay bool   `json:"idempotent_replay,omitempty"`
}

// submitShadow 见 docs/api-schema.md §1「影子任务」。
func (s *Server) submitShadow(w http.ResponseWriter, r *http.Request) {
	var req shadowSubmitRequest
	if err := decodeBody(w, r, &req); err != nil {
		writeInvalidParams(w, err)
		return
	}
	result, err := s.shadow.Submit(r.Context(), queue.ShadowRequest{
		IdempotencyKey: req.IdempotencyKey,
		RunSpec:        req.RunSpec,
		Baseline: queue.ShadowBaseline{
			RunID:       req.Baseline.RunID,
			RunSpecHash: req.Baseline.RunSpecHash,
		},
		MaxAttempts: req.MaxAttempts,
	})
	if err != nil {
		if errors.Is(err, queue.ErrShadowLaneFull) {
			// 429 而不是 503：影子满**只影响影子**，主任务照常提交；调用方退避即可。
			writeJSON(w, http.StatusTooManyRequests, errorBody{Error: err.Error(), Code: "shadow_lane_full"})
			return
		}
		writeError(w, err)
		return
	}
	code := http.StatusAccepted
	if result.Replayed {
		code = http.StatusOK
	}
	writeJSON(w, code, shadowSubmitBody{
		RunID:            result.Record.ID,
		Status:           string(result.Record.Status),
		Priority:         result.Record.Priority,
		ShadowSpecHash:   result.ShadowSpecHash,
		EvidenceID:       result.Evidence.EvidenceID,
		IdempotentReplay: result.Replayed,
	})
}
