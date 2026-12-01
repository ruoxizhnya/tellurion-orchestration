package httpapi

// 参数网格搜索的提交面：`POST /api/runs/grid`（I-V24.P6）。
//
// 与 `POST /api/runs/parents`（batch）的分工：
//   - parents 是**通用**批量提交，请求体是 contracts 的冻结形状，不带预算与口径；
//   - grid 是**预算受限**的搜索提交：预算必须声明（硬闸，超了整单不排），并声明
//     评估口径（数据集快照 + 引擎版本），让「命中既有结论」这件事可被证明。
//
// 请求形状归本仓（docs/api-schema.md §1「网格搜索」），不进 contracts：它是编排面
// 的算力配额语义，不是执行侧契约。

import (
	"encoding/json"
	"errors"
	"net/http"

	"tellurion-orchestration/internal/plan"
)

// gridSubmitRequest 是 `POST /api/runs/grid` 的请求体。
//
//	{
//	  "idempotency_key": "...",
//	  "base_run_spec": {完整 RunSpec},
//	  "grid": {"param_a": [v1, v2]},
//	  "budget": {"max_evaluations": 40},
//	  "caliber": {"dataset_snapshot_hash": "...", "engine_version": "..."}
//	}
type gridSubmitRequest struct {
	IdempotencyKey string                       `json:"idempotency_key"`
	BaseRunSpec    json.RawMessage              `json:"base_run_spec"`
	Grid           map[string][]json.RawMessage `json:"grid"`
	Budget         plan.SearchBudget            `json:"budget"`
	Caliber        plan.EvaluationCaliber       `json:"caliber"`
}

// gridSubmitBody 是 202 新建 / 200 幂等重放的响应体：父记录身份 + **预算判决**。
//
// 判决随成功响应一起回（不只是拒绝时）：调用方要知道「这一单里有多少是复用的、
// 有多少要真算」，否则预算就只是个不许超过的数字，看不出省了多少。
type gridSubmitBody struct {
	ParentJobID      string            `json:"parent_job_id"`
	Kind             string            `json:"kind"`
	Status           string            `json:"status"`
	PlanHash         string            `json:"plan_hash"`
	Total            int               `json:"total"`
	Budget           plan.BudgetReport `json:"budget"`
	IdempotentReplay bool              `json:"idempotent_replay,omitempty"`
}

// gridBudgetErrorBody 是超预算拒绝的响应体（422 `budget_exceeded`）。
//
// 拒绝必须带判决（required / budget / reused / conflicted）：只说「超预算」，
// 调用方无从判断该缩网格、提预算，还是等缓存变暖。
type gridBudgetErrorBody struct {
	Error  string            `json:"error"`
	Code   string            `json:"code"`
	Budget plan.BudgetReport `json:"budget"`
}

// submitGrid 见 docs/api-schema.md §1「网格搜索」：新建 202、幂等重放 200、
// 超预算 422。
func (s *Server) submitGrid(w http.ResponseWriter, r *http.Request) {
	var req gridSubmitRequest
	if err := decodeBody(w, r, &req); err != nil {
		writeInvalidParams(w, err)
		return
	}
	if req.IdempotencyKey == "" {
		writeJSON(w, http.StatusBadRequest, errorBody{Error: "idempotency_key is required", Code: "missing_idempotency_key"})
		return
	}
	if len(req.BaseRunSpec) == 0 {
		writeInvalidParams(w, errors.New("base_run_spec is required"))
		return
	}

	parent, report, created, err := s.psvc.SubmitGrid(r.Context(), req.IdempotencyKey, plan.GridPlanRequest{
		Batch:   plan.BatchRequest{BaseRunSpec: req.BaseRunSpec, Grid: req.Grid},
		Budget:  req.Budget,
		Caliber: req.Caliber,
	})
	if err != nil {
		if errors.Is(err, plan.ErrBudgetExceeded) {
			writeJSON(w, http.StatusUnprocessableEntity,
				gridBudgetErrorBody{Error: err.Error(), Code: "budget_exceeded", Budget: report})
			return
		}
		writeError(w, err)
		return
	}
	writeJSON(w, submitCode(created), gridSubmitBody{
		ParentJobID:      parent.ID,
		Kind:             string(parent.Kind),
		Status:           string(parent.Status),
		PlanHash:         parent.PlanHash,
		Total:            parent.Total,
		Budget:           report,
		IdempotentReplay: !created,
	})
}
