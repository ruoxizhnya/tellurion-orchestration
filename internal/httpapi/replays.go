package httpapi

// `POST /api/runs/replays`：重放提交的传输层（ORCH-V2-P1A-REPLAY-JOB）。
//
// 与 `POST /api/runs/jobs` 的两点差异都是刻意的：
//   - **不要幂等键**：重放的意义就是「同参数可再次提交」（工单 ④），服务端代生成
//     唯一键，同一份 run_spec 提交两次必得两条 task；
//   - 入参只有既有 run_spec + 数据集身份（外加 parent_run_id / risk_rules_hash /
//     params 三个坐标项），展开与校验都在 `internal/plan` + `internal/replay`。
//
// 本层不比较结果、不下结论：202 只说明「已入队 + 证据已落」。

import (
	"net/http"

	"tellurion-orchestration/internal/plan"
)

// replayResponse 是重放提交的响应体（202）。坐标细节走
// `GET /api/runs/{run_id}/evidence`，不在这里重复一份。
type replayResponse struct {
	RunID               string `json:"run_id"`
	ParentRunID         string `json:"parent_run_id"`
	EvidenceID          string `json:"evidence_id"`
	Status              string `json:"status"`
	RunSpecHash         string `json:"run_spec_hash"`
	DatasetSnapshotHash string `json:"dataset_snapshot_hash"`
	DataVersion         string `json:"data_version"`
}

// serveReplay 见 docs/api-schema.md §1「重放」。
func (s *Server) serveReplay(w http.ResponseWriter, r *http.Request) {
	var req plan.ReplayRequest
	if err := decodeBody(w, r, &req); err != nil {
		writeInvalidParams(w, err)
		return
	}
	res, err := s.replays.Submit(r.Context(), req)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusAccepted, replayResponse{
		RunID:               res.RunID,
		ParentRunID:         res.ParentRunID,
		EvidenceID:          res.EvidenceID,
		Status:              string(res.Status),
		RunSpecHash:         res.RunSpecHash,
		DatasetSnapshotHash: res.DatasetSnapshotHash,
		DataVersion:         res.DataVersion,
	})
}
