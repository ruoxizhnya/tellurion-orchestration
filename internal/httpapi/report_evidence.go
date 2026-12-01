package httpapi

// B1（2026-12-01）· 报告类证据的两个写入口。
//
//   - `POST /api/runs/jobs/{id}/shadow-comparison`（kind=shadow_comparison）；
//   - `POST /api/runs/jobs/{id}/oos-evidence`（kind=oos）。
//
// 为什么是专用端点而不是通用 `POST /evidence`：证据的必填坐标按 kind 分派，
// 通用口子会让调用方绕开 replay / shadow 各自的专用自洽检查。
//
// 语义边界：本端点只回答「合格且已入账」（201 / 幂等 200）；读侧的三态
// （present / absent / unavailable）属 B2，不在这里用空数组冒充。

import (
	"errors"
	"net/http"

	"tellurion-orchestration/internal/queue"
)

func (s *Server) recordShadowComparison(w http.ResponseWriter, r *http.Request) {
	runID := r.PathValue("id")
	var rec queue.ShadowComparisonRecord
	if err := decodeBody(w, r, &rec); err != nil {
		writeInvalidParams(w, err)
		return
	}
	payload, err := rec.Payload(runID)
	if err != nil {
		writeInvalidParams(w, err)
		return
	}
	s.recordReportEvidence(w, r, runID, queue.EvidenceKindShadowComparison, payload)
}

func (s *Server) recordOOSEvidence(w http.ResponseWriter, r *http.Request) {
	runID := r.PathValue("id")
	var rec queue.OOSRecord
	if err := decodeBody(w, r, &rec); err != nil {
		writeInvalidParams(w, err)
		return
	}
	payload, err := rec.Payload(runID)
	if err != nil {
		writeInvalidParams(w, err)
		return
	}
	s.recordReportEvidence(w, r, runID, queue.EvidenceKindOOS, payload)
}

// recordReportEvidence 是两条端点的共用尾段：写账 + 区分新建/幂等。
func (s *Server) recordReportEvidence(w http.ResponseWriter, r *http.Request, runID string, kind queue.EvidenceKind, payload []byte) {
	saved, created, err := queue.RecordReportEvidence(r.Context(), s.evidence, runID, kind, payload)
	if err != nil {
		if errors.Is(err, queue.ErrInvalidInput) {
			writeInvalidParams(w, err)
			return
		}
		writeError(w, err)
		return
	}
	code := http.StatusOK
	if created {
		code = http.StatusCreated
	}
	writeJSON(w, code, saved)
}
