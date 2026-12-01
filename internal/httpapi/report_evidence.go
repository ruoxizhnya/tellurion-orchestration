package httpapi

// B1（2026-12-01）· 报告类证据的两个写入口。
//
//   - `POST /api/runs/jobs/{id}/shadow-comparison`（kind=shadow_comparison）；
//   - `POST /api/runs/jobs/{id}/oos-evidence`（kind=oos）。
//
// B2（2026-12-01）起请求体直接用 `tellurion-contracts/evidence` 的类型：键名、可寻址
// 坐标、完成判据（含 OOS 五个窗口参数）只有契约里那一份，本层只负责「路径即主体」
// ——`candidate_run_id` 缺省回填路径值，显式给出则必须一致（不接受改写主体）。
//
// 为什么是专用端点而不是通用 `POST /evidence`：证据的必填坐标按 kind 分派，
// 通用口子会让调用方绕开 replay / shadow 各自的专用自洽检查。
//
// 语义边界：本端点只回答「合格且已入账」（201 / 幂等 200）；读侧的三态
// （present / absent / unavailable）在 `GET /api/runs/{id}/evidence-pack`，不在这里用
// 空数组冒充。

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/ruoxizhnya/tellurion-contracts/evidence"

	"tellurion-orchestration/internal/queue"
)

func (s *Server) recordShadowComparison(w http.ResponseWriter, r *http.Request) {
	runID := r.PathValue("id")
	var payload evidence.ShadowComparisonPayload
	if err := decodeBody(w, r, &payload); err != nil {
		writeInvalidParams(w, err)
		return
	}
	if err := bindCandidateRun(&payload.CandidateRunID, runID); err != nil {
		writeInvalidParams(w, err)
		return
	}
	s.recordReportEvidence(w, r, runID, queue.EvidenceKindShadowComparison, payload)
}

func (s *Server) recordOOSEvidence(w http.ResponseWriter, r *http.Request) {
	runID := r.PathValue("id")
	var payload evidence.OOSPayload
	if err := decodeBody(w, r, &payload); err != nil {
		writeInvalidParams(w, err)
		return
	}
	if err := bindCandidateRun(&payload.CandidateRunID, runID); err != nil {
		writeInvalidParams(w, err)
		return
	}
	s.recordReportEvidence(w, r, runID, queue.EvidenceKindOOS, payload)
}

// bindCandidateRun 把候选 run 钉成路径里的 run：缺省回填，显式给出则必须一致。
func bindCandidateRun(candidate *string, runID string) error {
	got := strings.TrimSpace(*candidate)
	if got != "" && got != runID {
		return fmt.Errorf("candidate_run_id %q 与路径 run %q 不一致（候选身份由路径决定，不接受改写主体）", got, runID)
	}
	*candidate = runID
	return nil
}

// recordReportEvidence 是两条端点的共用尾段：写账 + 区分新建/幂等。
func (s *Server) recordReportEvidence(w http.ResponseWriter, r *http.Request, runID string, kind queue.EvidenceKind, payload any) {
	raw, err := json.Marshal(payload)
	if err != nil {
		writeInvalidParams(w, err)
		return
	}
	saved, created, err := queue.RecordReportEvidence(r.Context(), s.evidence, runID, kind, raw)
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
