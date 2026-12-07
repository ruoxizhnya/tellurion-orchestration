package httpapi

// X0（B6-4）：`GET /api/runs/{id}/provenance`（v2 起同一 catch-all 还承载
// `GET /api/runs/{id}/evidence` 与 `GET /api/runs/{id}/evidence-attempts`，
// 见 runSubresource）。
//
// 三 hash 是 run **开始之后**才产出的身份（docs/api-schema.md §2 fail-closed ④），
// 所以这条端点是一次 `run.run_artifacts ⋈ run.backtest_jobs` 的读：
// hash / 指针 / 生效值来自留痕表，**status / result_status 只从 backtest_jobs 取**
// （QT-63 ④ 单一同源——`run_artifacts` 没有 status 列）。
//
// 路由形状是 catch-all：Go 1.22 ServeMux 里 `GET /api/runs/parents/{id}` 与
// `GET /api/runs/{id}/provenance` 在 `/api/runs/parents/provenance` 上互相覆盖
// 且**谁也不更具体**，两条同时注册是启动期 panic（实测）。这里用
// `GET /api/runs/{rest...}` 手工切后缀——jobs / parents 的路由都比 catch-all
// 更具体，仍然优先。

import (
	"errors"
	"log"
	"net/http"
	"strings"

	"github.com/ruoxizhnya/tellurion-contracts/run"

	"tellurion-orchestration/internal/queue"
	"tellurion-orchestration/internal/research"
)

// provenanceBody 是 provenance 读面的响应体：契约 `ProvenanceView` 原样内嵌（字段
// 一个不动、顺序不变），外加 M0 出口 #4 的 registration 标记（additive）。
type provenanceBody struct {
	run.ProvenanceView
	Registration research.Registration `json:"registration"`
}

// provenanceOf 把「留痕 ⋈ job」折成响应体。
//
// 形状归 contracts/run.ProvenanceView（CT-04 收编，ORCH-G1），本仓不再复刻；
// 可空字段显式出 null 而不是省略键的冻结语义由契约包钉住。
//
// result_status 与 created_at 的来源刻意分开：前者是 run 的结论（job 那一轴），
// 后者是留痕的写入时间（`run_artifacts.created_at`）。两个时间不混用——job 的
// 创建时间在 `GET /api/runs/jobs/{id}` 里已经有了。
func provenanceOf(job *queue.RunRecord, art *queue.ArtifactRecord) run.ProvenanceView {
	return run.ProvenanceView{
		RunID:               art.RunID,
		RunSpecHash:         art.RunSpecHash,
		DatasetSnapshotHash: art.DatasetSnapshotHash,
		RiskRulesHash:       art.RiskRulesHash,
		StrategyRef:         art.StrategyRef,
		ArtifactURI:         optString(art.ArtifactURI),
		ArtifactHash:        optString(art.ArtifactHash),
		VersionHash:         optString(art.VersionHash),
		ParamsHash:          art.ParamsHash,
		Seed:                art.Seed,
		Kernel:              art.Kernel,
		EngineVersion:       art.EngineVersion,
		FillTiming:          art.FillTiming,
		ResultStatus:        resultStatusPtr(job.ResultStatus),
		CreatedAt:           timePtr(art.CreatedAt),
	}
}

// runSubresource 是 `GET /api/runs/{rest...}` 的分派器：catch-all 承载 run 的三个
// 子资源（provenance / evidence / evidence-attempts），按后缀分派，别的后缀一律 404。
//
// 为什么是 catch-all：Go 1.22 ServeMux 里 `GET /api/runs/parents/{id}` 与
// `GET /api/runs/{id}/provenance` 在 `/api/runs/parents/provenance` 上互相覆盖
// 且**谁也不更具体**，两条同时注册是启动期 panic（实测）。jobs / parents 的路由
// 都比 catch-all 更具体，仍然优先。
func (s *Server) runSubresource(w http.ResponseWriter, r *http.Request) {
	runID, resource, ok := splitRunSubresource(r.PathValue("rest"))
	if !ok {
		http.NotFound(w, r)
		return
	}
	switch resource {
	case "provenance":
		if s.artifacts == nil {
			http.NotFound(w, r)
			return
		}
		s.serveProvenance(w, r, runID)
	case "evidence":
		if s.evidence == nil {
			http.NotFound(w, r)
			return
		}
		s.serveEvidence(w, r, runID)
	case "evidence-attempts":
		if s.evidence == nil {
			http.NotFound(w, r)
			return
		}
		s.serveEvidenceAttempts(w, r, runID)
	case "evidence-pack":
		if s.evidence == nil {
			http.NotFound(w, r)
			return
		}
		s.serveEvidencePack(w, r, runID)
	default:
		http.NotFound(w, r)
	}
}

// serveProvenance 见 docs/api-schema.md §1「结果坐标（X0）」与 §2 的三个 provenance 码：
// 非终态 → 409 `provenance_not_ready`（留痕还没写，等）；
// 终态 failed / cancelled 且无留痕 → 404 `provenance_not_found`（从未产出）；
// 终态 completed / invalid 却无留痕 → 500 `provenance_missing`（数据完整性破坏）。
func (s *Server) serveProvenance(w http.ResponseWriter, r *http.Request, runID string) {
	job, err := s.q.Get(r.Context(), runID)
	if err != nil {
		writeError(w, err)
		return
	}
	art, err := s.artifacts.GetArtifact(r.Context(), runID)
	switch {
	case err == nil:
		// 留痕在：照读。job 非终态却有留痕在真实时序里不该出现，但读面不撒谎——
		// 「有」就返回「有」，不拿状态机去否认可观测的事实。
	case errors.Is(err, queue.ErrArtifactNotFound):
		writeProvenanceAbsent(w, job)
		return
	default:
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, provenanceBody{
		ProvenanceView: provenanceOf(job, art),
		Registration:   s.registrationOf(r.Context(), job.ID, job.ParentJobID),
	})
}

// writeProvenanceAbsent 按 job 的两轴决定「没有留痕」是哪种语义。
//
// 判据落在 `result_status`（K9 结论）而不是只落在 `status`：`status=completed`
// 时 `result_status` 可能是 `invalid`——两者都要求有留痕。`invalid` 是正常结论，
// 不是失败，所以它缺留痕同样是完整性破坏（500），**不能**读成 failed 的 404。
func writeProvenanceAbsent(w http.ResponseWriter, job *queue.RunRecord) {
	if !job.Terminal() {
		writeJSON(w, http.StatusConflict, errorBody{
			Error: "run is not terminal; provenance is written when it finishes",
			Code:  "provenance_not_ready",
		})
		return
	}
	if job.ResultStatus == queue.ResultCompleted ||
		job.ResultStatus == queue.ResultInvalid ||
		job.Status == queue.RunCompleted {
		log.Printf("httpapi: provenance_missing for %s (status=%s, result_status=%q)",
			job.ID, job.Status, job.ResultStatus)
		writeJSON(w, http.StatusInternalServerError, errorBody{
			Error: "terminal run has no provenance row",
			Code:  "provenance_missing",
		})
		return
	}
	writeJSON(w, http.StatusNotFound, errorBody{
		Error: "run never produced provenance",
		Code:  "provenance_not_found",
	})
}

// splitRunSubresource 从 catch-all 的剩余路径里切出 (run id, 子资源名)。
//
// 只接受恰好 `<id>/<resource>` 的形状；带斜杠的 id / 空段 / 更深的路径一律不认
// （不是本端点的形状，也不猜）。
func splitRunSubresource(rest string) (runID, resource string, ok bool) {
	runID, resource, ok = strings.Cut(rest, "/")
	if !ok || runID == "" || resource == "" || strings.Contains(resource, "/") {
		return "", "", false
	}
	return runID, resource, true
}

// optString 把「可选文本列」折成 JSON null / 字符串。
func optString(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}
