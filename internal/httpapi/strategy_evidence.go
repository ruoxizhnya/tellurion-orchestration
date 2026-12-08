package httpapi

// V3 M2 T2（2026-12-07）· 三类策略级报告证据写入口 + EvidenceBundle 读面。
//
// 写入口（设计 §3.1 / T2 施工单）：
//   - `POST /api/runs/jobs/{id}/batch-event-diff`（kind=batch_event_diff）
//   - `POST /api/runs/jobs/{id}/investment-validation`（kind=investment_validation）
//   - `POST /api/runs/jobs/{id}/technical-validation`（kind=technical_validation）
//
// 与 B1 的 shadow-comparison / oos-evidence 同一模式：路径即主体，专用端点不让
// 调用方绕开各自的自洽检查。本层多一道**定义归属闸**（`research.AssertReportDefinition`）：
// 报告声明的 `definition_hash` 必须逐字等于该 run 在 `research_trials` 上绑定的定义
// ——不等的报告是「别人的结论」，写入即 409，不得挂到自己的 run 上冒充晋级证据。
//
// 读面：`GET /api/evidence-bundles/{definition_hash}`（7 类逐类三态 + trial 计数 +
// coverage + unresolved）。bundle 是实时聚合读模型：不落表、不写账、不重算指标；
// 非协议 run 返回 `coverage=unavailable + reason=not_protocol_run`（HTTP 200 是
// 读模型事实，不是错误——这是 C-2 裁决）。

import (
	"net/http"

	"tellurion-orchestration/internal/evidencebundle"
	"tellurion-orchestration/internal/queue"
	"tellurion-orchestration/internal/research"
)

// recordBatchEventDiff 入账 `kind=batch_event_diff`（差异归因三态结论）。
func (s *Server) recordBatchEventDiff(w http.ResponseWriter, r *http.Request) {
	runID := r.PathValue("id")
	var payload queue.BatchEventDiffPayload
	if err := decodeBody(w, r, &payload); err != nil {
		writeInvalidParams(w, err)
		return
	}
	if !s.assertDefinitionForReport(w, r, runID, payload.DefinitionHash) {
		return
	}
	s.recordReportEvidence(w, r, runID, queue.EvidenceKindBatchEventDiff, payload)
}

// recordInvestmentValidation 入账 `kind=investment_validation`（投资验证链）。
func (s *Server) recordInvestmentValidation(w http.ResponseWriter, r *http.Request) {
	runID := r.PathValue("id")
	var payload queue.InvestmentValidationPayload
	if err := decodeBody(w, r, &payload); err != nil {
		writeInvalidParams(w, err)
		return
	}
	if !s.assertDefinitionForReport(w, r, runID, payload.DefinitionHash) {
		return
	}
	s.recordReportEvidence(w, r, runID, queue.EvidenceKindInvestmentValidation, payload)
}

// recordTechnicalValidation 入账 `kind=technical_validation`（技术验证链）。
func (s *Server) recordTechnicalValidation(w http.ResponseWriter, r *http.Request) {
	runID := r.PathValue("id")
	var payload queue.TechnicalValidationPayload
	if err := decodeBody(w, r, &payload); err != nil {
		writeInvalidParams(w, err)
		return
	}
	if !s.assertDefinitionForReport(w, r, runID, payload.DefinitionHash) {
		return
	}
	s.recordReportEvidence(w, r, runID, queue.EvidenceKindTechnicalValidation, payload)
}

// assertDefinitionForReport 是三类报告共用的**定义归属闸**。
//
// 返回 false 时响应已写好，调用方直接 return。三态映射（互斥，不互相冒充）：
//   - 绑定不等 / 查不到 ⇒ 409（`strategy_definition_mismatch` / `definition_unbound`）；
//   - 查不了（store 无坐标能力 / 账本读失败 / 研究账本未装配）⇒ 503
//     （`definition_reader_unavailable`）——这不是「未绑定」的结论，不能降级成它；
//   - 形状问题（definition_hash 空 / 非 64 hex）⇒ 400。
func (s *Server) assertDefinitionForReport(w http.ResponseWriter, r *http.Request, runID, definitionHash string) bool {
	if s.rsvc == nil {
		writeError(w, research.ErrDefinitionReaderUnavailable)
		return false
	}
	if err := s.rsvc.AssertReportDefinition(r.Context(), runID, definitionHash); err != nil {
		// classify 已把三个哨兵折成 409 / 503 / 400；这里不吞错、不改写语义。
		writeError(w, err)
		return false
	}
	return true
}

// evidenceBundle 组装并返回策略级证据聚合（7 类 + 计数 + coverage + unresolved）。
//
// 错误只有三类：400（装配/入参不完整）、404（协议不存在）、以及 research 侧的
// 具名 400（definition_hash 缺失/非法）。账本读取失败**不是**函数错误——它落成
// 逐类 `unavailable`，把「哪一类读不到」留在响应体里。
func (s *Server) evidenceBundle(w http.ResponseWriter, r *http.Request) {
	req := evidencebundle.Request{
		DefinitionHash:  r.PathValue("definition_hash"),
		StrategyRef:     r.URL.Query().Get("strategy_ref"),
		ProtocolID:      r.URL.Query().Get("protocol_id"),
		ProtocolVersion: r.URL.Query().Get("protocol_version"),
	}
	var children research.ChildLister
	if lister, ok := s.q.(queue.ParentChildLister); ok {
		children = lister
	}
	bundle, err := evidencebundle.Build(r.Context(), evidencebundle.Deps{
		Research:    s.researchStore,
		Evidence:    s.evidence,
		Definitions: s.definitions,
		Children:    children,
	}, req)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, bundle)
}
