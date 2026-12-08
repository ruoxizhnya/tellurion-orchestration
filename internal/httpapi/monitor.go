package httpapi

// V3 M3b T10（2026-12-08）· 五维监控的两条 HTTP 路由。
//
//   - `POST /api/monitor/actual-vs-expected`：立即触发一次快照（调 core 只读端点）
//     并落一行 `run.run_evidence(kind=actual_vs_expected)`。201 新建 / 200 幂等读回。
//   - `GET  /api/monitor/actual-vs-expected?definition_hash=&period_start=&period_end=`：
//     只读回既有证据摘要；没有行 ⇒ 404 `monitor_snapshot_not_found`。
//
// 两条路由只在监控服务装配时注册（同 dualrun / forwardpaper 风格）。调度触发走
// 进程装配层（`cmd/orchestrationservice`），不在这两条路由里。

import (
	"net/http"

	"tellurion-orchestration/internal/monitor"
)

// WithMonitor 装配五维监控服务（V3 M3b T10）。svc 为 nil ⇒ 两条路由不注册。
func WithMonitor(svc *monitor.Service) Option {
	return func(s *Server) {
		if svc != nil {
			s.monitorSvc = svc
		}
	}
}

// registerMonitorRoutes 注册两条监控路由（服务装配才调用）。
func (s *Server) registerMonitorRoutes() {
	s.mux.HandleFunc("POST /api/monitor/actual-vs-expected", s.guarded(s.reportActualVsExpected))
	s.mux.HandleFunc("GET /api/monitor/actual-vs-expected", s.guarded(s.getActualVsExpected))
}

// reportActualVsExpected：201 新建 / 200 幂等读回（同 (definition, period)）。
func (s *Server) reportActualVsExpected(w http.ResponseWriter, r *http.Request) {
	var target monitor.Target
	if err := decodeBody(w, r, &target); err != nil {
		writeInvalidParams(w, err)
		return
	}
	result, err := s.monitorSvc.Report(r.Context(), target)
	if err != nil {
		writeError(w, err)
		return
	}
	code := http.StatusCreated
	if !result.Created {
		code = http.StatusOK
	}
	writeJSON(w, code, map[string]any{
		"created":      result.Created,
		"evidence_id":  result.EvidenceID,
		"payload_hash": result.PayloadHash,
		"snapshot":     result.Snapshot,
		"evidence":     result.Evidence,
	})
}

// getActualVsExpected：按 (definition_hash, period) 读回摘要。
func (s *Server) getActualVsExpected(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	read, err := s.monitorSvc.Lookup(r.Context(),
		query.Get("definition_hash"), query.Get("period_start"), query.Get("period_end"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, read)
}
