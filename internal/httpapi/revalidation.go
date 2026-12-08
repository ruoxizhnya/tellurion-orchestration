package httpapi

// V3 M3c T13（2026-12-08）· 八类再验证触发的两条 HTTP 路由。
//
//   - `POST /api/revalidation/triggers`：立即评估一次（调 core 只读触发源）并把八条
//     触发逐条落 `run.run_evidence(kind=revalidation_trigger)`。201 新建 / 200 全幂等读回。
//   - `GET  /api/revalidation/triggers?definition_hash=<64hex>`：按主体读回全部触发
//     行（写入顺序升序）；无行 ⇒ 200 空数组（这是列表读面，不是点查）。
//
// 两条路由只在评估服务装配时注册（同 monitor 风格）。**只产事件、不改状态**：
// 这里没有启动 / 暂停 / 退役入口——那归 strategy 的生命周期账（设计 D-5 / D-6）。

import (
	"net/http"

	"tellurion-orchestration/internal/revalidation"
)

// WithRevalidation 装配再验证触发评估服务（V3 M3c T13）。svc 为 nil ⇒ 两条路由不注册。
func WithRevalidation(svc *revalidation.Service) Option {
	return func(s *Server) {
		if svc != nil {
			s.revalidationSvc = svc
		}
	}
}

// registerRevalidationRoutes 注册两条再验证路由（服务装配才调用）。
func (s *Server) registerRevalidationRoutes() {
	s.mux.HandleFunc("POST /api/revalidation/triggers", s.guarded(s.evaluateRevalidationTriggers))
	s.mux.HandleFunc("GET /api/revalidation/triggers", s.guarded(s.listRevalidationTriggers))
}

// evaluateRevalidationTriggers：有任一新行 ⇒ 201，全部幂等读回 ⇒ 200。
func (s *Server) evaluateRevalidationTriggers(w http.ResponseWriter, r *http.Request) {
	var target revalidation.Target
	if err := decodeBody(w, r, &target); err != nil {
		writeInvalidParams(w, err)
		return
	}
	result, err := s.revalidationSvc.Evaluate(r.Context(), target)
	if err != nil {
		writeError(w, err)
		return
	}
	code := http.StatusOK
	if result.CreatedAny() {
		code = http.StatusCreated
	}
	writeJSON(w, code, result)
}

// listRevalidationTriggers：按主体读回（无行 = 空数组，不折 404）。
func (s *Server) listRevalidationTriggers(w http.ResponseWriter, r *http.Request) {
	result, err := s.revalidationSvc.List(r.Context(), r.URL.Query().Get("definition_hash"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}
