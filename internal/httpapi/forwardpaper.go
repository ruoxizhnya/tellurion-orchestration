package httpapi

// V3 M2 T7（2026-12-07）· ForwardPaper 控制面的 HTTP 面。
//
//   - `POST /api/forward-paper/specs`：登记一份预注册 spec（幂等；spec_hash 由
//     服务端复算）。
//   - `POST /api/forward-paper/{paper_id}/start`：registered→running（runner 未
//     装配 ⇒ 503 fail-closed，不启动一个没人执行的 FP）。
//   - `POST /api/forward-paper/{paper_id}/run-day`：执行一个交易日（幂等；停止
//     条件评估只消费 runner 上报 metrics，触发 ⇒ running→stopped，只触发一次）。
//   - `POST /api/forward-paper/{paper_id}/complete`：stopped/running → completed。
//   - `POST /api/forward-paper/{paper_id}/abort`：非终态 → aborted（reason 必填）。
//   - `GET /api/forward-paper/{paper_id}`：spec + 全部日循环行 + 当前态。
//
// 六条路由只在 FP store 装配时注册（同 T2/T3 风格）。**FP 与 Shadow 分开**：
// 这组端点不读也不写影子车道；`baseline_ref` 只是坐标。FP 的任何状态迁移都**不写**
// promotion 账本——晋级只走 `POST /api/promotions/transitions`。

import (
	"errors"
	"net/http"

	"tellurion-orchestration/internal/forwardpaper"
)

// WithForwardPaper 装配 ForwardPaper 控制面（V3 M2 T7）。
//
// store 必填（nil = 六条 forward-paper 路由不注册）；runner 可为 nil
// （`CORE_PAPER_URL` 未配置）：Start / RunDay 运行期 503
// `forward_paper_runner_unwired`（fail-closed），读面照常可用。
func WithForwardPaper(store forwardpaper.Store, runner forwardpaper.Runner) Option {
	return func(s *Server) {
		if store != nil {
			s.fpStore = store
			s.fpRunner = runner
		}
	}
}

// registerForwardPaperRoutes 注册六条 FP 路由（store 装配才调用）。
func (s *Server) registerForwardPaperRoutes() {
	s.mux.HandleFunc("POST /api/forward-paper/specs", s.guarded(s.registerFPSpec))
	s.mux.HandleFunc("POST /api/forward-paper/{paper_id}/start", s.guarded(s.startFPPaper))
	s.mux.HandleFunc("POST /api/forward-paper/{paper_id}/run-day", s.guarded(s.runFPDay))
	s.mux.HandleFunc("POST /api/forward-paper/{paper_id}/complete", s.guarded(s.completeFPPaper))
	s.mux.HandleFunc("POST /api/forward-paper/{paper_id}/abort", s.guarded(s.abortFPPaper))
	s.mux.HandleFunc("GET /api/forward-paper/{paper_id}", s.guarded(s.getFPPaper))
}

// registerFPSpec：201 新建 / 200 幂等（同 paper_id 同载荷）。
func (s *Server) registerFPSpec(w http.ResponseWriter, r *http.Request) {
	var spec forwardpaper.Spec
	if err := decodeBody(w, r, &spec); err != nil {
		writeInvalidParams(w, err)
		return
	}
	saved, created, err := s.fp.RegisterSpec(r.Context(), spec)
	if err != nil {
		writeError(w, err)
		return
	}
	code := http.StatusCreated
	if !created {
		code = http.StatusOK
	}
	writeJSON(w, code, map[string]any{"created": created, "spec": saved})
}

// startFPPaper：200 `running`；runner 未装配 503 / 未注册 404 / 非法迁移 409。
func (s *Server) startFPPaper(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Actor string `json:"actor"`
	}
	if err := decodeBody(w, r, &body); err != nil {
		writeInvalidParams(w, err)
		return
	}
	paperID := r.PathValue("paper_id")
	state, err := s.fp.Start(r.Context(), paperID, body.Actor)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"paper_id": paperID, "state": string(state)})
}

// runFPDay：201 新日行 / 200 幂等读回既有行。
func (s *Server) runFPDay(w http.ResponseWriter, r *http.Request) {
	var body struct {
		TradingDay string `json:"trading_day"`
	}
	if err := decodeBody(w, r, &body); err != nil {
		writeInvalidParams(w, err)
		return
	}
	paperID := r.PathValue("paper_id")
	rec, created, err := s.fp.RunDay(r.Context(), paperID, body.TradingDay)
	if err != nil {
		writeError(w, err)
		return
	}
	code := http.StatusCreated
	if !created {
		code = http.StatusOK
	}
	writeJSON(w, code, map[string]any{"paper_id": paperID, "trading_day": body.TradingDay, "created": created, "run": rec})
}

// completeFPPaper：200 `completed`。
func (s *Server) completeFPPaper(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Actor string `json:"actor"`
	}
	if err := decodeBody(w, r, &body); err != nil {
		writeInvalidParams(w, err)
		return
	}
	paperID := r.PathValue("paper_id")
	state, err := s.fp.Complete(r.Context(), paperID, body.Actor)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"paper_id": paperID, "state": string(state)})
}

// abortFPPaper：200 `aborted`；缺 reason ⇒ 400 `abort_reason_missing`（具名码
// 不走 invalid_params 兜底——「为什么中止」必须被显式点名）。
func (s *Server) abortFPPaper(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Actor  string `json:"actor"`
		Reason string `json:"reason"`
	}
	if err := decodeBody(w, r, &body); err != nil {
		writeInvalidParams(w, err)
		return
	}
	paperID := r.PathValue("paper_id")
	state, err := s.fp.Abort(r.Context(), paperID, body.Actor, body.Reason)
	if err != nil {
		if errors.Is(err, forwardpaper.ErrAbortReasonMissing) {
			writeJSON(w, http.StatusBadRequest, errorBody{Error: err.Error(), Code: "abort_reason_missing"})
			return
		}
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"paper_id": paperID, "state": string(state)})
}

// getFPPaper：spec + 全部日循环行 + 当前态；未知 paper ⇒ 404。
func (s *Server) getFPPaper(w http.ResponseWriter, r *http.Request) {
	view, err := s.fp.StateOf(r.Context(), r.PathValue("paper_id"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, view)
}
