package httpapi

// V3 M3a T2（2026-12-08）· 双跑控制面的 HTTP 面。
//
//   - `POST /api/dual-runs/specs`：登记一份预注册 spec（严格解码 + contracts
//     `ParseSpec`，指纹由内容派生，调用方自报的 hash 必须与复算值一致）。
//   - `POST /api/dual-runs/{id}/start`：registered→running。
//   - `POST /api/dual-runs/{id}/days`：落一行日账（同日幂等；新行上评估状态迁移）。
//   - `POST /api/dual-runs/{id}/complete`：running→completed（窗口末端已到）。
//   - `POST /api/dual-runs/{id}/abort`：非终态→aborted（reason 必填）。
//   - `GET  /api/dual-runs/{id}`：spec + 当前态 + **权威链**日账 + 切换记录。
//   - `GET  /api/dual-runs/{id}/chains/{role}`：按角色读一条链；候选链每一行带
//     `authority: "candidate"`。
//   - `POST /api/dual-runs/{id}/switches`：提交一条权威切换记录（append-only）。
//
// 八条路由只在双跑 store 装配时注册（同 T3/T7 风格）。这组端点**不读也不写**
// FP / 晋级 / 证据面：切换记录写完之后什么都不触发（设计 §8.2）。

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"tellurion-orchestration/internal/dualrun"
)

// WithDualRun 装配双跑控制面（V3 M3a T2）。store 为 nil ⇒ 八条路由不注册。
func WithDualRun(store dualrun.Store) Option {
	return func(s *Server) {
		if store != nil {
			s.drStore = store
		}
	}
}

// registerDualRunRoutes 注册八条双跑路由（store 装配才调用）。
func (s *Server) registerDualRunRoutes() {
	s.mux.HandleFunc("POST /api/dual-runs/specs", s.guarded(s.registerDualRunSpec))
	s.mux.HandleFunc("POST /api/dual-runs/{id}/start", s.guarded(s.startDualRun))
	s.mux.HandleFunc("POST /api/dual-runs/{id}/days", s.guarded(s.recordDualRunDay))
	s.mux.HandleFunc("POST /api/dual-runs/{id}/complete", s.guarded(s.completeDualRun))
	s.mux.HandleFunc("POST /api/dual-runs/{id}/abort", s.guarded(s.abortDualRun))
	s.mux.HandleFunc("POST /api/dual-runs/{id}/switches", s.guarded(s.submitDualRunSwitch))
	s.mux.HandleFunc("GET /api/dual-runs/{id}", s.guarded(s.getDualRun))
	s.mux.HandleFunc("GET /api/dual-runs/{id}/chains/{role}", s.guarded(s.getDualRunChain))
}

// dualRunBody 读原始报文：契约的严格解码（未知字段 / 尾部内容 / 未知枚举）
// 只有一份实现（contracts `dualrun` 的 Parse*），本层不另写 json.Unmarshal。
func dualRunBody(w http.ResponseWriter, r *http.Request) ([]byte, error) {
	if r.Body == nil {
		return nil, errors.New("request body is required")
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxBodyBytes))
	if err != nil {
		return nil, err
	}
	if len(raw) == 0 {
		return nil, errors.New("request body is required")
	}
	return raw, nil
}

// registerDualRunSpec：201 新建 / 200 幂等（同 id 同指纹）。
func (s *Server) registerDualRunSpec(w http.ResponseWriter, r *http.Request) {
	raw, err := dualRunBody(w, r)
	if err != nil {
		writeInvalidParams(w, err)
		return
	}
	spec, err := dualrun.ParseSpec(raw)
	if err != nil {
		writeInvalidParams(w, err)
		return
	}
	saved, created, err := s.dr.RegisterSpec(r.Context(), spec)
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

// startDualRun：200 `running`；未注册 404 / 非法迁移 409。
func (s *Server) startDualRun(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Actor string `json:"actor"`
	}
	if err := decodeBody(w, r, &body); err != nil {
		writeInvalidParams(w, err)
		return
	}
	dualRunID := r.PathValue("id")
	state, err := s.dr.Start(r.Context(), dualRunID, body.Actor)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"dual_run_id": dualRunID, "state": string(state)})
}

// recordDualRunDay：201 新行 / 200 幂等读回既有行。
func (s *Server) recordDualRunDay(w http.ResponseWriter, r *http.Request) {
	raw, err := dualRunBody(w, r)
	if err != nil {
		writeInvalidParams(w, err)
		return
	}
	rec, err := dualrun.ParseDailyRecord(raw)
	if err != nil {
		writeInvalidParams(w, err)
		return
	}
	if id := r.PathValue("id"); id != rec.DualRunID {
		writeInvalidParams(w, errors.New("路径 dual_run_id 与报文 dual_run_id 不一致（日账只能落在自己所属的双跑上）"))
		return
	}
	row, created, err := s.dr.RecordDay(r.Context(), rec)
	if err != nil {
		writeError(w, err)
		return
	}
	code := http.StatusCreated
	if !created {
		code = http.StatusOK
	}
	writeJSON(w, code, map[string]any{
		"dual_run_id": row.Record.DualRunID,
		"trading_day": row.Record.TradingDay,
		"created":     created,
		"day_hash":    row.Hash,
		"conclusion":  row.Record.Diff.Conclusion,
		"record":      row.Record,
	})
}

// completeDualRun：200 `completed`。
func (s *Server) completeDualRun(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Actor string `json:"actor"`
	}
	if err := decodeBody(w, r, &body); err != nil {
		writeInvalidParams(w, err)
		return
	}
	dualRunID := r.PathValue("id")
	state, err := s.dr.Complete(r.Context(), dualRunID, body.Actor)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"dual_run_id": dualRunID, "state": string(state)})
}

// abortDualRun：200 `aborted`（reason 必填）。
func (s *Server) abortDualRun(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Actor  string `json:"actor"`
		Reason string `json:"reason"`
	}
	if err := decodeBody(w, r, &body); err != nil {
		writeInvalidParams(w, err)
		return
	}
	dualRunID := r.PathValue("id")
	state, err := s.dr.Abort(r.Context(), dualRunID, body.Actor, body.Reason)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"dual_run_id": dualRunID, "state": string(state)})
}

// getDualRun：spec + 当前态 + 权威链日账 + 切换记录；未知 id ⇒ 404。
func (s *Server) getDualRun(w http.ResponseWriter, r *http.Request) {
	view, err := s.dr.StateOf(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, view)
}

// getDualRunChain：按角色读一条链（`authority` / `candidate`）。
// 候选链的每一行都带 `authority: "candidate"`（角色是行的属性，不是调用方的记忆）。
func (s *Server) getDualRunChain(w http.ResponseWriter, r *http.Request) {
	view, err := s.dr.Chain(r.Context(), r.PathValue("id"), dualrun.ChainRole(r.PathValue("role")))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, view)
}

// submitDualRunSwitch：201 新建 / 200 幂等。写完之后不触发任何动作。
func (s *Server) submitDualRunSwitch(w http.ResponseWriter, r *http.Request) {
	raw, err := dualRunBody(w, r)
	if err != nil {
		writeInvalidParams(w, err)
		return
	}
	sw, err := dualrun.ParseAuthoritySwitch(raw)
	if err != nil {
		// 批准人身份是**具名承诺**的错（agent 不得批准），不能被 invalid_params
		// 兜底吞掉：它决定调用方该换人还是改报文。契约的 Validate 也会拒同一个
		// 身份，但那条错误是「形状错」；这里只看一个字段决定 wire code，
		// 不重复解释形状（形状的唯一判据仍是 contracts 的 Parse/Validate）。
		if hasAgentApprover(raw) {
			writeJSON(w, http.StatusBadRequest, errorBody{
				Error: "approver is an agent identity: agent 只能提出 / 挑战，不得批准权威切换",
				Code:  "agent_cannot_approve",
			})
			return
		}
		writeInvalidParams(w, err)
		return
	}
	if id := r.PathValue("id"); id != sw.DualRunID {
		writeInvalidParams(w, errors.New("路径 dual_run_id 与报文 dual_run_id 不一致（切换只能引用自己所属的双跑）"))
		return
	}
	saved, created, err := s.dr.SubmitSwitch(r.Context(), sw)
	if err != nil {
		writeError(w, err)
		return
	}
	code := http.StatusCreated
	if !created {
		code = http.StatusOK
	}
	writeJSON(w, code, map[string]any{"created": created, "authority_switch": saved})
}

// agentApproverPrefix 与 contracts `dualrun` 的 identically-named 判据同值：
// agent 只能提出 / 挑战，不得批准。
const agentApproverPrefix = "agent:"

// hasAgentApprover 只回答「报文里的 approver 是不是 agent 身份」，用于挑 wire code。
// 它不校验任何别的字段——形状的真正判据是 contracts 的 `ParseAuthoritySwitch`。
func hasAgentApprover(raw []byte) bool {
	var peek struct {
		Approver string `json:"approver"`
	}
	if err := json.Unmarshal(raw, &peek); err != nil {
		return false
	}
	return strings.HasPrefix(strings.TrimSpace(peek.Approver), agentApproverPrefix)
}
