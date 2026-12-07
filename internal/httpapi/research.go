package httpapi

// V3.0 M0-01 的协议主账 HTTP 面（docs/api-schema.md §9）：
//
//	POST /api/research/specs                              登记 ResearchSpec
//	GET  /api/research/specs/{id}/{version}               读回
//	POST /api/research/protocols                          登记 ResearchProtocol（创建即冻结）
//	GET  /api/research/protocols/{id}/{version}           读回
//	POST /api/research/protocols/{id}/{version}/replay    按冻结协议启动 replay
//	GET  /api/research/protocols/{id}/{version}/trials    trial / attempt / 计数
//	GET  /api/research/trials/{trial_id}                  单 trial 坐标 + 三态结论
//
// 传输层只做三件事：严格解码（未知字段 400）、折叠到 service 入参、状态码/错误码。
// 身份、幂等、计数、结论映射全部在 internal/research。

import (
	"net/http"

	"tellurion-orchestration/internal/research"
)

// WithResearchSubmitter 覆盖 replay 的 walk-forward 提交门（默认复用 `WithParents` 的
// service）。抽成装配项是为了让「协议主账 + 既有切窗」的接缝可测：测试注入桩，
// 生产复用 psvc（切窗 / 窗锁签发在那边，本包不复制）。
func WithResearchSubmitter(submitter research.WalkForwardSubmitter) Option {
	return func(s *Server) { s.researchSubmitter = submitter }
}

// WithResearchTrades 装配逐折成交数的读回门（设计 §6.1：只从 core 的逐窗
// `total_trades` 读，不从调用方自报、不重算）。
func WithResearchTrades(trades research.TradeCountSource) Option {
	return func(s *Server) { s.researchTrades = trades }
}

// WithResearchUniverseMembers 装配 replay 前的票池成员解析门（C1）。
// 缺省 fail-closed：replay 503 `universe_resolver_unavailable`。
func WithResearchUniverseMembers(members research.UniverseMemberResolver) Option {
	return func(s *Server) { s.researchUniverse = members }
}

// ResearchOption 装配协议主账（store 非 nil 才注册这七条路由）。
//
// resolver / calendar / submitter / universe members 的缺省行为都是 **fail-closed**：
//   - resolver 缺省 ⇒ 只校验形状，不与 owner 对拍（M0 夹具阶段）；
//   - calendar 缺省 ⇒ replay 503 `calendar_unavailable`；
//   - submitter 缺省 ⇒ replay 503 `walkforward_unavailable`；
//   - universe members 缺省 ⇒ replay 503 `universe_resolver_unavailable`（C1）。
//
// 三者都可以后补，但补的顺序不影响已登记协议的读面（读面不需要它们）。
func WithResearch(store research.Store, resolver research.Resolver, calendar research.CalendarSource) Option {
	return func(s *Server) {
		if store == nil {
			return
		}
		s.researchStore = store
		s.researchResolver = resolver
		s.researchCalendar = calendar
	}
}

// specRegisterBody 是 `POST /api/research/specs` 的响应（201 新建 / 200 幂等）。
type specRegisterBody struct {
	ResearchID  string `json:"research_id"`
	Version     string `json:"version"`
	ContentHash string `json:"content_hash"`
	Canonical   string `json:"canonical"`
	Created     bool   `json:"created"`
}

// protocolRegisterBody 是 `POST /api/research/protocols` 的响应。
type protocolRegisterBody struct {
	ProtocolID  string `json:"protocol_id"`
	Version     string `json:"version"`
	ContentHash string `json:"content_hash"`
	Canonical   string `json:"canonical"`
	FrozenAt    string `json:"frozen_at"`
	Created     bool   `json:"created"`
}

// replayRequestBody 是 replay 的全部入参。
//
// **只有两维**：幂等键与可选 trial_id。没有日期 / 票池 / 成本 / 参数 ——
// 那些只能来自冻结协议（设计 §7.1「拒绝覆盖字段」）。未知字段由 `decodeBody`
// 的 DisallowUnknownFields 拒绝（400），所以「传个日期想覆盖」在传输层就失败。
type replayRequestBody struct {
	IdempotencyKey string `json:"idempotency_key"`
	TrialID        string `json:"trial_id,omitempty"`
}

// researchReplayBody 是 replay 的响应（202 新建 attempt / 200 幂等重放）。
type researchReplayBody struct {
	TrialID          string `json:"trial_id"`
	Attempt          int    `json:"attempt"`
	ParentJobID      string `json:"parent_job_id"`
	Status           string `json:"status"`
	ProtocolHash     string `json:"protocol_hash"`
	IdempotentReplay bool   `json:"idempotent_replay,omitempty"`
	Created          bool   `json:"created"`
}

// researchSpecView 是读面（identity + canonical；不反解成第二套字段口径）。
type researchSpecView struct {
	ResearchID  string `json:"research_id"`
	Version     string `json:"version"`
	ContentHash string `json:"content_hash"`
	Canonical   string `json:"canonical"`
	CreatedAt   string `json:"created_at"`
}

// researchProtocolView 是读面。
type researchProtocolView struct {
	ProtocolID          string `json:"protocol_id"`
	Version             string `json:"version"`
	ContentHash         string `json:"content_hash"`
	Canonical           string `json:"canonical"`
	RegistrationMode    string `json:"registration_mode"`
	EvidenceEligibility string `json:"evidence_eligibility"`
	FrozenAt            string `json:"frozen_at"`
}

// trialsView 是 `GET .../trials` 的响应。
type trialsView struct {
	ProtocolRef research.ProtocolRef `json:"protocol_ref"`
	TrialCount  int                  `json:"trial_count"`
	Trials      []research.Trial     `json:"trials"`
}

// trialView 是 `GET /api/research/trials/{trial_id}` 的响应（含三态结论）。
type trialView struct {
	ProtocolRef research.ProtocolRef `json:"protocol_ref"`
	TrialID     string               `json:"trial_id"`
	Attempts    []research.Trial     `json:"attempts"`
	Conclusion  research.Conclusion  `json:"conclusion"`
}

// registerResearchSpec 见 docs/api-schema.md §9。
func (s *Server) registerResearchSpec(w http.ResponseWriter, r *http.Request) {
	var spec research.ResearchSpec
	if err := decodeBody(w, r, &spec); err != nil {
		writeInvalidParams(w, err)
		return
	}
	stored, created, err := s.rsvc.RegisterSpec(r.Context(), spec)
	if err != nil {
		writeError(w, err)
		return
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	writeJSON(w, status, specRegisterBody{
		ResearchID: stored.ResearchID, Version: stored.Version,
		ContentHash: stored.ContentHash, Canonical: stored.Canonical, Created: created,
	})
}

// getResearchSpec 见 docs/api-schema.md §9。
func (s *Server) getResearchSpec(w http.ResponseWriter, r *http.Request) {
	stored, err := s.rsvc.GetSpec(r.Context(), r.PathValue("id"), r.PathValue("version"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, researchSpecView{
		ResearchID: stored.ResearchID, Version: stored.Version,
		ContentHash: stored.ContentHash, Canonical: stored.Canonical,
		CreatedAt: stored.CreatedAt.UTC().Format("2006-01-02T15:04:05Z07:00"),
	})
}

// registerResearchProtocol 见 docs/api-schema.md §9（创建即冻结）。
func (s *Server) registerResearchProtocol(w http.ResponseWriter, r *http.Request) {
	var proto research.ResearchProtocol
	if err := decodeBody(w, r, &proto); err != nil {
		writeInvalidParams(w, err)
		return
	}
	stored, created, err := s.rsvc.RegisterProtocol(r.Context(), proto)
	if err != nil {
		writeError(w, err)
		return
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	writeJSON(w, status, protocolRegisterBody{
		ProtocolID: stored.ProtocolID, Version: stored.Version,
		ContentHash: stored.ContentHash, Canonical: stored.Canonical,
		FrozenAt: stored.FrozenAt.UTC().Format("2006-01-02T15:04:05Z07:00"),
		Created:  created,
	})
}

// getResearchProtocol 见 docs/api-schema.md §9。
func (s *Server) getResearchProtocol(w http.ResponseWriter, r *http.Request) {
	stored, err := s.rsvc.GetProtocol(r.Context(), r.PathValue("id"), r.PathValue("version"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, researchProtocolView{
		ProtocolID: stored.ProtocolID, Version: stored.Version,
		ContentHash: stored.ContentHash, Canonical: stored.Canonical,
		RegistrationMode:    string(stored.Protocol.RegistrationMode),
		EvidenceEligibility: string(stored.Protocol.EvidenceEligibility),
		FrozenAt:            stored.FrozenAt.UTC().Format("2006-01-02T15:04:05Z07:00"),
	})
}

// replayResearchProtocol 见 docs/api-schema.md §9。
func (s *Server) replayResearchProtocol(w http.ResponseWriter, r *http.Request) {
	var body replayRequestBody
	if err := decodeBody(w, r, &body); err != nil {
		writeInvalidParams(w, err)
		return
	}
	result, err := s.rsvc.Replay(r.Context(), research.ReplayRequest{
		ProtocolID:     r.PathValue("id"),
		Version:        r.PathValue("version"),
		IdempotencyKey: body.IdempotencyKey,
		TrialID:        body.TrialID,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	status := http.StatusAccepted
	if result.Replayed {
		status = http.StatusOK
	}
	writeJSON(w, status, researchReplayBody{
		TrialID: result.Trial.TrialID, Attempt: result.Trial.Attempt,
		ParentJobID: result.Trial.ParentJobID, Status: result.Trial.Status,
		ProtocolHash:     result.Trial.ProtocolHash,
		IdempotentReplay: result.Replayed, Created: result.Created,
	})
}

// listResearchTrials 见 docs/api-schema.md §9。
func (s *Server) listResearchTrials(w http.ResponseWriter, r *http.Request) {
	id, version := r.PathValue("id"), r.PathValue("version")
	trials, err := s.rsvc.ListTrials(r.Context(), id, version)
	if err != nil {
		writeError(w, err)
		return
	}
	count := 0
	if len(trials) > 0 {
		count = 0
		seen := make(map[string]struct{}, len(trials))
		for _, t := range trials {
			seen[t.TrialID] = struct{}{}
		}
		count = len(seen)
	}
	ref := research.ProtocolRef{ProtocolID: id, Version: version}
	if len(trials) > 0 {
		ref.ContentHash = trials[0].ProtocolHash
	}
	writeJSON(w, http.StatusOK, trialsView{ProtocolRef: ref, TrialCount: count, Trials: trials})
}

// getResearchTrial 见 docs/api-schema.md §9（坐标 + 三态结论）。
//
// 结论的输入全部来自**既有**坐标：OOS 证据行（`run.run_evidence(kind=oos)`）、
// 父作业锁状态（core 签发）与逐折成交数（`TradeCountSource` 读 core 的逐窗
// `total_trades`）。本端点不接受调用方自报 `trades` 或环境故障——自报输入会把
// 「读不到」伪装成「有结论」。
func (s *Server) getResearchTrial(w http.ResponseWriter, r *http.Request) {
	record, err := s.rsvc.GetTrial(r.Context(), r.PathValue("trial_id"))
	if err != nil {
		writeError(w, err)
		return
	}
	conclusion, err := s.rsvc.Conclusion(r.Context(), record.TrialID, r.URL.Query().Get("run_id"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, trialView{
		ProtocolRef: record.ProtocolRef, TrialID: record.TrialID,
		Attempts: record.Attempts, Conclusion: conclusion,
	})
}
