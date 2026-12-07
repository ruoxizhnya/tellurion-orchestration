package httpapi

// V3.0 M0-01 协议主账的 HTTP 腿（内存主账 + 契约级 httptest owner 夹具，无库）。
//
// 钉住：201/200 幂等、400 hash_mismatch、400 未知字段（replay 拒绝覆盖字段）、
// 404/409 owner 引用、409 预算、trial 读面与三态结论、路由鉴权。

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"tellurion-orchestration/internal/plan"
	"tellurion-orchestration/internal/queue"
	"tellurion-orchestration/internal/research"
)

// researchDefinitionHash 是 T6 请求侧必填的合法定义身份（64 位小写 hex）。
const researchDefinitionHash = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

// ownerFixture 是 data / analytics 的契约级 httptest 夹具：只回身份三元组。
// 身份键按**真实 owner wire** 走：data 回 `universe_id`，analytics 回 `label_id`
// （C1 联调订正——旧夹具回 `id`，会让按 `id` 解码的客户端假绿）。
func ownerFixture(t *testing.T, wantID, wantVersion, hash string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// 路径形如 /internal/research/universes/<id>/<version>。
		parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
		if len(parts) < 4 {
			http.NotFound(w, r)
			return
		}
		id, version := parts[len(parts)-2], parts[len(parts)-1]
		if id != wantID || version != wantVersion {
			http.NotFound(w, r)
			return
		}
		idKey := "universe_id"
		if strings.HasPrefix(r.URL.Path, "/internal/research/labels/") {
			idKey = "label_id"
		}
		writeJSON(w, http.StatusOK, map[string]string{
			idKey: id, "version": version, "content_hash": hash,
		})
	}))
	t.Cleanup(srv.Close)
	return srv
}

// membersStub 是 replay 前成员解析门的桩（真实实现是 research.HTTPResolver）。
type membersStub struct {
	res     *research.UniverseResolution
	err     error
	calls   int
	gotRef  research.ObjectRef
	gotAsOf string
}

func (m *membersStub) ResolveMembers(_ context.Context, ref research.ObjectRef, asOf string) (*research.UniverseResolution, error) {
	m.calls++
	m.gotRef, m.gotAsOf = ref, asOf
	if m.err != nil {
		return nil, m.err
	}
	return m.res, nil
}

// fixtureMembers 是与 buildProtocolJSON 的 universe_ref 坐标一致的研究档解析。
func fixtureMembers() *research.UniverseResolution {
	return &research.UniverseResolution{
		UniverseID: "ev44-universe", Version: research.V1, ContentHash: strings.Repeat("b", 64),
		AsOf: "2025-01-02", PITAssertion: research.PITNotAsserted, PITEligible: false,
		RegistrationMode:    string(research.RegistrationRetrospectiveReplay),
		EvidenceEligibility: string(research.EligibilityResearchOnly),
		Status:              "ok",
		Symbols:             []string{"600000.SH", "000001.SZ", "300750.SZ"},
	}
}

// fakeWFSubmitter 是 replay 提交门的桩（真实实现是 parents.Service）。
type fakeWFSubmitter struct {
	calls []json.RawMessage
	fail  error
	n     int
}

func (f *fakeWFSubmitter) SubmitWalkForward(_ context.Context, key string, base json.RawMessage, cfg plan.WindowConfig, days []time.Time) (*queue.ParentRecord, bool, error) {
	f.calls = append(f.calls, append(json.RawMessage(nil), base...))
	if f.fail != nil {
		return nil, false, f.fail
	}
	f.n++
	return &queue.ParentRecord{
		ID: fmt.Sprintf("parent-%d", f.n), Kind: queue.ParentWalkForward,
		OOSStatus: "locked", OOSValid: true,
	}, true, nil
}

const researchSpecJSON = `{
	"research_id":"ev44-momentum","version":"v1","owner":"research-desk",
	"investment_question":"动量在小盘股上是否仍有超额？",
	"economic_hypothesis":"关注度不足导致价格调整滞后",
	"counter_hypotheses":["流动性溢价伪装成动量","微观结构噪声"],
	"asset_scope":["a_share"],"account_scope":"paper-default","benchmark":"hs300",
	"prediction_horizon_days":10,"holding_horizon_days":10,
	"capacity_budget":10000000,"risk_budget":0.15,
	"forbidden_scope":["st"],"data_rights":"research-only, internal",
	"decision_rights":"head-of-research","approval_policy":"two-eyes",
	"registration_mode":"retrospective_replay","evidence_eligibility":"research_only",
	"content_hash":"%s"
}`

// buildSpecJSON 用实现算出的 hash 填进 fixture（客户端必须能离线算出同一份）。
func buildSpecJSON(t *testing.T) string {
	t.Helper()
	spec := research.ResearchSpec{
		ResearchID: "ev44-momentum", Version: research.V1, Owner: "research-desk",
		InvestmentQuestion: "动量在小盘股上是否仍有超额？",
		EconomicHypothesis: "关注度不足导致价格调整滞后",
		CounterHypotheses:  []string{"流动性溢价伪装成动量", "微观结构噪声"},
		AssetScope:         []string{"a_share"}, AccountScope: "paper-default", Benchmark: "hs300",
		PredictionHorizonDays: 10, HoldingHorizonDays: 10,
		CapacityBudget: 10_000_000, RiskBudget: 0.15,
		ForbiddenScope: []string{"st"}, DataRights: "research-only, internal",
		DecisionRights: "head-of-research", ApprovalPolicy: "two-eyes",
		RegistrationMode:    research.RegistrationRetrospectiveReplay,
		EvidenceEligibility: research.EligibilityResearchOnly,
	}
	return fmt.Sprintf(researchSpecJSON, research.ResearchSpecHash(spec))
}

func buildProtocolJSON(t *testing.T, specHash, universeHash, labelHash string) string {
	t.Helper()
	return fmt.Sprintf(`{
		"protocol_id":"m0-replay-01","version":"v1",
		"research_ref":{"id":"ev44-momentum","version":"v1","content_hash":%q},
		"snapshot_ref":{"dataset_identity":%q,"data_version":null,"source":"market.read_bars_as_of"},
		"universe_ref":{"id":"ev44-universe","version":"v1","content_hash":%q},
		"label_ref":{"id":"rule-wf-eval","version":"v1","content_hash":%q},
		"baseline_ref":null,
		"base_run_spec":{"strategy":"momentum","strategy_params":{},"start_date":"2025-01-02","end_date":"2026-11-13","initial_capital":1000000,"commission_rate":0.0003,"slippage_rate":0.001,"fill_timing":"next_open","seed":7},
		"wfa_plan":{"train_days":90,"test_days":90,"step_days":90,"min_train_days":45},
		"purge_embargo":{"purge_days":2,"embargo_days":2},
		"parameter_space":{"lookback_days":10,"top_n":5},
		"trial_budget":{"max_trials":3,"counting_rule":"attempts"},
		"primary_metric":"avg_test_sharpe",
		"secondary_metrics":["avg_degradation","avg_test_return"],
		"risk_constraints":"max drawdown 20%%","cost_model_ref":"fees.a-share/v1",
		"execution_assumptions":"next_open, t+1",
		"random_seeds":[7,42],
		"stopping_rules":["budget exhausted","degradation > 50%%"],
		"pass_fail_inconclusive_rules":"见设计 §6.1",
		"registration_mode":"retrospective_replay","evidence_eligibility":"research_only",
		"frozen_at":"2026-12-06T09:00:00Z","content_hash":%q
	}`, specHash, strings.Repeat("a", 64), universeHash, labelHash, "PENDING")
}

// protocolHashOf 把协议 JSON 解码后重算 hash（测试的「客户端」侧）。
func protocolHashOf(t *testing.T, body string) string {
	t.Helper()
	var proto research.ResearchProtocol
	if err := json.Unmarshal([]byte(body), &proto); err != nil {
		t.Fatalf("decode protocol fixture: %v", err)
	}
	return research.ResearchProtocolHash(proto)
}

func newResearchServer(t *testing.T, submitter research.WalkForwardSubmitter, resolver research.Resolver, calendar research.CalendarSource) (*Server, *research.MemoryStore) {
	t.Helper()
	return newResearchServerWithMembers(t, submitter, resolver, calendar, &membersStub{res: fixtureMembers()})
}

// newResearchServerWithMembers 允许测试换成员解析门（含置 nil ⇒ 未装配）。
func newResearchServerWithMembers(t *testing.T, submitter research.WalkForwardSubmitter, resolver research.Resolver, calendar research.CalendarSource, members research.UniverseMemberResolver) (*Server, *research.MemoryStore) {
	t.Helper()
	store := research.NewMemoryStore()
	opts := []Option{
		WithResearch(store, resolver, calendar),
		WithResearchSubmitter(submitter),
		WithAuthorizer(principalAuthorizer{principal: "svc-research"}),
	}
	if members != nil {
		opts = append(opts, WithResearchUniverseMembers(members))
	}
	s := New(queue.NewMemory(), opts...)
	return s, store
}

func TestResearchSpecHTTP(t *testing.T) {
	s, _ := newResearchServer(t, nil, nil, nil)
	specBody := buildSpecJSON(t)

	code, resp := do(t, s, http.MethodPost, "/api/research/specs", specBody)
	if code != http.StatusCreated {
		t.Fatalf("register = %d (%s), want 201", code, resp)
	}
	var reg struct {
		ContentHash string `json:"content_hash"`
		Canonical   string `json:"canonical"`
		Created     bool   `json:"created"`
	}
	mustDecode(t, resp, &reg)
	if !reg.Created || len(reg.ContentHash) != 64 {
		t.Fatalf("register body = %+v", reg)
	}

	// 幂等：同字节再登记 ⇒ 200。
	if code, resp := do(t, s, http.MethodPost, "/api/research/specs", specBody); code != http.StatusOK {
		t.Fatalf("idempotent register = %d (%s), want 200", code, resp)
	}

	// 读回。
	code, resp = do(t, s, http.MethodGet, "/api/research/specs/ev44-momentum/v1", "")
	if code != http.StatusOK || !strings.Contains(resp, reg.ContentHash) {
		t.Fatalf("read = %d (%s)", code, resp)
	}

	// hash 不匹配：字节改了、声明没改（设计 §9.3 破坏验证 #1）。
	tampered := strings.Replace(specBody, `"owner":"research-desk"`, `"owner":"someone-else"`, 1)
	if code, resp := do(t, s, http.MethodPost, "/api/research/specs", tampered); code != http.StatusBadRequest || !strings.Contains(resp, "hash_mismatch") {
		t.Fatalf("tampered = %d (%s), want 400 hash_mismatch", code, resp)
	}

	// 未知字段：DisallowUnknownFields 当场拒。
	unknown := strings.Replace(specBody, `"owner":"research-desk"`, `"owner":"research-desk","extra_field":1`, 1)
	if code, resp := do(t, s, http.MethodPost, "/api/research/specs", unknown); code != http.StatusBadRequest || !strings.Contains(resp, "invalid_params") {
		t.Fatalf("unknown field = %d (%s), want 400", code, resp)
	}

	// 未知身份读回 ⇒ 404。
	if code, _ := do(t, s, http.MethodGet, "/api/research/specs/nope/v1", ""); code != http.StatusNotFound {
		t.Fatalf("unknown spec = %d, want 404", code)
	}
}

func TestResearchProtocolHTTP(t *testing.T) {
	universeHash, labelHash := strings.Repeat("b", 64), strings.Repeat("c", 64)
	universeSrv := ownerFixture(t, "ev44-universe", research.V1, universeHash)
	labelSrv := ownerFixture(t, "rule-wf-eval", research.V1, labelHash)
	resolver, err := research.NewOwnerResolver(research.OwnerHTTPOptions{
		UniverseBaseURL: universeSrv.URL, LabelBaseURL: labelSrv.URL,
	})
	if err != nil {
		t.Fatalf("resolver: %v", err)
	}
	s, _ := newResearchServer(t, nil, resolver, nil)

	// 先登记课题（research_ref 必须读回主账）。
	specBody := buildSpecJSON(t)
	if code, resp := do(t, s, http.MethodPost, "/api/research/specs", specBody); code != http.StatusCreated {
		t.Fatalf("spec = %d (%s)", code, resp)
	}
	var specReg struct {
		ContentHash string `json:"content_hash"`
	}
	mustDecode(t, specBodyHashResp(t, s, specBody), &specReg)

	protoBody := buildProtocolJSON(t, specReg.ContentHash, universeHash, labelHash)
	// 客户端把 hash 填进去（协议 JSON 的 content_hash 字段）。
	protoBody = strings.Replace(protoBody, `"content_hash":"PENDING"`, fmt.Sprintf(`"content_hash":%q`, protocolHashOf(t, protoBody)), 1)

	code, resp := do(t, s, http.MethodPost, "/api/research/protocols", protoBody)
	if code != http.StatusCreated {
		t.Fatalf("protocol = %d (%s), want 201", code, resp)
	}
	var reg struct {
		ContentHash string `json:"content_hash"`
		FrozenAt    string `json:"frozen_at"`
		Created     bool   `json:"created"`
	}
	mustDecode(t, resp, &reg)
	if !reg.Created || reg.FrozenAt == "" {
		t.Fatalf("protocol body = %+v, want created + frozen_at", reg)
	}

	// 读回：canonical + 冻结身份。
	if code, resp := do(t, s, http.MethodGet, "/api/research/protocols/m0-replay-01/v1", ""); code != http.StatusOK || !strings.Contains(resp, reg.ContentHash) {
		t.Fatalf("protocol read = %d (%s)", code, resp)
	}

	// ref 漂移：owner 的 hash 变了 ⇒ 409 ref_hash_mismatch（引用不得隐式解析）。
	driftedResolver, _ := research.NewOwnerResolver(research.OwnerHTTPOptions{
		UniverseBaseURL: ownerFixture(t, "ev44-universe", research.V1, strings.Repeat("d", 64)).URL,
		LabelBaseURL:    labelSrv.URL,
	})
	s2, _ := newResearchServer(t, nil, driftedResolver, nil)
	if code, _ := do(t, s2, http.MethodPost, "/api/research/specs", specBody); code != http.StatusCreated {
		t.Fatalf("spec for drift case")
	}
	driftBody := buildProtocolJSON(t, specReg.ContentHash, universeHash, labelHash)
	driftBody = strings.Replace(driftBody, `"content_hash":"PENDING"`,
		fmt.Sprintf(`"content_hash":%q`, protocolHashOf(t, driftBody)), 1)
	if code, resp := do(t, s2, http.MethodPost, "/api/research/protocols", driftBody); code != http.StatusConflict || !strings.Contains(resp, "ref_hash_mismatch") {
		t.Fatalf("drifted ref = %d (%s), want 409 ref_hash_mismatch", code, resp)
	}

	// ref 不存在：owner 404 ⇒ 404 ref_not_found。
	missingResolver, _ := research.NewOwnerResolver(research.OwnerHTTPOptions{
		UniverseBaseURL: ownerFixture(t, "other-universe", research.V1, universeHash).URL,
		LabelBaseURL:    labelSrv.URL,
	})
	s3, _ := newResearchServer(t, nil, missingResolver, nil)
	if code, _ := do(t, s3, http.MethodPost, "/api/research/specs", specBody); code != http.StatusCreated {
		t.Fatalf("spec for missing-ref case")
	}
	missingBody := buildProtocolJSON(t, specReg.ContentHash, universeHash, labelHash)
	missingBody = strings.Replace(missingBody, `"content_hash":"PENDING"`,
		fmt.Sprintf(`"content_hash":%q`, protocolHashOf(t, missingBody)), 1)
	if code, resp := do(t, s3, http.MethodPost, "/api/research/protocols", missingBody); code != http.StatusNotFound || !strings.Contains(resp, "ref_not_found") {
		t.Fatalf("missing ref = %d (%s), want 404 ref_not_found", code, resp)
	}
}

func specBodyHashResp(t *testing.T, s *Server, specBody string) string {
	t.Helper()
	code, resp := do(t, s, http.MethodPost, "/api/research/specs", specBody)
	if code != http.StatusCreated && code != http.StatusOK {
		t.Fatalf("spec register = %d (%s)", code, resp)
	}
	return resp
}

func TestResearchReplayHTTP(t *testing.T) {
	days := []time.Time{time.Date(2025, 1, 2, 0, 0, 0, 0, time.UTC)}
	sub := &fakeWFSubmitter{}
	s, store := newResearchServer(t, sub, nil, calendarStub(days))

	specBody := buildSpecJSON(t)
	var specReg struct {
		ContentHash string `json:"content_hash"`
	}
	mustDecode(t, specBodyHashResp(t, s, specBody), &specReg)
	protoBody := buildProtocolJSON(t, specReg.ContentHash, strings.Repeat("b", 64), strings.Repeat("c", 64))
	protoBody = strings.Replace(protoBody, `"content_hash":"PENDING"`, fmt.Sprintf(`"content_hash":%q`, protocolHashOf(t, protoBody)), 1)
	var protoReg struct {
		ContentHash string `json:"content_hash"`
	}
	code, resp := do(t, s, http.MethodPost, "/api/research/protocols", protoBody)
	if code != http.StatusCreated {
		t.Fatalf("protocol = %d (%s)", code, resp)
	}
	mustDecode(t, resp, &protoReg)

	replayBody := `{"definition_hash":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","idempotency_key":"replay-1"}`
	code, resp = do(t, s, http.MethodPost, "/api/research/protocols/m0-replay-01/v1/replay", replayBody)
	if code != http.StatusAccepted {
		t.Fatalf("replay = %d (%s), want 202", code, resp)
	}
	var first struct {
		TrialID     string `json:"trial_id"`
		Attempt     int    `json:"attempt"`
		ParentJobID string `json:"parent_job_id"`
	}
	mustDecode(t, resp, &first)
	if first.TrialID == "" || first.Attempt != 1 || first.ParentJobID == "" {
		t.Fatalf("replay body = %+v", first)
	}

	// 幂等重放：200，同一 trial/attempt。
	code, resp = do(t, s, http.MethodPost, "/api/research/protocols/m0-replay-01/v1/replay", replayBody)
	if code != http.StatusOK || !strings.Contains(resp, first.TrialID) {
		t.Fatalf("idempotent replay = %d (%s), want 200 same trial", code, resp)
	}
	if len(sub.calls) != 1 {
		t.Fatalf("submitter calls = %d, want 1", len(sub.calls))
	}
	// C1：下发的 base 必须带解析出的票池（冻结 universe_ref 在冻结 start_date 的成员）。
	var submittedBase map[string]json.RawMessage
	if err := json.Unmarshal(sub.calls[0], &submittedBase); err != nil {
		t.Fatalf("submitted base is not an object: %v (%s)", err, sub.calls[0])
	}
	if string(submittedBase["stock_pool"]) != `["600000.SH","000001.SZ","300750.SZ"]` {
		t.Fatalf("submitted stock_pool = %s, want resolved members", submittedBase["stock_pool"])
	}

	// 覆盖冻结字段：请求里塞日期 ⇒ 传输层 400（不是「被忽略」）。
	override := `{"definition_hash":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","idempotency_key":"replay-2","start_date":"2020-01-01"}`
	if code, resp := do(t, s, http.MethodPost, "/api/research/protocols/m0-replay-01/v1/replay", override); code != http.StatusBadRequest {
		t.Fatalf("override = %d (%s), want 400", code, resp)
	}

	// 重试：同 trial_id 新 attempt ⇒ 202，attempt=2；预算（max_trials=2）不因此耗尽。
	code, resp = do(t, s, http.MethodPost, "/api/research/protocols/m0-replay-01/v1/replay",
		fmt.Sprintf(`{"definition_hash":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","idempotency_key":"replay-1-retry","trial_id":%q}`, first.TrialID))
	if code != http.StatusAccepted || !strings.Contains(resp, `"attempt":2`) {
		t.Fatalf("retry = %d (%s), want 202 attempt 2", code, resp)
	}

	// trials 读面：两次 attempt、1 个 trial。
	code, resp = do(t, s, http.MethodGet, "/api/research/protocols/m0-replay-01/v1/trials", "")
	if code != http.StatusOK || !strings.Contains(resp, `"trial_count":1`) {
		t.Fatalf("trials = %d (%s)", code, resp)
	}

	// 第二 trial 用尽预算（max_trials=2 ⇒ 还能再开一个），第三个 ⇒ 409。
	code, resp = do(t, s, http.MethodPost, "/api/research/protocols/m0-replay-01/v1/replay", `{"definition_hash":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","idempotency_key":"replay-3"}`)
	if code != http.StatusAccepted {
		t.Fatalf("second trial = %d (%s), want 202", code, resp)
	}
	code, resp = do(t, s, http.MethodPost, "/api/research/protocols/m0-replay-01/v1/replay", `{"definition_hash":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","idempotency_key":"replay-4"}`)
	if code != http.StatusConflict || !strings.Contains(resp, "trial_budget_exhausted") {
		t.Fatalf("budget = %d (%s), want 409 trial_budget_exhausted", code, resp)
	}

	// 单 trial 读面：已排到父作业，但证据门未装配 ⇒ environment_failed（依赖不可用，
	// 不是条目级 unavailable，也不是 uncovered：这次确实执行了）。
	code, resp = do(t, s, http.MethodGet, "/api/research/trials/"+first.TrialID, "")
	if code != http.StatusOK || !strings.Contains(resp, `"status":"environment_failed"`) {
		t.Fatalf("trial = %d (%s), want environment_failed", code, resp)
	}
	_ = store
}

func TestResearchMissingCalendarIs503(t *testing.T) {
	s, _ := newResearchServer(t, &fakeWFSubmitter{}, nil, nil)
	// 协议登记 + replay：缺日历 ⇒ 503 calendar_unavailable（不猜交易日）。
	specBody := buildSpecJSON(t)
	var specReg struct {
		ContentHash string `json:"content_hash"`
	}
	mustDecode(t, specBodyHashResp(t, s, specBody), &specReg)
	protoBody := buildProtocolJSON(t, specReg.ContentHash, strings.Repeat("b", 64), strings.Repeat("c", 64))
	protoBody = strings.Replace(protoBody, `"content_hash":"PENDING"`, fmt.Sprintf(`"content_hash":%q`, protocolHashOf(t, protoBody)), 1)
	if code, resp := do(t, s, http.MethodPost, "/api/research/protocols", protoBody); code != http.StatusCreated {
		t.Fatalf("protocol = %d (%s)", code, resp)
	}
	if code, resp := do(t, s, http.MethodPost, "/api/research/protocols/m0-replay-01/v1/replay", `{"definition_hash":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","idempotency_key":"k1"}`); code != http.StatusServiceUnavailable || !strings.Contains(resp, "calendar_unavailable") {
		t.Fatalf("replay without calendar = %d (%s), want 503", code, resp)
	}
}

// calendarStub 是交易日历的桩（真实来源在 core 的只读端点，联调时替换）。
type calendarStub []time.Time

func (c calendarStub) TradingDays(context.Context, string, string) ([]time.Time, error) {
	return c, nil
}

// TestResearchReplayUniverseFailureCodes 钉住 C1 第 3/4/5 条的 HTTP 错误码：
// 未装配解析门 ⇒ 503；缺 listing ⇒ 409 universe_unavailable；非研究档 ⇒ 409。
// 三条都不得默认放行，且不得占 trial 预算（提交前失败不记 attempt）。
func TestResearchReplayUniverseFailureCodes(t *testing.T) {
	days := []time.Time{time.Date(2025, 1, 2, 0, 0, 0, 0, time.UTC)}
	cases := []struct {
		name     string
		members  func() research.UniverseMemberResolver
		wantCode int
		wantBody string
	}{
		{"resolver_not_assembled", func() research.UniverseMemberResolver { return nil },
			http.StatusServiceUnavailable, "universe_resolver_unavailable"},
		{"resolver_transport_failure", func() research.UniverseMemberResolver {
			return &membersStub{err: research.ErrUniverseResolverUnavailable}
		}, http.StatusServiceUnavailable, "universe_resolver_unavailable"},
		{"incomplete_listing", func() research.UniverseMemberResolver {
			res := fixtureMembers()
			res.Status = "incomplete"
			res.UnavailableCount = 2
			return &membersStub{res: res}
		}, http.StatusConflict, "universe_unavailable"},
		{"empty_symbols", func() research.UniverseMemberResolver {
			res := fixtureMembers()
			res.Symbols = nil
			return &membersStub{res: res}
		}, http.StatusConflict, "universe_unavailable"},
		{"pit_eligible_true", func() research.UniverseMemberResolver {
			res := fixtureMembers()
			res.PITEligible = true
			return &membersStub{res: res}
		}, http.StatusConflict, "universe_not_research_only"},
		{"mode_drift", func() research.UniverseMemberResolver {
			res := fixtureMembers()
			res.RegistrationMode = "pre_registered"
			return &membersStub{res: res}
		}, http.StatusConflict, "universe_not_research_only"},
		{"hash_drift", func() research.UniverseMemberResolver {
			res := fixtureMembers()
			res.ContentHash = strings.Repeat("d", 64)
			return &membersStub{res: res}
		}, http.StatusConflict, "ref_hash_mismatch"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			sub := &fakeWFSubmitter{}
			s, store := newResearchServerWithMembers(t, sub, nil, calendarStub(days), c.members())
			specBody := buildSpecJSON(t)
			var specReg struct {
				ContentHash string `json:"content_hash"`
			}
			mustDecode(t, specBodyHashResp(t, s, specBody), &specReg)
			protoBody := buildProtocolJSON(t, specReg.ContentHash, strings.Repeat("b", 64), strings.Repeat("c", 64))
			protoBody = strings.Replace(protoBody, `"content_hash":"PENDING"`, fmt.Sprintf(`"content_hash":%q`, protocolHashOf(t, protoBody)), 1)
			var protoReg struct {
				ContentHash string `json:"content_hash"`
			}
			code, resp := do(t, s, http.MethodPost, "/api/research/protocols", protoBody)
			if code != http.StatusCreated {
				t.Fatalf("protocol = %d (%s)", code, resp)
			}
			mustDecode(t, resp, &protoReg)

			code, resp = do(t, s, http.MethodPost, "/api/research/protocols/m0-replay-01/v1/replay", `{"definition_hash":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","idempotency_key":"k1"}`)
			if code != c.wantCode || !strings.Contains(resp, c.wantBody) {
				t.Fatalf("replay = %d (%s), want %d %s", code, resp, c.wantCode, c.wantBody)
			}
			if len(sub.calls) != 0 {
				t.Fatalf("submitter calls = %d, want 0（判据不过不得提交）", len(sub.calls))
			}
			count, err := store.CountAttempts(context.Background(), protoReg.ContentHash)
			if err != nil || count != 0 {
				t.Fatalf("attempt count = %d / %v, want 0（提交前失败不占预算）", count, err)
			}
		})
	}
}

// TestReplayRequiresDefinitionHash 钉住 T6 的请求侧硬闸：缺 ⇒ 400
// definition_hash_required；非 64 位小写 hex ⇒ 400 definition_hash_invalid。
// 校验在查主账之前（不注册协议也应先撞这两个码）。
func TestReplayRequiresDefinitionHash(t *testing.T) {
	s, store := newResearchServer(t, &fakeWFSubmitter{}, nil, calendarStub(nil))
	cases := []struct {
		name string
		body string
		code string
	}{
		{"missing", `{"idempotency_key":"k1"}`, "definition_hash_required"},
		{"empty", `{"idempotency_key":"k1","definition_hash":""}`, "definition_hash_required"},
		{"too_short", `{"idempotency_key":"k1","definition_hash":"abc"}`, "definition_hash_invalid"},
		{"uppercase", `{"idempotency_key":"k1","definition_hash":"0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF"}`, "definition_hash_invalid"},
		{"non_hex", `{"idempotency_key":"k1","definition_hash":"zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz"}`, "definition_hash_invalid"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			code, resp := do(t, s, http.MethodPost, "/api/research/protocols/m0-replay-01/v1/replay", c.body)
			if code != http.StatusBadRequest || !strings.Contains(resp, c.code) {
				t.Fatalf("replay = %d (%s), want 400 %s", code, resp, c.code)
			}
			if count, err := store.CountAttempts(context.Background(), ""); err != nil || count != 0 {
				t.Fatalf("attempt count = %d / %v, want 0（不得落没身份的行）", count, err)
			}
		})
	}
}

func mustDecode(t *testing.T, body string, dst any) {
	t.Helper()
	if err := json.Unmarshal([]byte(body), dst); err != nil {
		t.Fatalf("decode body: %v (%s)", err, body)
	}
}
