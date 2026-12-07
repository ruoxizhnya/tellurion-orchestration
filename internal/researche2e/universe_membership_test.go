package researche2e

// C1 验收（交接包 03 §3.1 第 2/3/4 条）：
// 「协议登记 → 引用解析 → 成员列表与夹具一致」，口径与 data 侧
// `internal/universe` 的 TestDelistedMembership / TestMissingListingDataUnavailable 一致。
//
// 夹具 = data 仓 `internal/universe/testdata/universe_50.json` 的逐字节副本
// （testdata/universe_50.json）。owner 侧用 httptest 按 data 的真实 wire 服务：
// 读回 `universe_id`，解析 `POST .../{id}/{version}/resolve`（as_of ∈ [listed_on,
// delisted_on] 闭区间，退市日当天仍在市、次日剔除；as_of 越界 400）。
//
// 期望值**不重算判据**：直接用夹具的 `symbols` 数组 + 显式字面量断言
// （49 票 / 32 票 / 31 票与 600003.SH、600007.SH 的边界），避免「服务端与测试
// 用同一段判据代码互相证明」的假绿。真实跨实现对拍在 C1 的隔离栈腿上做。

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"tellurion-orchestration/internal/httpapi"
	"tellurion-orchestration/internal/queue"
	"tellurion-orchestration/internal/research"
)

type fixtureMember struct {
	Symbol     string  `json:"symbol"`
	ListedOn   string  `json:"listed_on"`
	DelistedOn *string `json:"delisted_on"`
}

type universeFixture struct {
	UniverseID          string          `json:"universe_id"`
	Version             string          `json:"version"`
	EffectiveStart      string          `json:"effective_start"`
	EffectiveEnd        string          `json:"effective_end"`
	Symbols             []string        `json:"symbols"`
	Members             []fixtureMember `json:"members"`
	PITAssertion        string          `json:"pit_assertion"`
	RegistrationMode    string          `json:"registration_mode"`
	EvidenceEligibility string          `json:"evidence_eligibility"`
	ContentHash         string          `json:"content_hash"`
}

func loadUniverseFixture(t *testing.T) universeFixture {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", "universe_50.json"))
	if err != nil {
		t.Fatalf("read fixture: %v", err)
	}
	var fx universeFixture
	if err := json.Unmarshal(raw, &fx); err != nil {
		t.Fatalf("decode fixture: %v", err)
	}
	if len(fx.Members) != 50 || len(fx.Symbols) != 50 {
		t.Fatalf("fixture = %d members / %d symbols, want 50/50", len(fx.Members), len(fx.Symbols))
	}
	return fx
}

// includedAt 是 data 侧 resolveMember 的口径：as_of ∈ [listed_on, delisted_on]。
func (m fixtureMember) includedAt(asOf string) bool {
	if m.ListedOn > asOf {
		return false
	}
	return m.DelistedOn == nil || asOf <= *m.DelistedOn
}

// dataOwner 服务 data 的研究读回 + 解析端点。
//
// mode: "ok" = 正常解析；"missing_listing" = 缺 listing 数据（全部 unavailable，
// status=incomplete，symbols 空）。serveHash 非空时读回/解析改回该 hash（漂移腿）。
func dataOwner(t *testing.T, fx universeFixture, mode, serveHash string) *httptest.Server {
	t.Helper()
	hash := fx.ContentHash
	if serveHash != "" {
		hash = serveHash
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
		if len(parts) < 5 || !strings.Contains(r.URL.Path, "/internal/research/universes/") {
			http.NotFound(w, r)
			return
		}
		isResolve := parts[len(parts)-1] == "resolve"
		gotID, gotVersion := parts[len(parts)-2], parts[len(parts)-1]
		if isResolve {
			// /internal/research/universes/{id}/{version}/resolve
			gotID, gotVersion = parts[len(parts)-3], parts[len(parts)-2]
		}
		w.Header().Set("Content-Type", "application/json")

		if r.Method == http.MethodPost && isResolve {
			if gotID != fx.UniverseID {
				http.NotFound(w, r)
				return
			}
			var body struct {
				AsOf string `json:"as_of"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if body.AsOf < fx.EffectiveStart || body.AsOf > fx.EffectiveEnd {
				// data 的 ErrAsOfOutOfRange 腿：越界不是「空票池」，是拒绝。
				http.Error(w, "as_of out of effective window", http.StatusBadRequest)
				return
			}
			if mode == "missing_listing" {
				_, _ = fmt.Fprintf(w, `{"universe_id":%q,"version":%q,"content_hash":%q,"as_of":%q,
					"pit_assertion":%q,"pit_eligible":false,"registration_mode":%q,"evidence_eligibility":%q,
					"status":"incomplete","symbols":[],"unavailable_count":%d}`,
					fx.UniverseID, fx.Version, hash, body.AsOf,
					fx.PITAssertion, fx.RegistrationMode, fx.EvidenceEligibility, len(fx.Members))
				return
			}
			symbols := make([]string, 0, len(fx.Members))
			for _, m := range fx.Members {
				if m.includedAt(body.AsOf) {
					symbols = append(symbols, m.Symbol)
				}
			}
			sort.Strings(symbols)
			_, _ = fmt.Fprintf(w, `{"universe_id":%q,"version":%q,"content_hash":%q,"as_of":%q,
				"pit_assertion":%q,"pit_eligible":false,"registration_mode":%q,"evidence_eligibility":%q,
				"status":"ok","symbols":%s,"unavailable_count":0}`,
				fx.UniverseID, fx.Version, hash, body.AsOf,
				fx.PITAssertion, fx.RegistrationMode, fx.EvidenceEligibility, mustJSON(t, symbols))
			return
		}

		if gotID != fx.UniverseID || gotVersion != fx.Version {
			http.NotFound(w, r)
			return
		}
		_, _ = fmt.Fprintf(w, `{"universe_id":%q,"version":%q,"content_hash":%q}`,
			fx.UniverseID, fx.Version, hash)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return string(raw)
}

// c1Harness 装一套 server：data owner + analytics label owner + 主账。
type c1Harness struct {
	server *httpapi.Server
	store  *research.MemoryStore
	sub    *wfSubmitter
	spec   research.ResearchSpec
	proto  research.ResearchProtocol
}

func newC1Harness(t *testing.T, fx universeFixture, mode, serveHash string) *c1Harness {
	t.Helper()
	dataSrv := dataOwner(t, fx, mode, serveHash)
	labelHash := h64("c1-label")
	labelSrv := ownerSrv(t, "labels", "rule-wf-eval", "v1", labelHash)
	resolver, err := research.NewOwnerResolver(research.OwnerHTTPOptions{
		UniverseBaseURL: dataSrv.URL, LabelBaseURL: labelSrv.URL,
	})
	if err != nil {
		t.Fatalf("resolver: %v", err)
	}
	store := research.NewMemoryStore()
	sub := &wfSubmitter{}
	server := httpapi.New(queue.NewMemory(),
		httpapi.WithResearch(store, resolver, calendar{days: []time.Time{time.Date(2025, 1, 2, 0, 0, 0, 0, time.UTC)}}),
		httpapi.WithResearchSubmitter(sub),
		httpapi.WithResearchUniverseMembers(resolver),
		httpapi.WithAuthorizer(testAuth{sub: "svc-c1"}),
	)
	spec := research.ResearchSpec{
		ResearchID: "ev44-c1", Version: "v1", Owner: "research-desk",
		InvestmentQuestion: "动量在小盘股上是否仍有超额？", EconomicHypothesis: "调整滞后",
		CounterHypotheses: []string{"流动性溢价伪装成动量"},
		AssetScope:        []string{"a_share"}, AccountScope: "paper", Benchmark: "hs300",
		PredictionHorizonDays: 10, HoldingHorizonDays: 10,
		CapacityBudget: 1_000_000, RiskBudget: 0.1, ForbiddenScope: []string{},
		DataRights: "internal", DecisionRights: "head", ApprovalPolicy: "two-eyes",
		RegistrationMode:    research.RegistrationRetrospectiveReplay,
		EvidenceEligibility: research.EligibilityResearchOnly,
	}
	spec.ContentHash = research.ResearchSpecHash(spec)
	post(t, server, "/api/research/specs", spec, http.StatusCreated)
	return &c1Harness{server: server, store: store, sub: sub, spec: spec, proto: research.ResearchProtocol{}}
}

// protocol 按给定 id / start_date / universe 引用构造冻结协议。
func (h *c1Harness) protocol(t *testing.T, id, startDate string, universe research.ObjectRef) research.ResearchProtocol {
	t.Helper()
	p := research.ResearchProtocol{
		ProtocolID: id, Version: "v1",
		ResearchRef:  research.ObjectRef{ID: h.spec.ResearchID, Version: h.spec.Version, ContentHash: h.spec.ContentHash},
		SnapshotRef:  research.SnapshotRef{DatasetIdentity: h64("c1-snapshot"), Source: "market.read_bars_as_of"},
		UniverseRef:  universe,
		LabelRef:     research.ObjectRef{ID: "rule-wf-eval", Version: "v1", ContentHash: h64("c1-label")},
		BaseRunSpec:  research.BaseRunSpec{Strategy: "momentum", StrategyParams: map[string]research.Scalar{}, StartDate: startDate, EndDate: "2026-11-13", InitialCapital: 1000000, CommissionRate: 0.0003, SlippageRate: 0.001, FillTiming: research.FillTimingNextOpen, Seed: 7},
		WFAPlan:      research.WalkForwardPlan{TrainDays: 90, TestDays: 90, StepDays: 90, MinTrainDays: 45},
		PurgeEmbargo: research.PurgeEmbargo{PurgeDays: 2, EmbargoDays: 2},
		ParameterSpace: map[string]research.Scalar{
			"lookback_days": scalarOf(10), "top_n": scalarOf(5),
		},
		TrialBudget:               research.TrialBudget{MaxTrials: 3, CountingRule: research.CountingRuleAttempts},
		PrimaryMetric:             "avg_test_sharpe",
		SecondaryMetrics:          []string{"avg_degradation"},
		RiskConstraints:           "dd 20%",
		CostModelRef:              "fees.a-share/v1",
		ExecutionAssumptions:      "next_open",
		RandomSeeds:               []int64{7},
		StoppingRules:             []string{"budget"},
		PassFailInconclusiveRules: "§6.1",
		RegistrationMode:          research.RegistrationRetrospectiveReplay,
		EvidenceEligibility:       research.EligibilityResearchOnly,
	}
	p.FrozenAt = "2026-12-06T09:00:00Z"
	p.ContentHash = research.ResearchProtocolHash(p)
	return p
}

func (h *c1Harness) registerProtocol(t *testing.T, p research.ResearchProtocol, want int) {
	t.Helper()
	post(t, h.server, "/api/research/protocols", p, want)
}

func (h *c1Harness) replayPool(t *testing.T, protocolID string) []string {
	t.Helper()
	var out struct {
		TrialID string `json:"trial_id"`
	}
	postInto(t, h.server, "/api/research/protocols/"+protocolID+"/v1/replay",
		map[string]string{"idempotency_key": "k-" + protocolID, "definition_hash": e2eDefinitionHash}, http.StatusAccepted, &out)
	if out.TrialID == "" {
		t.Fatalf("replay %s: empty trial_id", protocolID)
	}
	if len(h.sub.calls) == 0 {
		t.Fatalf("replay %s: submitter not called", protocolID)
	}
	base := h.sub.calls[len(h.sub.calls)-1]
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(base, &obj); err != nil {
		t.Fatalf("submitted base is not an object: %v (%s)", err, base)
	}
	var pool []string
	if err := json.Unmarshal(obj["stock_pool"], &pool); err != nil {
		t.Fatalf("stock_pool missing: %v (%s)", err, base)
	}
	return pool
}

func contains(list []string, want string) bool {
	for _, v := range list {
		if v == want {
			return true
		}
	}
	return false
}

// TestC1UniverseMembershipMatchesFixture 是 C1 的验收腿：
// 协议登记（owner refs 读回 + hash 一致）→ replay 前按冻结 start_date 解析成员 →
// 下发 base 的 stock_pool 与夹具一致；退市边界与 data 侧同口径。
func TestC1UniverseMembershipMatchesFixture(t *testing.T) {
	fx := loadUniverseFixture(t)
	h := newC1Harness(t, fx, "ok", "")
	ref := research.ObjectRef{ID: fx.UniverseID, Version: fx.Version, ContentHash: fx.ContentHash}

	// 1) 重放窗口起点：50 票中 600007.SH 已于 2024-12-31 退市 ⇒ 49 票。
	pA := h.protocol(t, "ev44-c1-replay-2025", "2025-01-02", ref)
	h.registerProtocol(t, pA, http.StatusCreated)
	poolA := h.replayPool(t, pA.ProtocolID)
	wantA := make([]string, 0, len(fx.Symbols))
	for _, s := range fx.Symbols {
		if s != "600007.SH" {
			wantA = append(wantA, s)
		}
	}
	sort.Strings(wantA)
	if strings.Join(poolA, ",") != strings.Join(wantA, ",") {
		t.Fatalf("stock_pool@2025-01-02 = %d 票 %v, want 夹具 49 票（仅剔除已退市的 600007.SH）", len(poolA), poolA)
	}

	// 2) 退市日当天仍在市（data TestDelistedMembership 的 before 腿）。
	pB := h.protocol(t, "ev44-c1-delist-day", "2026-11-02", ref)
	h.registerProtocol(t, pB, http.StatusCreated)
	poolB := h.replayPool(t, pB.ProtocolID)
	if len(poolB) != 32 || !contains(poolB, "600003.SH") || !contains(poolB, "600005.SH") || contains(poolB, "600007.SH") {
		t.Fatalf("stock_pool@2026-11-02 = %d 票（含 600003.SH=%t）, want 32 票且含退市当天的 600003.SH",
			len(poolB), contains(poolB, "600003.SH"))
	}

	// 3) 退市次日剔除（after 腿），且已知退市不是 incomplete。
	pC := h.protocol(t, "ev44-c1-delist-after", "2026-11-03", ref)
	h.registerProtocol(t, pC, http.StatusCreated)
	poolC := h.replayPool(t, pC.ProtocolID)
	if len(poolC) != 31 || contains(poolC, "600003.SH") {
		t.Fatalf("stock_pool@2026-11-03 = %d 票（含 600003.SH=%t）, want 31 票且已剔除 600003.SH",
			len(poolC), contains(poolC, "600003.SH"))
	}
	excluded := []string{"000018.SZ", "000024.SZ", "000033.SZ", "000038.SZ", "000047.SZ", "000502.SZ",
		"000507.SZ", "000509.SZ", "000527.SZ", "000540.SZ", "000556.SZ", "000569.SZ", "000583.SZ",
		"000588.SZ", "000600.SZ", "600001.SH", "600002.SH", "600003.SH", "600007.SH"}
	for _, s := range excluded {
		if contains(poolC, s) {
			t.Fatalf("stock_pool@2026-11-03 含已退市票 %s（退市后不得伪造成交）", s)
		}
	}
}

// TestC1UniverseFailurePaths 是失败路径的三条硬判据（每条都能真红）：
//   - 引用不存在 ⇒ 协议登记 404 ref_not_found；
//   - 引用 hash 漂移 ⇒ 409 ref_hash_mismatch；
//   - 缺 listing 数据 ⇒ replay 409 universe_unavailable（不得默认放行、不占预算）；
//   - as_of 越界（owner 400）⇒ 503 universe_resolver_unavailable（fail-closed）。
func TestC1UniverseFailurePaths(t *testing.T) {
	fx := loadUniverseFixture(t)
	goodRef := research.ObjectRef{ID: fx.UniverseID, Version: fx.Version, ContentHash: fx.ContentHash}

	t.Run("ref_not_found", func(t *testing.T) {
		h := newC1Harness(t, fx, "ok", "")
		p := h.protocol(t, "ev44-c1-missing-ref", "2025-01-02",
			research.ObjectRef{ID: "no-such-universe", Version: fx.Version, ContentHash: fx.ContentHash})
		var out map[string]any
		postInto(t, h.server, "/api/research/protocols", p, http.StatusNotFound, &out)
		if !strings.Contains(mustJSON(t, out), "ref_not_found") {
			t.Fatalf("body = %v, want ref_not_found", out)
		}
		if len(h.sub.calls) != 0 {
			t.Fatalf("submitter calls = %d, want 0", len(h.sub.calls))
		}
	})

	t.Run("ref_hash_mismatch", func(t *testing.T) {
		h := newC1Harness(t, fx, "ok", h64("drift"))
		p := h.protocol(t, "ev44-c1-drift-ref", "2025-01-02", goodRef)
		var out map[string]any
		postInto(t, h.server, "/api/research/protocols", p, http.StatusConflict, &out)
		if !strings.Contains(mustJSON(t, out), "ref_hash_mismatch") {
			t.Fatalf("body = %v, want ref_hash_mismatch", out)
		}
	})

	t.Run("missing_listing_data", func(t *testing.T) {
		h := newC1Harness(t, fx, "missing_listing", "")
		p := h.protocol(t, "ev44-c1-no-listing", "2025-01-02", goodRef)
		h.registerProtocol(t, p, http.StatusCreated)
		var out map[string]any
		postInto(t, h.server, "/api/research/protocols/"+p.ProtocolID+"/v1/replay",
			map[string]string{"idempotency_key": "k1", "definition_hash": e2eDefinitionHash}, http.StatusConflict, &out)
		if !strings.Contains(mustJSON(t, out), "universe_unavailable") {
			t.Fatalf("body = %v, want universe_unavailable（缺 listing 不得默认放行）", out)
		}
		if len(h.sub.calls) != 0 {
			t.Fatalf("submitter calls = %d, want 0", len(h.sub.calls))
		}
		if n, _ := h.store.CountAttempts(context.Background(), p.ContentHash); n != 0 {
			t.Fatalf("attempt count = %d, want 0（提交前失败不占预算）", n)
		}
	})

	t.Run("as_of_out_of_range", func(t *testing.T) {
		h := newC1Harness(t, fx, "ok", "")
		// start_date 早于夹具 effective_start ⇒ owner 400 ⇒ fail-closed。
		p := h.protocol(t, "ev44-c1-asof-range", "2024-12-31", goodRef)
		h.registerProtocol(t, p, http.StatusCreated)
		var out map[string]any
		postInto(t, h.server, "/api/research/protocols/"+p.ProtocolID+"/v1/replay",
			map[string]string{"idempotency_key": "k1", "definition_hash": e2eDefinitionHash}, http.StatusServiceUnavailable, &out)
		if !strings.Contains(mustJSON(t, out), "universe_resolver_unavailable") {
			t.Fatalf("body = %v, want universe_resolver_unavailable", out)
		}
		if len(h.sub.calls) != 0 {
			t.Fatalf("submitter calls = %d, want 0", len(h.sub.calls))
		}
		if n, _ := h.store.CountAttempts(context.Background(), p.ContentHash); n != 0 {
			t.Fatalf("attempt count = %d, want 0", n)
		}
	})
}
