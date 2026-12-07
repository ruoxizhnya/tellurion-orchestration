// Package researche2e 是 V3 M0-01 的**跨面 e2e 骨架**（设计 §9.2 步骤 1–5）。
//
// 它不用真库、不连 core：owner 侧用 httptest 夹具（data 的 UniverseSpec 读回、
// analytics 的 LabelSpec 读回），父作业提交与逐折成交数用桩，OOS 证据用内存账本。
// 因此它跑在任何机器上都是「无 skip 的真绿」——骨架证明的是**接缝**：协议登记 →
// replay → OOS 证据 → 三态结论 → 重试计数 → 预算闸，每一步的坐标都真的连起来。
//
// 真实联调（真 core WFA / 真 data PIT / 真 analytics 指标口径）**不在本骨架**，
// 是 M0 收口后的后续项；缺依赖时必须落 `environment_failed`，不得把骨架当已联调。
package researche2e

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"tellurion-orchestration/internal/httpapi"
	"tellurion-orchestration/internal/plan"
	"tellurion-orchestration/internal/queue"
	"tellurion-orchestration/internal/research"
)

// ---- 夹具：身份工具 ----

func h64(parts ...string) string {
	sum := sha256.Sum256([]byte(strings.Join(parts, "|")))
	return hex.EncodeToString(sum[:])
}

// ownerSrv 是 data / analytics 形态的只读身份端点（设计 §7.2 / §7.3）。
// 身份键按真实 owner wire 走：data 回 `universe_id`、analytics 回 `label_id`；
// universes 形态额外服务研究解析端点 `POST .../{id}/{version}/resolve`。
func ownerSrv(t *testing.T, kind, id, version, hash string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.Contains(r.URL.Path, "/research/"+kind+"/") {
			http.NotFound(w, r)
			return
		}
		parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
		isResolve := parts[len(parts)-1] == "resolve"
		gotID, gotVersion := parts[len(parts)-2], parts[len(parts)-1]
		if isResolve {
			gotID, gotVersion = parts[len(parts)-3], parts[len(parts)-2]
		}
		if r.Method == http.MethodPost && isResolve {
			if gotID != id {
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
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"universe_id":%q,"version":%q,"content_hash":%q,"as_of":%q,
				"pit_assertion":"not_asserted","pit_eligible":false,
				"registration_mode":"retrospective_replay","evidence_eligibility":"research_only",
				"status":"ok","symbols":["600000.SH","000001.SZ"],"unavailable_count":0}`,
				id, version, hash, body.AsOf)
			return
		}
		if gotID != id || gotVersion != version {
			http.NotFound(w, r)
			return
		}
		idKey := "label_id"
		if kind == "universes" {
			idKey = "universe_id"
		}
		_ = json.NewEncoder(w).Encode(map[string]string{idKey: id, "version": version, "content_hash": hash})
	}))
	t.Cleanup(srv.Close)
	return srv
}

type calendar struct{ days []time.Time }
type wfSubmitter struct {
	calls []json.RawMessage
	n     int
}

type tradeCount struct{ n int }

func (c calendar) TradingDays(context.Context, string, string) ([]time.Time, error) {
	return c.days, nil
}
func (s *wfSubmitter) SubmitWalkForward(_ context.Context, _ string, base json.RawMessage, _ plan.WindowConfig, _ []time.Time) (*queue.ParentRecord, bool, error) {
	s.calls = append(s.calls, append(json.RawMessage(nil), base...))
	s.n++
	return &queue.ParentRecord{
		ID: fmt.Sprintf("wf-parent-%d", s.n), Kind: queue.ParentWalkForward,
		OOSStatus: "locked", OOSValid: true,
	}, true, nil
}
func (c tradeCount) TradeCount(context.Context, string) (*int, error) {
	n := c.n
	return &n, nil
}

type testAuth struct{ sub string }

func (a testAuth) Authorize(*http.Request) (string, error) { return a.sub, nil }

// ---- 流程 ----

// TestE2EProtocolFlow 是设计 §9.2 步骤 1–5 的骨架版：
// 登记 spec → 登记 protocol（owner refs 对拍）→ replay 得 trial/parent →
// OOS 证据落既有账本 → 三态结论 → 重试新 attempt → 预算 +1 → 旧 attempt 保留。
// e2eDefinitionHash 是 T6 起 replay 必填的策略定义身份（64 位小写 hex）。
const e2eDefinitionHash = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

func TestE2EProtocolFlow(t *testing.T) {
	ctx := context.Background()
	universeHash, labelHash := h64("universe"), h64("label")
	universeSrv := ownerSrv(t, "universes", "ev44-universe", "v1", universeHash)
	labelSrv := ownerSrv(t, "labels", "rule-wf-eval", "v1", labelHash)
	resolver, err := research.NewOwnerResolver(research.OwnerHTTPOptions{
		UniverseBaseURL: universeSrv.URL, LabelBaseURL: labelSrv.URL,
	})
	if err != nil {
		t.Fatalf("resolver: %v", err)
	}

	trades := tradeCount{n: 12}
	store := research.NewMemoryStore()
	sub := &wfSubmitter{}
	server := httpapi.New(queue.NewMemory(),
		httpapi.WithResearch(store, resolver, calendar{days: []time.Time{time.Date(2025, 1, 2, 0, 0, 0, 0, time.UTC)}}),
		httpapi.WithResearchSubmitter(sub),
		httpapi.WithResearchUniverseMembers(resolver),
		httpapi.WithResearchTrades(trades),
		httpapi.WithEvidence(queue.NewMemoryEvidence(queue.NewMemory())),
		httpapi.WithAuthorizer(testAuth{sub: "svc-e2e"}),
	)

	// 1) 登记 ResearchSpec（客户端离线算 hash，服务端重算比对）。
	spec := research.ResearchSpec{
		ResearchID: "ev44-e2e", Version: "v1", Owner: "research-desk",
		InvestmentQuestion: "动量是否仍有超额？", EconomicHypothesis: "调整滞后",
		CounterHypotheses: []string{"流动性溢价"},
		AssetScope:        []string{"a_share"}, AccountScope: "paper", Benchmark: "hs300",
		PredictionHorizonDays: 10, HoldingHorizonDays: 10,
		CapacityBudget: 1_000_000, RiskBudget: 0.1, ForbiddenScope: []string{},
		DataRights: "internal", DecisionRights: "head", ApprovalPolicy: "two-eyes",
		RegistrationMode:    research.RegistrationRetrospectiveReplay,
		EvidenceEligibility: research.EligibilityResearchOnly,
	}
	spec.ContentHash = research.ResearchSpecHash(spec)
	post(t, server, "/api/research/specs", spec, http.StatusCreated)

	// 2) 登记协议（wfa_plan 四个正整数为冻结值；隔离带合计 ≥1）。
	proto := research.ResearchProtocol{
		ProtocolID: "ev44-e2e-01", Version: "v1",
		ResearchRef:  research.ObjectRef{ID: spec.ResearchID, Version: spec.Version, ContentHash: spec.ContentHash},
		SnapshotRef:  research.SnapshotRef{DatasetIdentity: h64("snapshot"), Source: "market.read_bars_as_of"},
		UniverseRef:  research.ObjectRef{ID: "ev44-universe", Version: "v1", ContentHash: universeHash},
		LabelRef:     research.ObjectRef{ID: "rule-wf-eval", Version: "v1", ContentHash: labelHash},
		BaseRunSpec:  research.BaseRunSpec{Strategy: "momentum", StrategyParams: map[string]research.Scalar{}, StartDate: "2025-01-02", EndDate: "2026-11-13", InitialCapital: 1000000, CommissionRate: 0.0003, SlippageRate: 0.001, FillTiming: research.FillTimingNextOpen, Seed: 7},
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
	proto.FrozenAt = "2026-12-06T09:00:00Z"
	proto.ContentHash = research.ResearchProtocolHash(proto)
	post(t, server, "/api/research/protocols", proto, http.StatusCreated)

	// 3) replay：202 + trial_id / parent_job_id。
	var replay struct {
		TrialID     string `json:"trial_id"`
		Attempt     int    `json:"attempt"`
		ParentJobID string `json:"parent_job_id"`
	}
	postInto(t, server, "/api/research/protocols/ev44-e2e-01/v1/replay",
		map[string]string{"idempotency_key": "e2e-1", "definition_hash": e2eDefinitionHash}, http.StatusCreated+http.StatusAccepted-http.StatusCreated, &replay)
	if replay.TrialID == "" || replay.ParentJobID == "" {
		t.Fatalf("replay = %+v", replay)
	}
	// C1：下发的 base 带真实 owner 解析出的票池（走 HTTPResolver 的 resolve 腿）。
	if len(sub.calls) != 1 {
		t.Fatalf("submit calls = %d, want 1", len(sub.calls))
	}
	var submittedBase map[string]json.RawMessage
	if err := json.Unmarshal(sub.calls[0], &submittedBase); err != nil {
		t.Fatalf("submitted base is not an object: %v (%s)", err, sub.calls[0])
	}
	if string(submittedBase["stock_pool"]) != `["600000.SH","000001.SZ"]` {
		t.Fatalf("submitted stock_pool = %s, want owner-resolved members", submittedBase["stock_pool"])
	}

	// 4) OOS 证据落既有账本（不建第二证据账），结论按 core 指标 + 逐折成交数映射。
	runID := "wf-run-1"
	payload := fmt.Sprintf(`{"candidate_run_id":%q,"candidate_version_hash":%q,"basis":"out_of_sample","report_ref":"core://wf/%s","report_hash":%q,"completed":true,"passed":true,"windows":3,"isolation_gap_days":4,"train_days":90,"test_days":90,"step_days":90}`,
		runID, h64("version"), replay.ParentJobID, h64("report"))
	svc := research.New(store, research.Options{
		Submitter: &wfSubmitter{}, Calendar: calendar{}, Trades: trades,
		Evidence: newEvidence(runID, payload),
		Parents:  parentLookup(replay.ParentJobID),
	})
	// replay 行已由提交路径落库（trial/attempt/parent 坐标）；这里按该次 WFA 的
	// 子 run id 读取 OOS 证据（run_id 由读面传入，不伪造 trial 行上的身份）。
	conc, err := svc.Conclusion(ctx, replay.TrialID, runID)
	if err != nil {
		t.Fatalf("conclusion: %v", err)
	}
	if conc.Status != research.StatusPassed {
		t.Fatalf("conclusion = %s/%s, want passed（锁齐 + 成交>0 + overall_pass=true）", conc.Status, conc.Reason)
	}

	// 5) 重试 = 新 attempt，旧 attempt 保留，预算按 attempt +1。
	postInto(t, server, "/api/research/protocols/ev44-e2e-01/v1/replay",
		map[string]string{"idempotency_key": "e2e-2", "definition_hash": e2eDefinitionHash, "trial_id": replay.TrialID},
		http.StatusAccepted, &replay)
	if replay.Attempt != 2 {
		t.Fatalf("retry attempt = %d, want 2", replay.Attempt)
	}
	attempts, err := store.GetTrial(ctx, replay.TrialID)
	if err != nil || len(attempts) != 2 {
		t.Fatalf("attempts = %d / %v, want 2（旧 attempt 不得被覆盖）", len(attempts), err)
	}
	if n, _ := store.CountAttempts(ctx, proto.ContentHash); n != 2 {
		t.Fatalf("attempt count = %d, want 2（预算按 attempt 计）", n)
	}
}

// ---- 最小桩 ----

type evidenceStub struct{ runID, payload string }

func newEvidence(runID, payload string) evidenceStub {
	return evidenceStub{runID: runID, payload: payload}
}

func (e evidenceStub) SaveEvidence(_ context.Context, rec *queue.EvidenceRecord) (*queue.EvidenceRecord, error) {
	return rec, nil
}
func (e evidenceStub) ListEvidence(_ context.Context, runID string) ([]*queue.EvidenceRecord, error) {
	if runID != e.runID {
		return nil, nil
	}
	return []*queue.EvidenceRecord{{Kind: queue.EvidenceKindOOS, RunID: runID, Payload: json.RawMessage(e.payload)}}, nil
}
func (e evidenceStub) ListEvidenceBySubject(context.Context, string, string) ([]*queue.EvidenceRecord, error) {
	return nil, nil
}
func (e evidenceStub) SaveAttempt(_ context.Context, rec *queue.EvidenceAttempt) (*queue.EvidenceAttempt, error) {
	return rec, nil
}
func (e evidenceStub) ListAttempts(context.Context, string) ([]*queue.EvidenceAttempt, error) {
	return nil, nil
}

type parentsStub struct{ id string }

func parentLookup(id string) parentsStub { return parentsStub{id: id} }

func (p parentsStub) GetParent(_ context.Context, id string) (*queue.ParentRecord, error) {
	if id != p.id {
		return nil, errors.New("unknown parent")
	}
	return &queue.ParentRecord{ID: id, OOSStatus: "locked", OOSValid: true}, nil
}

// ---- HTTP 帮手（直接打 handler，不起 socket）----

func post(t *testing.T, s *httpapi.Server, path string, body any, want int) {
	t.Helper()
	var dst any
	postInto(t, s, path, body, want, &dst)
}

func postInto(t *testing.T, s *httpapi.Server, path string, body any, want int, dst any) {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(string(raw)))
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, req)
	if rec.Code != want {
		t.Fatalf("%s = %d (%s), want %d", path, rec.Code, rec.Body.String(), want)
	}
	if dst != nil && rec.Body.Len() > 0 {
		if err := json.Unmarshal(rec.Body.Bytes(), dst); err != nil {
			t.Fatalf("decode %s: %v (%s)", path, err, rec.Body.String())
		}
	}
}

func scalarOf(v float64) research.Scalar {
	s, _ := research.NewNumberScalar(v)
	return s
}
