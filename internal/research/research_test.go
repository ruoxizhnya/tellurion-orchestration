package research

// M0-01 判据（设计 §9.1 的 orchestration 行）：
//   - TestProtocolFrozen / TestProtocolHashMismatch
//   - TestReplayIdempotent / TestTrialRetryCounts / TestReplayUsesFrozenPlan
//   - TestTrialBudgetExhausted / TestOOSEvidenceNotDuplicated
//   - TestLegacyUnfrozenCannotBePromoted / TestConclusionMapping
//
// 另有 canonical 黄金向量（TestHashGolden）作为「契约 research 包发布后改用契约类型」
// 的对拍锚点：换实现时这两组固定 hash 必须逐字节不变。

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"tellurion-orchestration/internal/plan"
	"tellurion-orchestration/internal/queue"
)

func intPtr(v int) *int { return &v }

var fixedNow = time.Date(2026, 12, 6, 9, 0, 0, 0, time.UTC)

// testDefinitionHash 是 T6 请求侧必填的合法定义身份（64 位小写 hex）。
const testDefinitionHash = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

// fixtureSpec 构造一份通过校验的 ResearchSpec（hash 由实现算出，测试只比较稳定性）。
func fixtureSpec(t *testing.T) ResearchSpec {
	t.Helper()
	s := ResearchSpec{
		ResearchID:            "ev44-momentum",
		Version:               V1,
		Owner:                 "research-desk",
		InvestmentQuestion:    "动量在小盘股上是否仍有超额？",
		EconomicHypothesis:    "关注度不足导致价格调整滞后",
		CounterHypotheses:     []string{"流动性溢价伪装成动量", "微观结构噪声"},
		AssetScope:            []string{"a_share"},
		AccountScope:          "paper-default",
		Benchmark:             "hs300",
		PredictionHorizonDays: 10,
		HoldingHorizonDays:    10,
		CapacityBudget:        10_000_000,
		RiskBudget:            0.15,
		ForbiddenScope:        []string{"st"},
		DataRights:            "research-only, internal",
		DecisionRights:        "head-of-research",
		ApprovalPolicy:        "two-eyes",
		RegistrationMode:      RegistrationRetrospectiveReplay,
		EvidenceEligibility:   EligibilityResearchOnly,
	}
	s.ContentHash = ResearchSpecHash(s)
	return s
}

// fixtureProtocol 构造一份通过校验的协议（引用 fixtureSpec 与 owner refs）。
func fixtureProtocol(t *testing.T, spec ResearchSpec) ResearchProtocol {
	t.Helper()
	p := ResearchProtocol{
		ProtocolID: "m0-replay-01",
		Version:    V1,
		ResearchRef: ObjectRef{
			ID: spec.ResearchID, Version: spec.Version, ContentHash: spec.ContentHash,
		},
		SnapshotRef: SnapshotRef{
			DatasetIdentity: strings.Repeat("a", 64),
			Source:          "market.read_bars_as_of",
		},
		UniverseRef:  ObjectRef{ID: "ev44-universe", Version: V1, ContentHash: strings.Repeat("b", 64)},
		LabelRef:     ObjectRef{ID: "rule-wf-eval", Version: V1, ContentHash: strings.Repeat("c", 64)},
		BaseRunSpec:  BaseRunSpec{Strategy: "momentum", StrategyParams: map[string]Scalar{"lookback_days": numberScalar(t, 10)}, StartDate: "2025-01-02", EndDate: "2026-11-13", InitialCapital: 1000000, CommissionRate: 0.0003, SlippageRate: 0.001, FillTiming: FillTimingNextOpen, Seed: 7},
		WFAPlan:      WalkForwardPlan{TrainDays: 90, TestDays: 90, StepDays: 90, MinTrainDays: 45},
		PurgeEmbargo: PurgeEmbargo{PurgeDays: 2, EmbargoDays: 2},
		ParameterSpace: map[string]Scalar{
			"lookback_days": numberScalar(t, 10),
			"top_n":         numberScalar(t, 5),
		},
		TrialBudget:               TrialBudget{MaxTrials: 3, CountingRule: CountingRuleAttempts},
		PrimaryMetric:             "avg_test_sharpe",
		SecondaryMetrics:          []string{"avg_degradation", "avg_test_return"},
		RiskConstraints:           "max drawdown 20%",
		CostModelRef:              "fees.a-share/v1",
		ExecutionAssumptions:      "next_open, t+1",
		RandomSeeds:               []int64{7, 42},
		StoppingRules:             []string{"budget exhausted", "degradation > 50%"},
		PassFailInconclusiveRules: "见设计 §6.1",
		RegistrationMode:          RegistrationRetrospectiveReplay,
		EvidenceEligibility:       EligibilityResearchOnly,
	}
	p.FrozenAt = "2026-12-06T09:00:00Z"
	p.ContentHash = ResearchProtocolHash(p)
	return p
}

// ---- canonical / hash ----

func TestHashGolden(t *testing.T) {
	spec := fixtureSpec(t)
	if got := ResearchSpecHash(spec); got != spec.ContentHash {
		t.Fatalf("spec hash = %s", got)
	}
	proto := fixtureProtocol(t, spec)
	if got := ResearchProtocolHash(proto); got != proto.ContentHash {
		t.Fatalf("protocol hash = %s", got)
	}
	// 黄金向量：契约 research 包发布后必须与这里的字面量逐字节一致。
	const wantSpecHash = "b224cb113d9de7763d9fdb12942676b749fa227ef9d731696b9af73fd620c757"
	const wantProtocolHash = "2b03fda1e6aae2606f35a2e54075f30bf9da71e95664b38280d9eacf9926284a"
	if spec.ContentHash != wantSpecHash {
		t.Fatalf("research spec golden drifted: %s != %s", spec.ContentHash, wantSpecHash)
	}
	if proto.ContentHash != wantProtocolHash {
		t.Fatalf("research protocol golden drifted: %s != %s", proto.ContentHash, wantProtocolHash)
	}
}

func TestHashStableAcrossSortedArrayInput(t *testing.T) {
	// 同一语义、不同输入顺序 ⇒ 同一 hash（canonical 对指定数组排序）。
	a := fixtureSpec(t)
	a.CounterHypotheses = []string{"z-first", "a-second"}
	a.ContentHash = ResearchSpecHash(a)
	b := a
	b.CounterHypotheses = []string{"a-second", "z-first"}
	if got := ResearchSpecHash(b); got != a.ContentHash {
		t.Fatalf("sorted-array hash mismatch: %s != %s", got, a.ContentHash)
	}
}

func TestHashMismatchRejected(t *testing.T) {
	spec := fixtureSpec(t)
	spec.Owner = "someone-else" // 字节改了但 hash 没改
	if err := VerifySpecHash(spec); !errors.Is(err, ErrHashMismatch) {
		t.Fatalf("VerifySpecHash = %v, want ErrHashMismatch", err)
	}
	proto := fixtureProtocol(t, spec)
	proto.TrialBudget.MaxTrials = 4
	if err := VerifyProtocolHash(proto); !errors.Is(err, ErrHashMismatch) {
		t.Fatalf("VerifyProtocolHash = %v, want ErrHashMismatch", err)
	}
}

func TestSpecValidationRejects(t *testing.T) {
	base := fixtureSpec(t)
	cases := []struct {
		name string
		mut  func(*ResearchSpec)
	}{
		{"bad_id", func(s *ResearchSpec) { s.ResearchID = "Bad ID" }},
		{"bad_version", func(s *ResearchSpec) { s.Version = "v2" }},
		{"no_counter_hypothesis", func(s *ResearchSpec) { s.CounterHypotheses = nil }},
		{"empty_asset_scope", func(s *ResearchSpec) { s.AssetScope = []string{" "} }},
		{"negative_budget", func(s *ResearchSpec) { s.CapacityBudget = -1 }},
		{"mode_not_retrospective", func(s *ResearchSpec) { s.RegistrationMode = "pre_registered" }},
		{"eligibility_not_research", func(s *ResearchSpec) { s.EvidenceEligibility = "champion_candidate" }},
		{"bad_hash_shape", func(s *ResearchSpec) { s.ContentHash = "abc" }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := base
			c.mut(&s)
			if err := ValidateSpec(s); err == nil {
				t.Fatalf("Validate accepted invalid spec")
			}
		})
	}
}

func TestProtocolValidationRejects(t *testing.T) {
	spec := fixtureSpec(t)
	base := fixtureProtocol(t, spec)
	cases := []struct {
		name string
		mut  func(*ResearchProtocol)
	}{
		{"zero_gap", func(p *ResearchProtocol) { p.PurgeEmbargo = PurgeEmbargo{} }},
		{"negative_gap", func(p *ResearchProtocol) { p.PurgeEmbargo.PurgeDays = -1 }},
		{"empty_parameter_space", func(p *ResearchProtocol) { p.ParameterSpace = nil }},

		{"empty_baseline", func(p *ResearchProtocol) { b := ""; p.BaselineRef = &b }},
		{"scientific_notation", func(p *ResearchProtocol) {
			var sci Scalar
			_ = json.Unmarshal([]byte(`1e1`), &sci)
			p.ParameterSpace["lookback_days"] = sci
		}},
		{"bad_wfa_plan", func(p *ResearchProtocol) { p.WFAPlan.TrainDays = 0 }},
		{"missing_snapshot_hash", func(p *ResearchProtocol) { p.SnapshotRef.DatasetIdentity = "" }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			p := base
			c.mut(&p)
			if err := ValidateProtocol(p); err == nil {
				t.Fatalf("Validate accepted invalid protocol")
			}
		})
	}
}

// ---- conclusion mapping ----

func TestConclusionMapping(t *testing.T) {
	trades := func(n int) *int { return &n }
	locked := OOSReport{Status: "locked", Valid: true, Completed: true, Passed: true,
		Windows: 3, IsolationGapDays: 4, TrainDays: 90, TestDays: 90, StepDays: 90, Trades: trades(5)}

	cases := []struct {
		name       string
		mut        func(*OOSReport)
		wantStatus string
		wantReason string
	}{
		{"passed", func(r *OOSReport) {}, StatusPassed, "overall_pass"},
		{"failed_is_kept", func(r *OOSReport) { r.Passed = false }, StatusFailed, "overall_pass_false"},
		{"unlocked_is_inconclusive", func(r *OOSReport) { r.Status = "unlocked" }, StatusInconclusive, "window_lock_incomplete"},
		{"invalid_lock_is_inconclusive", func(r *OOSReport) { r.Valid = false }, StatusInconclusive, "window_lock_incomplete"},
		{"incomplete_report_is_inconclusive", func(r *OOSReport) { r.Completed = false }, StatusInconclusive, "oos_report_incomplete"},
		{"zero_gap_is_undecidable", func(r *OOSReport) { r.IsolationGapDays = 0 }, StatusInconclusive, "oos_window_undecidable"},
		{"no_trades_is_inconclusive", func(r *OOSReport) { r.Trades = trades(0) }, StatusInconclusive, "no_out_of_sample_trades"},
		{"unknown_trades_is_inconclusive", func(r *OOSReport) { r.Trades = nil }, StatusInconclusive, "trade_count_unavailable"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := locked
			c.mut(&r)
			status, reason := ClassifyOOS(r)
			if status != c.wantStatus || reason != c.wantReason {
				t.Fatalf("classify = %s/%s, want %s/%s", status, reason, c.wantStatus, c.wantReason)
			}
		})
	}
	if status, _ := EnvironmentConclusion("core unreachable"); status != StatusEnvironmentFailed {
		t.Fatalf("environment = %s", status)
	}
	if status, _ := UncoveredConclusion(""); status != StatusUncovered {
		t.Fatalf("uncovered = %s", status)
	}
}

func TestLegacyUnfrozenCannotBePromoted(t *testing.T) {
	// 旧探索/旧报告：没有 registration 身份 ⇒ 永不可晋级。
	if err := CheckPromotionEligibility("", ""); !errors.Is(err, ErrLegacyUnfrozen) {
		t.Fatalf("legacy = %v, want ErrLegacyUnfrozen", err)
	}
	// M0 的 retrospective_replay 即使 passed 也不是预注册。
	if err := CheckPromotionEligibility(string(RegistrationRetrospectiveReplay), string(EligibilityResearchOnly)); !errors.Is(err, ErrLegacyUnfrozen) {
		t.Fatalf("retrospective = %v, want ErrLegacyUnfrozen", err)
	}
	// research_only 本身就不具备 champion 资格。
	if err := CheckPromotionEligibility("pre_registered", string(EligibilityResearchOnly)); !errors.Is(err, ErrLegacyUnfrozen) {
		t.Fatalf("research_only = %v, want ErrLegacyUnfrozen", err)
	}
}

// ---- replay：幂等 / 计数 / 冻结来源 ----

type submitCall struct {
	key  string
	base []byte
	cfg  plan.WindowConfig
	days []time.Time
}

type fakeSubmitter struct {
	calls  []submitCall
	fail   error
	nextID int
}

func (f *fakeSubmitter) SubmitWalkForward(_ context.Context, key string, base json.RawMessage, cfg plan.WindowConfig, days []time.Time) (*queue.ParentRecord, bool, error) {
	f.calls = append(f.calls, submitCall{key: key, base: append([]byte(nil), base...), cfg: cfg, days: days})
	if f.fail != nil {
		return nil, false, f.fail
	}
	f.nextID++
	return &queue.ParentRecord{ID: "parent-" + string(rune('a'+f.nextID-1)), Kind: queue.ParentWalkForward, OOSStatus: "locked", OOSValid: true}, true, nil
}

type fakeCalendar struct {
	days []time.Time
	err  error
}

func (c fakeCalendar) TradingDays(context.Context, string, string) ([]time.Time, error) {
	return c.days, c.err
}

// fakeUniverseMembers 是 C1 成员解析门的桩：记录 ref / as_of，返回预置视图。
type fakeUniverseMembers struct {
	res     *UniverseResolution
	err     error
	calls   int
	gotRef  ObjectRef
	gotAsOf string
}

func (f *fakeUniverseMembers) ResolveMembers(_ context.Context, ref ObjectRef, asOf string) (*UniverseResolution, error) {
	f.calls++
	f.gotRef, f.gotAsOf = ref, asOf
	if f.err != nil {
		return nil, f.err
	}
	return f.res, nil
}

// fixtureResolution 是与 fixtureProtocol 的 UniverseRef 坐标一致的研究档解析：
// 四个旗标全部研究口径、status=ok、成员非空（C1 第 3 条的正样本）。
func fixtureResolution(proto ResearchProtocol) *UniverseResolution {
	return &UniverseResolution{
		UniverseID:          proto.UniverseRef.ID,
		Version:             proto.UniverseRef.Version,
		ContentHash:         proto.UniverseRef.ContentHash,
		AsOf:                proto.BaseRunSpec.StartDate,
		PITAssertion:        PITNotAsserted,
		PITEligible:         false,
		RegistrationMode:    string(RegistrationRetrospectiveReplay),
		EvidenceEligibility: string(EligibilityResearchOnly),
		Status:              resolutionStatusOK,
		Symbols:             []string{"600000.SH", "000001.SZ", "300750.SZ"},
	}
}

type fakeTrades struct {
	n   *int
	err error
}

func (f fakeTrades) TradeCount(context.Context, string) (*int, error) { return f.n, f.err }

type fakeParents struct{ rec *queue.ParentRecord }

func (p fakeParents) GetParent(context.Context, string) (*queue.ParentRecord, error) {
	return p.rec, nil
}

// fakeEvidence 是结论读取的桩：只提供读面，写面计数（断言 trial 不是第二证据账）。
type fakeEvidence struct {
	rows  map[string][]*queue.EvidenceRecord
	saves int
	fail  error
}

func (f *fakeEvidence) SaveEvidence(_ context.Context, rec *queue.EvidenceRecord) (*queue.EvidenceRecord, error) {
	f.saves++
	return rec, nil
}

func (f *fakeEvidence) ListEvidence(_ context.Context, runID string) ([]*queue.EvidenceRecord, error) {
	if f.fail != nil {
		return nil, f.fail
	}
	return f.rows[runID], nil
}

func (f *fakeEvidence) ListEvidenceBySubject(context.Context, string, string) ([]*queue.EvidenceRecord, error) {
	return nil, nil
}

func (f *fakeEvidence) SaveAttempt(_ context.Context, rec *queue.EvidenceAttempt) (*queue.EvidenceAttempt, error) {
	return rec, nil
}

func (f *fakeEvidence) ListAttempts(context.Context, string) ([]*queue.EvidenceAttempt, error) {
	return nil, nil
}

type replayHarness struct {
	svc      *Service
	store    *MemoryStore
	submit   *fakeSubmitter
	evidence *fakeEvidence
	members  *fakeUniverseMembers
	spec     ResearchSpec
	proto    ResearchProtocol
}

func newReplayHarness(t *testing.T, maxTrials int, days []time.Time) *replayHarness {
	t.Helper()
	return newReplayHarnessWith(t, maxTrials, days, nil)
}

// newReplayHarnessWith 允许测试改装配项（如把 UniverseMembers 置 nil / 换坏视图）。
func newReplayHarnessWith(t *testing.T, maxTrials int, days []time.Time, tune func(*Options)) *replayHarness {
	t.Helper()
	spec := fixtureSpec(t)
	proto := fixtureProtocol(t, spec)
	proto.TrialBudget.MaxTrials = maxTrials
	proto.ContentHash = ResearchProtocolHash(proto)
	if err := VerifyProtocolHash(proto); err != nil {
		t.Fatalf("fixture protocol hash: %v", err)
	}
	store := NewMemoryStore()
	if _, err := store.SaveSpec(context.Background(), StoredSpec{
		ResearchID: spec.ResearchID, Version: spec.Version, ContentHash: spec.ContentHash,
		Canonical: string(ResearchSpecCanonical(spec)), Spec: spec, CreatedAt: fixedNow,
	}); err != nil {
		t.Fatalf("save spec: %v", err)
	}
	if _, err := store.SaveProtocol(context.Background(), StoredProtocol{
		ProtocolID: proto.ProtocolID, Version: proto.Version, ContentHash: proto.ContentHash,
		Canonical: string(ResearchProtocolCanonical(proto)), Protocol: proto, FrozenAt: fixedNow,
	}); err != nil {
		t.Fatalf("save protocol: %v", err)
	}
	submit := &fakeSubmitter{}
	ev := &fakeEvidence{rows: make(map[string][]*queue.EvidenceRecord)}
	members := &fakeUniverseMembers{res: fixtureResolution(proto)}
	opts := Options{
		Now:             func() time.Time { return fixedNow },
		NewTrialID:      func() string { return strings.Repeat("0", 32) },
		Submitter:       submit,
		Calendar:        fakeCalendar{days: days},
		Parents:         fakeParents{rec: &queue.ParentRecord{ID: "parent-a", OOSStatus: "locked", OOSValid: true}},
		Evidence:        ev,
		Trades:          fakeTrades{n: intPtr(5)},
		UniverseMembers: members,
	}
	if tune != nil {
		tune(&opts)
	}
	svc := New(store, opts)
	return &replayHarness{svc: svc, store: store, submit: submit, evidence: ev, members: members, spec: spec, proto: proto}
}

func TestReplayIdempotent(t *testing.T) {
	h := newReplayHarness(t, 3, nil)
	req := ReplayRequest{ProtocolID: "m0-replay-01", Version: V1, DefinitionHash: testDefinitionHash, IdempotencyKey: "replay-1"}
	first, err := h.svc.Replay(context.Background(), req)
	if err != nil {
		t.Fatalf("first replay: %v", err)
	}
	second, err := h.svc.Replay(context.Background(), req)
	if err != nil {
		t.Fatalf("second replay: %v", err)
	}
	if !second.Replayed || second.Trial.TrialID != first.Trial.TrialID || second.Trial.Attempt != first.Trial.Attempt {
		t.Fatalf("second replay = %+v, want same trial/attempt + Replayed", second)
	}
	if len(h.submit.calls) != 1 {
		t.Fatalf("submit calls = %d, want 1（幂等重放不得再排一次）", len(h.submit.calls))
	}
	count, err := h.store.CountAttempts(context.Background(), h.proto.ContentHash)
	if err != nil || count != 1 {
		t.Fatalf("attempt count = %d / %v, want 1", count, err)
	}
}

func TestTrialRetryCounts(t *testing.T) {
	h := newReplayHarness(t, 3, nil)
	first, err := h.svc.Replay(context.Background(), ReplayRequest{
		ProtocolID: "m0-replay-01", Version: V1, DefinitionHash: testDefinitionHash, IdempotencyKey: "replay-1",
	})
	if err != nil {
		t.Fatalf("first replay: %v", err)
	}
	retry, err := h.svc.Replay(context.Background(), ReplayRequest{
		ProtocolID: "m0-replay-01", Version: V1, DefinitionHash: testDefinitionHash, IdempotencyKey: "replay-1-retry",
		TrialID: first.Trial.TrialID,
	})
	if err != nil {
		t.Fatalf("retry: %v", err)
	}
	if retry.Trial.Attempt != 2 || retry.Trial.TrialID != first.Trial.TrialID {
		t.Fatalf("retry = %s#%d, want same trial attempt 2", retry.Trial.TrialID, retry.Trial.Attempt)
	}
	rows, err := h.store.ListTrials(context.Background(), h.proto.ContentHash)
	if err != nil {
		t.Fatalf("list trials: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("trial rows = %d, want 2（旧 attempt 必须保留）", len(rows))
	}
	if rows[0].Attempt != 1 || rows[1].Attempt != 2 {
		t.Fatalf("attempts = %d,%d, want 1,2", rows[0].Attempt, rows[1].Attempt)
	}
	count, _ := h.store.CountAttempts(context.Background(), h.proto.ContentHash)
	if count != 2 {
		t.Fatalf("attempt count = %d, want 2（重试 = 新 attempt，预算按 attempt 计）", count)
	}
}

func TestTrialBudgetExhausted(t *testing.T) {
	h := newReplayHarness(t, 1, nil)
	if _, err := h.svc.Replay(context.Background(), ReplayRequest{
		ProtocolID: "m0-replay-01", Version: V1, DefinitionHash: testDefinitionHash, IdempotencyKey: "replay-1",
	}); err != nil {
		t.Fatalf("first replay: %v", err)
	}
	_, err := h.svc.Replay(context.Background(), ReplayRequest{
		ProtocolID: "m0-replay-01", Version: V1, DefinitionHash: testDefinitionHash, IdempotencyKey: "replay-2",
	})
	if !errors.Is(err, ErrTrialBudgetExhausted) {
		t.Fatalf("second trial = %v, want ErrTrialBudgetExhausted", err)
	}
	// 重试也占预算（设计 §5.2：重试 = 新 attempt，attempt 计数）。max_trials=1 ⇒
	// 第二次尝试（无论新 trial 还是重试）都超预算。
	if _, err := h.svc.Replay(context.Background(), ReplayRequest{
		ProtocolID: "m0-replay-01", Version: V1, DefinitionHash: testDefinitionHash, IdempotencyKey: "replay-3",
		TrialID: strings.Repeat("0", 32),
	}); !errors.Is(err, ErrTrialBudgetExhausted) {
		t.Fatalf("retry at budget = %v, want ErrTrialBudgetExhausted（重试也占预算）", err)
	}
}

func TestReplayUsesFrozenPlan(t *testing.T) {
	days := []time.Time{time.Date(2025, 1, 2, 0, 0, 0, 0, time.UTC)}
	h := newReplayHarness(t, 3, days)
	if _, err := h.svc.Replay(context.Background(), ReplayRequest{
		ProtocolID: "m0-replay-01", Version: V1, DefinitionHash: testDefinitionHash, IdempotencyKey: "replay-1",
	}); err != nil {
		t.Fatalf("replay: %v", err)
	}
	if len(h.submit.calls) != 1 {
		t.Fatalf("submit calls = %d", len(h.submit.calls))
	}
	call := h.submit.calls[0]
	// replay 下发的 base 是协议 BaseRunSpec 的 JSON 编码 + 解析出的 stock_pool：
	// 日期 / 成本 / 成交口径都来自冻结协议，请求里没有可覆盖它们的字段；
	// 票池来自冻结 UniverseRef 在冻结 start_date 的解析（C1），不是请求字段。
	frozenBase, err := json.Marshal(h.proto.BaseRunSpec)
	if err != nil {
		t.Fatalf("marshal protocol base: %v", err)
	}
	wantBase, err := injectStockPool(frozenBase, h.members.res.Symbols)
	if err != nil {
		t.Fatalf("inject stock pool: %v", err)
	}
	if string(call.base) != string(wantBase) {
		t.Fatalf("submitted base = %s, want protocol bytes + stock_pool %s（replay 不得改写冻结基座）",
			call.base, wantBase)
	}
	want := plan.WindowConfig{TrainDays: 90, TestDays: 90, StepDays: 90, MinTrainDays: 45, PurgeDays: 2, EmbargoDays: 2}
	if call.cfg != want {
		t.Fatalf("window config = %+v, want %+v", call.cfg, want)
	}
	if len(call.days) != len(days) {
		t.Fatalf("calendar days = %d, want %d", len(call.days), len(days))
	}
}

func TestReplayRejectsUnknownTrialIDAndMissingCalendar(t *testing.T) {
	h := newReplayHarness(t, 3, nil)
	if _, err := h.svc.Replay(context.Background(), ReplayRequest{
		ProtocolID: "m0-replay-01", Version: V1, DefinitionHash: testDefinitionHash, IdempotencyKey: "r", TrialID: "not-a-trial",
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("unknown trial = %v, want ErrInvalidInput", err)
	}
	h2 := newReplayHarness(t, 3, nil)
	h2.svc.o.Calendar = nil
	if _, err := h2.svc.Replay(context.Background(), ReplayRequest{
		ProtocolID: "m0-replay-01", Version: V1, DefinitionHash: testDefinitionHash, IdempotencyKey: "r2",
	}); !errors.Is(err, ErrCalendarUnavailable) {
		t.Fatalf("missing calendar = %v, want ErrCalendarUnavailable", err)
	}
}

func TestReplayFailureStillCounts(t *testing.T) {
	h := newReplayHarness(t, 3, nil)
	h.submit.fail = errors.New("core unreachable")
	if _, err := h.svc.Replay(context.Background(), ReplayRequest{
		ProtocolID: "m0-replay-01", Version: V1, DefinitionHash: testDefinitionHash, IdempotencyKey: "replay-fail",
	}); err == nil {
		t.Fatal("replay with failing submitter returned nil error")
	}
	rows, err := h.store.ListTrials(context.Background(), h.proto.ContentHash)
	if err != nil {
		t.Fatalf("list trials: %v", err)
	}
	if len(rows) != 1 || rows[0].Status != StatusEnvironmentFailed {
		t.Fatalf("trial rows = %+v, want one environment_failed attempt", rows)
	}
}

func TestProtocolFrozen(t *testing.T) {
	store := NewMemoryStore()
	spec := fixtureSpec(t)
	proto := fixtureProtocol(t, spec)
	svc := New(store, Options{Now: func() time.Time { return fixedNow }})

	if _, created, err := svc.RegisterSpec(context.Background(), spec); err != nil || !created {
		t.Fatalf("register spec = created %v / %v", created, err)
	}
	// 同身份同字节 ⇒ 幂等（created=false）；同身份改内容 ⇒ 冲突（无 UPDATE 路径）。
	again := spec
	again.Owner = "另一个 owner"
	again.ContentHash = ResearchSpecHash(again)
	if _, _, err := svc.RegisterSpec(context.Background(), again); !errors.Is(err, ErrConflict) {
		t.Fatalf("re-register different bytes = %v, want ErrConflict", err)
	}
	if _, created, err := svc.RegisterProtocol(context.Background(), proto); err != nil || !created {
		t.Fatalf("register protocol = created %v / %v", created, err)
	}
	stored, err := svc.GetProtocol(context.Background(), proto.ProtocolID, proto.Version)
	if err != nil {
		t.Fatalf("get protocol: %v", err)
	}
	if stored.FrozenAt.IsZero() {
		t.Fatal("frozen_at is zero, want server stamp")
	}
}

func TestProtocolRefMismatch(t *testing.T) {
	store := NewMemoryStore()
	spec := fixtureSpec(t)
	svc := New(store, Options{Now: func() time.Time { return fixedNow }})
	if _, _, err := svc.RegisterSpec(context.Background(), spec); err != nil {
		t.Fatalf("register spec: %v", err)
	}
	proto := fixtureProtocol(t, spec)
	proto.ResearchRef.ContentHash = strings.Repeat("d", 64) // 引用漂移
	proto.ContentHash = ResearchProtocolHash(proto)
	if _, _, err := svc.RegisterProtocol(context.Background(), proto); !errors.Is(err, ErrRefHashMismatch) {
		t.Fatalf("ref drift = %v, want ErrRefHashMismatch", err)
	}
}

// ---- 结论读取：不写第二证据账 ----

func TestOOSEvidenceNotDuplicated(t *testing.T) {
	h := newReplayHarness(t, 3, nil)
	runID := "run-oos-1"
	payload := `{"candidate_run_id":"run-oos-1","candidate_version_hash":"` + strings.Repeat("e", 64) + `","basis":"out_of_sample","report_ref":"core://reports/m0-1","report_hash":"` + strings.Repeat("f", 64) + `","completed":true,"passed":true,"windows":3,"isolation_gap_days":4,"train_days":90,"test_days":90,"step_days":90}`
	h.evidence.rows[runID] = []*queue.EvidenceRecord{{
		Kind: queue.EvidenceKindOOS, RunID: runID, Payload: json.RawMessage(payload),
	}}

	// 建一条带 run_id 的 attempt（M0 replay 行本身不写 run_id，这里直接落一行坐标）。
	if _, err := h.store.AppendTrial(context.Background(), Trial{
		ProtocolHash: h.proto.ContentHash, ProtocolID: h.proto.ProtocolID, ProtocolVersion: V1,
		TrialID: "trial-1", Attempt: 1, ParentJobID: "parent-a", RunID: runID,
		Status: TrialStatusSubmitted, CreatedAt: fixedNow,
	}); err != nil {
		t.Fatalf("append trial: %v", err)
	}
	conc, err := h.svc.Conclusion(context.Background(), "trial-1", "")
	if err != nil {
		t.Fatalf("conclusion: %v", err)
	}
	if conc.Status != StatusPassed {
		t.Fatalf("conclusion = %s/%s, want passed/overall_pass", conc.Status, conc.Reason)
	}
	if conc.ReportRef != "core://reports/m0-1" {
		t.Fatalf("report_ref = %q", conc.ReportRef)
	}
	if h.evidence.saves != 0 {
		t.Fatalf("evidence saves during read = %d, want 0（trial 不是第二证据账）", h.evidence.saves)
	}
}

func TestConclusionWithoutRunIsUncovered(t *testing.T) {
	h := newReplayHarness(t, 3, nil)
	if _, err := h.store.AppendTrial(context.Background(), Trial{
		ProtocolHash: h.proto.ContentHash, ProtocolID: h.proto.ProtocolID, ProtocolVersion: V1,
		TrialID: "trial-2", Attempt: 1, Status: TrialStatusSubmitted, CreatedAt: fixedNow,
	}); err != nil {
		t.Fatalf("append trial: %v", err)
	}
	conc, err := h.svc.Conclusion(context.Background(), "trial-2", "")
	if err != nil {
		t.Fatalf("conclusion: %v", err)
	}
	if conc.Status != StatusUncovered {
		t.Fatalf("conclusion = %s/%s, want uncovered", conc.Status, conc.Reason)
	}
}

func TestReplayKeyConflictAcrossTrials(t *testing.T) {
	h := newReplayHarness(t, 3, nil)
	if _, err := h.store.AppendTrial(context.Background(), Trial{
		ProtocolHash: h.proto.ContentHash, ProtocolID: h.proto.ProtocolID, ProtocolVersion: V1,
		TrialID: "trial-a", Attempt: 1, Status: TrialStatusSubmitted, IdempotencyKey: "dup-key", CreatedAt: fixedNow,
	}); err != nil {
		t.Fatalf("append trial: %v", err)
	}
	if _, err := h.store.AppendTrial(context.Background(), Trial{
		ProtocolHash: h.proto.ContentHash, ProtocolID: h.proto.ProtocolID, ProtocolVersion: V1,
		TrialID: "trial-b", Attempt: 1, Status: TrialStatusSubmitted, IdempotencyKey: "dup-key", CreatedAt: fixedNow,
	}); !errors.Is(err, ErrConflict) {
		t.Fatalf("duplicate key = %v, want ErrConflict（同键不得粘到第二个 trial）", err)
	}
}

func TestResearchContextIsCoordinateOnly(t *testing.T) {
	spec := fixtureSpec(t)
	proto := fixtureProtocol(t, spec)
	ctx := ResearchContext{
		ProtocolRef: ProtocolRef{ProtocolID: proto.ProtocolID, Version: proto.Version, ContentHash: proto.ContentHash},
		TrialID:     "trial-1", RegistrationMode: proto.RegistrationMode, EvidenceEligibility: proto.EvidenceEligibility,
	}
	raw, err := json.Marshal(ctx)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	for _, forbidden := range []string{"passed", "failed", "order", "approval"} {
		if strings.Contains(string(raw), forbidden) {
			t.Fatalf("research_context carries %q（只作坐标，不承载结论/订单/审批）", forbidden)
		}
	}
}
