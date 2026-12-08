package modeleval_test

// V3 M4 T3 的编排腿判据（先于实现写出）：
//   - 无预注册协议不得评估（未知协议 / 缺协议坐标 ⇒ 拒，且零写入）；
//   - 无基线不得评估（请求与协议都没有 baseline_ref ⇒ 拒）；
//   - 试验计数只增不减（attempt 1,2,3；预算耗尽后拒，且不再落证据）；
//   - 结论证据落既有 `run.run_evidence(kind=model_evaluation)`，主体是策略定义；
//   - 契约的数值 / 裁决耦合（passed 缺扣费后增量等）在本仓一律拒，零写入。

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	cmodel "github.com/ruoxizhnya/tellurion-contracts/model"

	"tellurion-orchestration/internal/modeleval"
	"tellurion-orchestration/internal/queue"
	"tellurion-orchestration/internal/research"
)

const (
	evalDefinition = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	evalArtifact   = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"
	// evalBaseline 是**本次评估实际使用的基线坐标**（可寻址，`scheme://`）。
	// 协议里的 `baseline_ref` 是版本化引用（`core.walkforward.metrics/v1`），
	// 两者形状不同：前者回答「跟哪一次基线比」，后者回答「基线口径是哪一版」。
	evalBaseline = "core://runs/baseline-1"
	// preregisteredBaseline 是协议预注册的基线口径（版本化引用，不是坐标）。
	preregisteredBaseline = "core.walkforward.metrics/v1"
)

// newProtocol 造一份冻结协议（hash 由 contracts 唯一实现算出）。
func newProtocol(t *testing.T, protocolID string, baseline *string, maxTrials int) research.ResearchProtocol {
	t.Helper()
	p := research.ResearchProtocol{
		ProtocolID: protocolID,
		Version:    research.V1,
		ResearchRef: research.ObjectRef{
			ID: "research-1", Version: research.V1, ContentHash: strings.Repeat("1", 64),
		},
		UniverseRef: research.ObjectRef{ID: "u-1", Version: research.V1, ContentHash: strings.Repeat("2", 64)},
		LabelRef:    research.ObjectRef{ID: "l-1", Version: research.V1, ContentHash: strings.Repeat("3", 64)},
		SnapshotRef: research.SnapshotRef{DatasetIdentity: strings.Repeat("4", 64), Source: "market.read_bars_as_of"},
		BaselineRef: baseline,
		BaseRunSpec: research.BaseRunSpec{
			Strategy: "momentum", StrategyParams: map[string]research.Scalar{},
			StartDate: "2025-01-02", EndDate: "2026-11-13", InitialCapital: 1000000,
			CommissionRate: 0.0003, SlippageRate: 0.001,
			FillTiming: research.FillTimingNextOpen, Seed: 7,
		},
		WFAPlan:          research.WalkForwardPlan{TrainDays: 90, TestDays: 90, StepDays: 90, MinTrainDays: 45},
		PurgeEmbargo:     research.PurgeEmbargo{PurgeDays: 2, EmbargoDays: 2},
		ParameterSpace:   map[string]research.Scalar{},
		TrialBudget:      research.TrialBudget{MaxTrials: maxTrials, CountingRule: research.CountingRuleAttempts},
		PrimaryMetric:    "avg_test_sharpe",
		SecondaryMetrics: []string{},
		RiskConstraints:  "dd 20%", CostModelRef: "fees.base/v1", ExecutionAssumptions: "next_open",
		RandomSeeds: []int64{7}, StoppingRules: []string{"budget"},
		PassFailInconclusiveRules: "§6.1",
		RegistrationMode:          research.RegistrationRetrospectiveReplay,
		EvidenceEligibility:       research.EligibilityResearchOnly,
		FrozenAt:                  "2026-12-08T09:00:00Z",
	}
	p.ContentHash = research.ResearchProtocolHash(p)
	if p.ContentHash == "" {
		t.Fatal("protocol hash is empty: protocol shape is invalid")
	}
	if err := p.Validate(); err != nil {
		t.Fatalf("protocol is invalid: %v", err)
	}
	return p
}

type harness struct {
	service  *modeleval.Service
	research *research.MemoryStore
	evidence *queue.MemoryEvidence
}

func newHarness(t *testing.T, protocols ...research.ResearchProtocol) *harness {
	t.Helper()
	store := research.NewMemoryStore()
	for _, p := range protocols {
		if _, err := store.SaveProtocol(context.Background(), research.StoredProtocol{
			ProtocolID: p.ProtocolID, Version: p.Version, ContentHash: p.ContentHash,
			Canonical: string(research.ResearchProtocolCanonical(p)), Protocol: p,
			FrozenAt: time.Date(2026, 12, 8, 9, 0, 0, 0, time.UTC),
		}); err != nil {
			t.Fatalf("save protocol: %v", err)
		}
	}
	evidence := queue.NewMemoryEvidence(nil)
	n := 0
	service := modeleval.New(modeleval.Deps{
		Research: store,
		Evidence: evidence,
		Now:      func() time.Time { return time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC) },
		NewID: func() string {
			n++
			return strings.Repeat(string(rune('a'+n-1)), 32)
		},
	})
	return &harness{service: service, research: store, evidence: evidence}
}

func passingRequest(protocolID string) modeleval.Request {
	increment := 0.0421
	return modeleval.Request{
		ArtifactHash:       evalArtifact,
		ProtocolID:         protocolID,
		ProtocolVersion:    research.V1,
		BaselineRef:        evalBaseline,
		DefinitionHash:     evalDefinition,
		OOSMetrics:         []cmodel.OOSMetric{{Name: "avg_test_sharpe", Value: 1.2}},
		NetOfCostIncrement: &increment,
		Verdict:            cmodel.VerdictPassed,
		Reason:             "扣费后增量为正",
	}
}

// 无预注册协议 ⇒ 不得评估，且零写入（证据 / 计数都不动）。
func TestEvaluationRequiresPreregisteredProtocol(t *testing.T) {
	ctx := context.Background()
	preregistered := preregisteredBaseline
	h := newHarness(t, newProtocol(t, "momentum", &preregistered, 3))

	cases := []struct {
		name string
		req  modeleval.Request
		want error
	}{
		{"missing protocol coordinates", func() modeleval.Request {
			r := passingRequest("")
			r.ProtocolVersion = ""
			return r
		}(), modeleval.ErrProtocolRefRequired},
		{"unknown protocol", passingRequest("no-such-protocol"), modeleval.ErrProtocolNotPreregistered},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := h.service.Evaluate(ctx, tc.req); !errors.Is(err, tc.want) {
				t.Fatalf("Evaluate error = %v, want %v", err, tc.want)
			}
			rows, err := h.evidence.ListEvidenceBySubject(ctx, queue.SubjectKindDefinition, evalDefinition)
			if err != nil {
				t.Fatalf("list evidence: %v", err)
			}
			if len(rows) != 0 {
				t.Fatalf("evidence rows = %d, want 0（无协议不得落证据）", len(rows))
			}
			if count, err := h.research.CountAttempts(ctx, strings.Repeat("0", 64)); err != nil || count != 0 {
				t.Fatalf("CountAttempts = %d / %v, want 0 / nil", count, err)
			}
		})
	}
}

// 无基线 ⇒ 不得评估：协议里的版本化基线段（`core.walkforward.metrics/v1`）是**口径**，
// 不能代替「跟哪一次基线比」的坐标——请求缺 baseline_ref 一律拒。
func TestEvaluationRequiresBaseline(t *testing.T) {
	ctx := context.Background()
	preregistered := preregisteredBaseline
	h := newHarness(t, newProtocol(t, "no-baseline", &preregistered, 3))
	req := passingRequest("no-baseline")
	req.BaselineRef = ""

	if _, err := h.service.Evaluate(ctx, req); !errors.Is(err, modeleval.ErrBaselineRefRequired) {
		t.Fatalf("Evaluate without baseline error = %v, want ErrBaselineRefRequired", err)
	}
	rows, _ := h.evidence.ListEvidenceBySubject(ctx, queue.SubjectKindDefinition, evalDefinition)
	if len(rows) != 0 {
		t.Fatalf("evidence rows = %d, want 0（无基线不得落证据）", len(rows))
	}

	// 给出基线坐标 ⇒ 放行。
	req.BaselineRef = evalBaseline
	if _, err := h.service.Evaluate(ctx, req); err != nil {
		t.Fatalf("Evaluate with explicit baseline: %v", err)
	}
}

// 试验计数只增（attempt 1,2,3），预算耗尽即拒且不再落证据。
func TestTrialCountingOnlyIncreases(t *testing.T) {
	ctx := context.Background()
	preregistered := preregisteredBaseline
	protocol := newProtocol(t, "momentum", &preregistered, 2)
	h := newHarness(t, protocol)

	seen := make([]int, 0, 2)
	for i := 0; i < 2; i++ {
		res, err := h.service.Evaluate(ctx, passingRequest("momentum"))
		if err != nil {
			t.Fatalf("Evaluate #%d: %v", i+1, err)
		}
		if res.Trial.Attempt != i+1 {
			t.Fatalf("attempt #%d = %d, want %d（计数只能按既有 attempt 加一）", i+1, res.Trial.Attempt, i+1)
		}
		seen = append(seen, res.Trial.Attempt)
		count, err := h.research.CountAttempts(ctx, protocol.ContentHash)
		if err != nil {
			t.Fatalf("CountAttempts: %v", err)
		}
		if count != i+1 {
			t.Fatalf("attempt count = %d after %d evaluation(s), want %d（计数只增）", count, i+1, i+1)
		}
	}
	if seen[0] != 1 || seen[1] != 2 {
		t.Fatalf("attempts = %v, want [1 2]", seen)
	}

	// 预算耗尽：拒，且计数与证据都不再增长。
	if _, err := h.service.Evaluate(ctx, passingRequest("momentum")); !errors.Is(err, modeleval.ErrTrialBudgetExhausted) {
		t.Fatalf("third Evaluate error = %v, want ErrTrialBudgetExhausted", err)
	}
	if count, _ := h.research.CountAttempts(ctx, protocol.ContentHash); count != 2 {
		t.Fatalf("attempt count = %d after rejection, want 2（拒不得计数，也不得归零）", count)
	}
	rows, _ := h.evidence.ListEvidenceBySubject(ctx, queue.SubjectKindDefinition, evalDefinition)
	if len(rows) != 2 {
		t.Fatalf("evidence rows = %d, want 2（预算耗尽后不得落第三条证据）", len(rows))
	}
}

// 合法评估：证据落既有表、kind=model_evaluation、主体是策略定义、载荷可严格回读。
func TestEvaluationEvidenceLandsAsModelEvaluation(t *testing.T) {
	ctx := context.Background()
	preregistered := preregisteredBaseline
	protocol := newProtocol(t, "momentum", &preregistered, 3)
	h := newHarness(t, protocol)

	res, err := h.service.Evaluate(ctx, passingRequest("momentum"))
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	rows, err := h.evidence.ListEvidenceBySubject(ctx, queue.SubjectKindDefinition, evalDefinition)
	if err != nil {
		t.Fatalf("list evidence: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("evidence rows = %d, want 1", len(rows))
	}
	row := rows[0]
	if row.Kind != queue.EvidenceKindModelEvaluation {
		t.Fatalf("evidence kind = %q, want model_evaluation", row.Kind)
	}
	if row.SubjectKind != queue.SubjectKindDefinition || row.SubjectID != evalDefinition {
		t.Fatalf("subject = %s/%s, want definition/%s", row.SubjectKind, row.SubjectID, evalDefinition)
	}
	if row.RunID != "" {
		t.Fatalf("model evaluation evidence must not carry run_id, got %q", row.RunID)
	}
	var evaluation struct {
		ProtocolRef     string  `json:"protocol_ref"`
		BaselineRef     string  `json:"baseline_ref"`
		NetOfCostIncrem float64 `json:"net_of_cost_increment"`
		Verdict         string  `json:"verdict"`
		ContentHash     string  `json:"content_hash"`
	}
	if err := json.Unmarshal(row.Payload, &evaluation); err != nil {
		t.Fatalf("payload is not JSON: %v", err)
	}
	if evaluation.ProtocolRef != "research://protocols/momentum/v1" {
		t.Fatalf("protocol_ref = %q, want the frozen protocol coordinate", evaluation.ProtocolRef)
	}
	if evaluation.BaselineRef != evalBaseline {
		t.Fatalf("baseline_ref = %q, want %q（评估必须带上实际比较的基线坐标）", evaluation.BaselineRef, evalBaseline)
	}
	if evaluation.Verdict != "passed" || evaluation.NetOfCostIncrem != 0.0421 {
		t.Fatalf("verdict/increment = %q / %v, want passed / 0.0421", evaluation.Verdict, evaluation.NetOfCostIncrem)
	}
	if row.EvidenceID != res.Evaluation.EvalID {
		t.Fatalf("evidence id = %q, want the evaluation id %q（评估与证据是同一份事实）", row.EvidenceID, res.Evaluation.EvalID)
	}
	if res.Trial.Status != research.StatusPassed {
		t.Fatalf("trial status = %q, want passed（裁决映射回既有研究结论词表）", res.Trial.Status)
	}
}

// 契约的数值 / 裁决耦合（passed 缺扣费后增量、unavailable 带数值）在本仓拒，零写入。
func TestEvaluationRejectsVerdictCouplingViolations(t *testing.T) {
	ctx := context.Background()
	preregistered := preregisteredBaseline
	protocol := newProtocol(t, "momentum", &preregistered, 3)
	h := newHarness(t, protocol)

	noIncrement := passingRequest("momentum")
	noIncrement.NetOfCostIncrement = nil

	unavailableWithNumbers := passingRequest("momentum")
	unavailableWithNumbers.Verdict = cmodel.VerdictUnavailable
	unavailableWithNumbers.Reason = "core 只读端点不可达"

	for _, req := range []modeleval.Request{noIncrement, unavailableWithNumbers} {
		if _, err := h.service.Evaluate(ctx, req); !errors.Is(err, modeleval.ErrInvalidEvaluation) {
			t.Fatalf("Evaluate(%+v) error = %v, want ErrInvalidEvaluation", req.Verdict, err)
		}
	}
	if count, _ := h.research.CountAttempts(ctx, protocol.ContentHash); count != 0 {
		t.Fatalf("attempt count = %d, want 0（形状不合法不得计数）", count)
	}
	rows, _ := h.evidence.ListEvidenceBySubject(ctx, queue.SubjectKindDefinition, evalDefinition)
	if len(rows) != 0 {
		t.Fatalf("evidence rows = %d, want 0（形状不合法不得落证据）", len(rows))
	}
}

// 定义身份缺失 / 非法 ⇒ 拒（trial 行按 definition_hash 绑账，空身份会让评估无主）。
func TestEvaluationRequiresDefinitionHash(t *testing.T) {
	ctx := context.Background()
	preregistered := preregisteredBaseline
	h := newHarness(t, newProtocol(t, "momentum", &preregistered, 3))

	for _, bad := range []string{"", "not-a-hash", strings.Repeat("Z", 64)} {
		req := passingRequest("momentum")
		req.DefinitionHash = bad
		_, err := h.service.Evaluate(ctx, req)
		if !errors.Is(err, research.ErrDefinitionHashRequired) && !errors.Is(err, research.ErrDefinitionHashInvalid) {
			t.Fatalf("Evaluate with definition_hash %q error = %v, want the research definition guard", bad, err)
		}
	}
}
