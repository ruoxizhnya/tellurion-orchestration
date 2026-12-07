package research

// 最终设计（tellurion-docs f435309）的增量判据。形状与 canonical/hash 已下沉到
// `tellurion-contracts/research` v0.25.1；这里断言的是**契约行为**在编排侧生效：
//   - 小数归一：`0.00030` 与 `0.0003` 同一 hash；>6 位小数 / 指数拒绝；
//   - canonical 排除 content_hash / frozen_at；
//   - 引用分型：对象引用三元组 vs 可空外部引用；
//   - 预算按 attempt 计（重试也占预算）；
//   - 三态优先级：依赖故障 ⇒ environment_failed 高于 inconclusive；
//     账本可达但证据缺失 ⇒ inconclusive；成交数只来自 TradeCountSource。

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"tellurion-orchestration/internal/queue"
)

func TestDecimalNormalization(t *testing.T) {
	base := fixtureSpec(t)
	a, b := base, base
	a.CapacityBudget = 0.00030
	b.CapacityBudget = 0.0003
	a.ContentHash = ResearchSpecHash(a)
	b.ContentHash = ResearchSpecHash(b)
	if a.ContentHash == "" || a.ContentHash != b.ContentHash {
		t.Fatalf("0.00030 vs 0.0003 must normalize to one hash: %q != %q", a.ContentHash, b.ContentHash)
	}
	// 超过 6 位小数 ⇒ 契约 Validate 拒绝。
	tooFine := base
	tooFine.CapacityBudget = 0.1234567
	tooFine.ContentHash = ResearchSpecHash(tooFine)
	if err := ValidateSpec(tooFine); err == nil {
		t.Fatal(">6 decimal places accepted")
	}
	// 科学计数法文本在 parameter_space 里 ⇒ 拒绝。
	p := fixtureProtocol(t, fixtureSpec(t))
	var sci Scalar
	_ = json.Unmarshal([]byte(`1e-5`), &sci)
	p.ParameterSpace["slippage_rate"] = sci
	if err := ValidateProtocol(p); err == nil {
		t.Fatal("scientific notation in parameter_space accepted")
	}
}

func TestCanonicalExcludesServerFields(t *testing.T) {
	proto := fixtureProtocol(t, fixtureSpec(t))
	before := ResearchProtocolHash(proto)
	proto.FrozenAt = "2026-12-08T00:00:00Z"
	proto.ContentHash = strings.Repeat("0", 64)
	if got := ResearchProtocolHash(proto); got != before {
		t.Fatalf("frozen_at/content_hash leaked into canonical: %s != %s", got, before)
	}
}

func TestParameterSpaceDecimalNormalized(t *testing.T) {
	p := fixtureProtocol(t, fixtureSpec(t))
	p.ParameterSpace["slippage_rate"] = numberScalar(t, 0.0010)
	withOne := ResearchProtocolHash(p)
	p.ParameterSpace["slippage_rate"] = numberScalar(t, 0.001)
	if got := ResearchProtocolHash(p); got != withOne {
		t.Fatalf("0.0010 vs 0.001 in parameter_space must normalize: %s != %s", got, withOne)
	}
}

func numberScalar(t *testing.T, v float64) Scalar {
	t.Helper()
	s, err := NewNumberScalar(v)
	if err != nil {
		t.Fatalf("NewNumberScalar(%v): %v", v, err)
	}
	return s
}

func stringScalar(t *testing.T, v string) Scalar {
	t.Helper()
	s, err := NewStringScalar(v)
	if err != nil {
		t.Fatalf("NewStringScalar(%q): %v", v, err)
	}
	return s
}

func TestRefTypingDistinctions(t *testing.T) {
	bad := ObjectRef{ID: "u", Version: "v2", ContentHash: strings.Repeat("a", 64)}
	if err := ValidateObjectRef("universe_ref", bad); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("bad object ref = %v", err)
	}
	p := fixtureProtocol(t, fixtureSpec(t))
	if err := ValidateProtocol(p); err != nil {
		t.Fatalf("valid protocol rejected: %v", err)
	}
	empty := ""
	p.BaselineRef = &empty
	p.ContentHash = ResearchProtocolHash(p)
	if err := ValidateProtocol(p); err == nil {
		t.Fatal("empty-string baseline_ref accepted（必须用 null）")
	}
}

func TestBudgetCountsAttempts(t *testing.T) {
	h := newReplayHarness(t, 2, nil)
	first, err := h.svc.Replay(t.Context(), ReplayRequest{ProtocolID: "m0-replay-01", Version: V1, IdempotencyKey: "k1"})
	if err != nil {
		t.Fatalf("first: %v", err)
	}
	if _, err := h.svc.Replay(t.Context(), ReplayRequest{
		ProtocolID: "m0-replay-01", Version: V1, IdempotencyKey: "k2", TrialID: first.Trial.TrialID,
	}); err != nil {
		t.Fatalf("retry (attempt 2) at budget 2: %v", err)
	}
	if _, err := h.svc.Replay(t.Context(), ReplayRequest{
		ProtocolID: "m0-replay-01", Version: V1, IdempotencyKey: "k3", TrialID: first.Trial.TrialID,
	}); !errors.Is(err, ErrTrialBudgetExhausted) {
		t.Fatalf("attempt 3 = %v, want ErrTrialBudgetExhausted", err)
	}
}

func TestConclusionEnvironmentFailedBeforeInconclusive(t *testing.T) {
	h := newReplayHarness(t, 3, nil)
	if _, err := h.store.AppendTrial(t.Context(), Trial{
		ProtocolHash: h.proto.ContentHash, ProtocolID: h.proto.ProtocolID, ProtocolVersion: V1,
		TrialID: "trial-env", Attempt: 1, ParentJobID: "parent-a", RunID: "run-1",
		Status: TrialStatusSubmitted, CreatedAt: fixedNow,
	}); err != nil {
		t.Fatalf("append: %v", err)
	}

	h.svc.o.Evidence = nil
	conc, err := h.svc.Conclusion(t.Context(), "trial-env", "")
	if err != nil {
		t.Fatalf("conclusion: %v", err)
	}
	if conc.Status != StatusEnvironmentFailed {
		t.Fatalf("missing evidence store = %s, want environment_failed", conc.Status)
	}

	h.svc.o.Evidence = h.evidence
	h.evidence.fail = nil
	conc, err = h.svc.Conclusion(t.Context(), "trial-env", "")
	if err != nil {
		t.Fatalf("conclusion: %v", err)
	}
	if conc.Status != StatusInconclusive || conc.Reason != "oos_evidence_absent" {
		t.Fatalf("absent evidence = %s/%s, want inconclusive/oos_evidence_absent", conc.Status, conc.Reason)
	}

	h.evidence.fail = errors.New("dial tcp: connection refused")
	conc, err = h.svc.Conclusion(t.Context(), "trial-env", "")
	if err != nil {
		t.Fatalf("conclusion: %v", err)
	}
	if conc.Status != StatusEnvironmentFailed || conc.Reason != "evidence_ledger_unreachable" {
		t.Fatalf("ledger down = %s/%s, want environment_failed/evidence_ledger_unreachable", conc.Status, conc.Reason)
	}
}

func TestTradeCountMustComeFromSource(t *testing.T) {
	h := newReplayHarness(t, 3, nil)
	runID := "run-trades"
	payload := `{"candidate_run_id":"run-trades","candidate_version_hash":"` + strings.Repeat("e", 64) + `","basis":"out_of_sample","report_ref":"core://r","report_hash":"` + strings.Repeat("f", 64) + `","completed":true,"passed":true,"windows":3,"isolation_gap_days":4,"train_days":90,"test_days":90,"step_days":90}`
	h.evidence.rows[runID] = []*queue.EvidenceRecord{{Kind: queue.EvidenceKindOOS, RunID: runID, Payload: json.RawMessage(payload)}}
	if _, err := h.store.AppendTrial(t.Context(), Trial{
		ProtocolHash: h.proto.ContentHash, ProtocolID: h.proto.ProtocolID, ProtocolVersion: V1,
		TrialID: "trial-trades", Attempt: 1, ParentJobID: "parent-a", RunID: runID,
		Status: TrialStatusSubmitted, CreatedAt: fixedNow,
	}); err != nil {
		t.Fatalf("append: %v", err)
	}
	h.svc.o.Trades = fakeTrades{n: intPtr(0)}
	conc, err := h.svc.Conclusion(t.Context(), "trial-trades", "")
	if err != nil {
		t.Fatalf("conclusion: %v", err)
	}
	if conc.Status != StatusInconclusive || conc.Reason != "no_out_of_sample_trades" {
		t.Fatalf("zero trades = %s/%s", conc.Status, conc.Reason)
	}
	h.svc.o.Trades = fakeTrades{n: nil}
	conc, err = h.svc.Conclusion(t.Context(), "trial-trades", "")
	if err != nil {
		t.Fatalf("conclusion: %v", err)
	}
	if conc.Status != StatusInconclusive || conc.Reason != "trade_count_unavailable" {
		t.Fatalf("unknown trades = %s/%s", conc.Status, conc.Reason)
	}
	h.svc.o.Trades = fakeTrades{n: intPtr(7)}
	conc, err = h.svc.Conclusion(t.Context(), "trial-trades", "")
	if err != nil {
		t.Fatalf("conclusion: %v", err)
	}
	if conc.Status != StatusPassed {
		t.Fatalf("trades>0 = %s/%s, want passed", conc.Status, conc.Reason)
	}
}
