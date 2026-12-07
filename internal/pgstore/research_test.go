package pgstore_test

// `run.research_*` 的真库腿（V3.0 M0-01）。
//
// 与内存实现共用同一批判据里的 PG 专属两条：
//   - 重启读（关掉 store → 新池 → 读回 canonical 与 hash，命中不变）；
//   - 唯一索引/只追加（同身份换内容 ⇒ 冲突；同 attempt 覆盖 ⇒ 冲突；幂等键跨 trial ⇒ 冲突）。

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"tellurion-orchestration/internal/pgstore"
	"tellurion-orchestration/internal/research"
)

func pgSpec(t *testing.T) research.ResearchSpec {
	t.Helper()
	s := research.ResearchSpec{
		ResearchID: "pg-research-1", Version: research.V1, Owner: "research-desk",
		InvestmentQuestion: "动量是否仍有超额？",
		EconomicHypothesis: "调整滞后",
		CounterHypotheses:  []string{"流动性溢价"},
		AssetScope:         []string{"a_share"}, AccountScope: "paper", Benchmark: "hs300",
		PredictionHorizonDays: 10, HoldingHorizonDays: 10,
		CapacityBudget: 1_000_000, RiskBudget: 0.1,
		ForbiddenScope: []string{}, DataRights: "internal",
		DecisionRights: "head", ApprovalPolicy: "two-eyes",
		RegistrationMode:    research.RegistrationRetrospectiveReplay,
		EvidenceEligibility: research.EligibilityResearchOnly,
	}
	s.ContentHash = research.ResearchSpecHash(s)
	return s
}

func pgProtocol(t *testing.T, spec research.ResearchSpec) research.ResearchProtocol {
	t.Helper()
	p := research.ResearchProtocol{
		ProtocolID: "pg-protocol-1", Version: research.V1,
		ResearchRef:  research.ObjectRef{ID: spec.ResearchID, Version: spec.Version, ContentHash: spec.ContentHash},
		SnapshotRef:  research.SnapshotRef{DatasetIdentity: strings.Repeat("a", 64), Source: "market.read_bars_as_of"},
		UniverseRef:  research.ObjectRef{ID: "u-1", Version: research.V1, ContentHash: strings.Repeat("b", 64)},
		LabelRef:     research.ObjectRef{ID: "l-1", Version: research.V1, ContentHash: strings.Repeat("c", 64)},
		BaseRunSpec:  research.BaseRunSpec{Strategy: "momentum", StrategyParams: map[string]research.Scalar{}, StartDate: "2025-01-02", EndDate: "2026-11-13", InitialCapital: 1000000, CommissionRate: 0.0003, SlippageRate: 0.001, FillTiming: research.FillTimingNextOpen, Seed: 7},
		WFAPlan:      research.WalkForwardPlan{TrainDays: 90, TestDays: 90, StepDays: 90, MinTrainDays: 45},
		PurgeEmbargo: research.PurgeEmbargo{PurgeDays: 2, EmbargoDays: 2},
		ParameterSpace: map[string]research.Scalar{
			"lookback_days": scalarOf(10), "top_n": scalarOf(5),
		},
		TrialBudget:               research.TrialBudget{MaxTrials: 2, CountingRule: research.CountingRuleAttempts},
		PrimaryMetric:             "avg_test_sharpe",
		SecondaryMetrics:          []string{"avg_degradation"},
		RiskConstraints:           "dd 20%",
		CostModelRef:              "fees.base/v1",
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

func newResearchStore(t *testing.T) *pgstore.Store { t.Helper(); return newStore(t) }

func TestPGResearchRegisterAndRestartRead(t *testing.T) {
	ctx := context.Background()
	dsn := ""
	{
		st := newResearchStore(t)
		dsn = st.Pool().Config().ConnString()
		rs := st.Research()
		spec := pgSpec(t)
		if created, err := rs.SaveSpec(ctx, research.StoredSpec{
			ResearchID: spec.ResearchID, Version: spec.Version, ContentHash: spec.ContentHash,
			Canonical: string(research.ResearchSpecCanonical(spec)), Spec: spec, CreatedAt: time.Now().UTC(),
		}); err != nil || !created {
			t.Fatalf("SaveSpec = %v / %v", created, err)
		}
		proto := pgProtocol(t, spec)
		if created, err := rs.SaveProtocol(ctx, research.StoredProtocol{
			ProtocolID: proto.ProtocolID, Version: proto.Version, ContentHash: proto.ContentHash,
			Canonical: string(research.ResearchProtocolCanonical(proto)), Protocol: proto, FrozenAt: time.Now().UTC(),
		}); err != nil || !created {
			t.Fatalf("SaveProtocol = %v / %v", created, err)
		}
		// 幂等：同字节再插 ⇒ created=false。
		if created, err := rs.SaveSpec(ctx, research.StoredSpec{
			ResearchID: spec.ResearchID, Version: spec.Version, ContentHash: spec.ContentHash,
			Canonical: string(research.ResearchSpecCanonical(spec)), Spec: spec,
		}); err != nil || created {
			t.Fatalf("idempotent SaveSpec = %v / %v, want false/nil", created, err)
		}
		// 不关 harness 的共享池（同包其它用例还在用）；重启读用另开的池。
	}

	// 重启读：新池读回 hash + canonical 可重算。
	restarted, err := pgstore.Open(ctx, dsn)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer restarted.Close()
	rs := restarted.Research()
	spec := pgSpec(t)
	stored, err := rs.GetSpec(ctx, spec.ResearchID, spec.Version)
	if err != nil {
		t.Fatalf("GetSpec after restart: %v", err)
	}
	if stored.ContentHash != spec.ContentHash {
		t.Fatalf("hash = %s, want %s", stored.ContentHash, spec.ContentHash)
	}
	if got := research.ResearchSpecHash(stored.Spec); got != stored.ContentHash {
		t.Fatalf("recomputed hash = %s, stored = %s（canonical 往返漂移）", got, stored.ContentHash)
	}
	proto := pgProtocol(t, spec)
	storedProto, err := rs.GetProtocol(ctx, proto.ProtocolID, proto.Version)
	if err != nil {
		t.Fatalf("GetProtocol after restart: %v", err)
	}
	if got := research.ResearchProtocolHash(storedProto.Protocol); got != storedProto.ContentHash {
		t.Fatalf("protocol canonical round-trip drifted: %s != %s", got, storedProto.ContentHash)
	}
	if storedProto.Protocol.WFAPlan.TrainDays != 90 || storedProto.Protocol.TrialBudget.MaxTrials != 2 {
		t.Fatalf("decoded protocol lost fields: %+v", storedProto.Protocol)
	}
}

func TestPGResearchImmutableIdentity(t *testing.T) {
	ctx := context.Background()
	rs := newResearchStore(t).Research()
	spec := pgSpec(t)
	if _, err := rs.SaveSpec(ctx, research.StoredSpec{
		ResearchID: spec.ResearchID, Version: spec.Version, ContentHash: spec.ContentHash,
		Canonical: string(research.ResearchSpecCanonical(spec)), Spec: spec,
	}); err != nil {
		t.Fatalf("SaveSpec: %v", err)
	}
	// 同身份换内容 ⇒ 冲突（只插不改）。
	changed := spec
	changed.Owner = "another"
	changed.ContentHash = research.ResearchSpecHash(changed)
	if _, err := rs.SaveSpec(ctx, research.StoredSpec{
		ResearchID: changed.ResearchID, Version: changed.Version, ContentHash: changed.ContentHash,
		Canonical: string(research.ResearchSpecCanonical(changed)), Spec: changed,
	}); !errors.Is(err, research.ErrConflict) {
		t.Fatalf("changed identity = %v, want ErrConflict", err)
	}
	// 同 hash 换身份 ⇒ 也冲突（UNIQUE content_hash）。
	other := spec
	other.ResearchID = "pg-research-2"
	if _, err := rs.SaveSpec(ctx, research.StoredSpec{
		ResearchID: other.ResearchID, Version: other.Version, ContentHash: other.ContentHash,
		Canonical: string(research.ResearchSpecCanonical(other)), Spec: other,
	}); !errors.Is(err, research.ErrConflict) {
		t.Fatalf("same hash other identity = %v, want ErrConflict", err)
	}
}

func TestPGResearchTrialsAppendOnly(t *testing.T) {
	ctx := context.Background()
	st := newResearchStore(t)
	rs := st.Research()
	spec := pgSpec(t)
	proto := pgProtocol(t, spec)
	trial := research.Trial{
		ProtocolHash: proto.ContentHash, ProtocolID: proto.ProtocolID, ProtocolVersion: proto.Version,
		TrialID: strings.Repeat("1", 32), Attempt: 1, ParentJobID: "parent-1",
		Status: research.TrialStatusSubmitted, IdempotencyKey: "pg-key-1", CreatedAt: time.Now().UTC(),
	}
	if created, err := rs.AppendTrial(ctx, trial); err != nil || !created {
		t.Fatalf("AppendTrial = %v / %v", created, err)
	}
	// 同 attempt 同载荷 ⇒ 幂等 false；不同载荷 ⇒ 冲突（不许覆盖）。
	if created, err := rs.AppendTrial(ctx, trial); err != nil || created {
		t.Fatalf("idempotent AppendTrial = %v / %v", created, err)
	}
	changed := trial
	changed.ParentJobID = "parent-2"
	if _, err := rs.AppendTrial(ctx, changed); !errors.Is(err, research.ErrConflict) {
		t.Fatalf("overwrite attempt = %v, want ErrConflict", err)
	}
	// 幂等键粘到第二个 trial ⇒ 冲突。
	dup := trial
	dup.TrialID = strings.Repeat("2", 32)
	dup.Attempt = 1
	if _, err := rs.AppendTrial(ctx, dup); !errors.Is(err, research.ErrConflict) {
		t.Fatalf("duplicate idempotency key = %v, want ErrConflict", err)
	}
	// 重试 = 同 trial 新 attempt。
	retry := trial
	retry.Attempt = 2
	retry.IdempotencyKey = "pg-key-2"
	if created, err := rs.AppendTrial(ctx, retry); err != nil || !created {
		t.Fatalf("retry AppendTrial = %v / %v", created, err)
	}
	if count, err := rs.CountAttempts(ctx, proto.ContentHash); err != nil || count != 2 {
		t.Fatalf("CountAttempts = %d / %v, want 2（重试 = 新 attempt，预算按 attempt 计）", count, err)
	}
	attempts, err := rs.GetTrial(ctx, trial.TrialID)
	if err != nil || len(attempts) != 2 {
		t.Fatalf("GetTrial = %d / %v, want 2 attempts", len(attempts), err)
	}
	if found, err := rs.FindByReplayKey(ctx, "pg-key-2"); err != nil || found == nil || found.Attempt != 2 {
		t.Fatalf("FindByReplayKey = %+v / %v", found, err)
	}
	if found, err := rs.FindByReplayKey(ctx, "missing-key"); err != nil || found != nil {
		t.Fatalf("missing key = %+v / %v, want nil/nil", found, err)
	}
	// 未知 trial ⇒ ErrNotFound。
	if _, err := rs.GetTrial(ctx, strings.Repeat("9", 32)); !errors.Is(err, research.ErrNotFound) {
		t.Fatalf("unknown trial = %v, want ErrNotFound", err)
	}
	fmt.Fprint(testingWriter{t}, "")
}

// testingWriter 只是为了让上面的 fmt.Fprint 不产生「未使用 fmt」的编译错误。
type testingWriter struct{ t *testing.T }

func (w testingWriter) Write(p []byte) (int, error) { return len(p), nil }

func scalarOf(v float64) research.Scalar {
	s, _ := research.NewNumberScalar(v)
	return s
}

// TestPGResearchTrialDefinitionHashColumn 是 M1 T6 的真库腿：新列可空（M0 遗留
// 行为 NULL，不回填、无 DEFAULT）、索引存在、写入 / 读回逐字相等、同 trial 换定义
// 被库侧拒。缺 DSN 时由 newResearchStore 统一 skip（不是通过）。
func TestPGResearchTrialDefinitionHashColumn(t *testing.T) {
	ctx := context.Background()
	st := newResearchStore(t)

	var nullable string
	if err := st.Pool().QueryRow(ctx, `
		SELECT is_nullable FROM information_schema.columns
		WHERE table_schema = 'run' AND table_name = 'research_trials'
		  AND column_name = 'definition_hash'`).Scan(&nullable); err != nil {
		t.Fatalf("definition_hash column missing: %v", err)
	}
	if nullable != "YES" {
		t.Fatalf("definition_hash is_nullable = %s, want YES（M0 遗留行是 NULL，不回填、不设 DEFAULT）", nullable)
	}
	var idx int
	if err := st.Pool().QueryRow(ctx, `
		SELECT count(*) FROM pg_indexes
		WHERE schemaname = 'run' AND indexname = 'research_trials_definition_idx'`).Scan(&idx); err != nil || idx != 1 {
		t.Fatalf("research_trials_definition_idx present = %d / %v, want 1", idx, err)
	}

	rs := st.Research()
	proto := pgProtocol(t, pgSpec(t))
	const defA = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

	// M0 遗留行：definition_hash 为 NULL，读回是空串（由 research 层判 unbound_legacy）。
	legacy := research.Trial{
		ProtocolHash: proto.ContentHash, ProtocolID: proto.ProtocolID, ProtocolVersion: proto.Version,
		TrialID: strings.Repeat("a", 32), Attempt: 1, Status: research.TrialStatusSubmitted,
		IdempotencyKey: "pg-def-legacy", CreatedAt: time.Now().UTC(),
	}
	if created, err := rs.AppendTrial(ctx, legacy); err != nil || !created {
		t.Fatalf("append legacy = %v / %v", created, err)
	}
	got, err := rs.GetTrial(ctx, legacy.TrialID)
	if err != nil || len(got) != 1 || got[0].DefinitionHash != "" {
		t.Fatalf("legacy read = %+v / %v, want empty definition_hash", got, err)
	}

	// 新行：写入并读回逐字相等。
	bound := research.Trial{
		ProtocolHash: proto.ContentHash, ProtocolID: proto.ProtocolID, ProtocolVersion: proto.Version,
		TrialID: strings.Repeat("b", 32), Attempt: 1, DefinitionHash: defA,
		Status: research.TrialStatusSubmitted, IdempotencyKey: "pg-def-bound", CreatedAt: time.Now().UTC(),
	}
	if created, err := rs.AppendTrial(ctx, bound); err != nil || !created {
		t.Fatalf("append bound = %v / %v", created, err)
	}
	got, err = rs.GetTrial(ctx, bound.TrialID)
	if err != nil || len(got) != 1 || got[0].DefinitionHash != defA {
		t.Fatalf("bound read = %+v / %v, want %s", got, err, defA)
	}

	// 同 trial 换定义 ⇒ 库侧也拒（不只是 service 层）。
	retry := bound
	retry.Attempt = 2
	retry.DefinitionHash = strings.Repeat("c", 64)
	retry.IdempotencyKey = "pg-def-bound-2"
	if _, err := rs.AppendTrial(ctx, retry); !errors.Is(err, research.ErrStrategyDefinitionMismatch) {
		t.Fatalf("same trial different definition = %v, want ErrStrategyDefinitionMismatch", err)
	}
}
