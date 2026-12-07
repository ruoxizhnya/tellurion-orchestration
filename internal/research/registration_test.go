package research

// M0 出口 #4：旧读面的 registration 标记判定。
//
// 钉住四条（每条都是「把旧对象说成预注册就红」或「把 research 对象误标成 legacy 就红」）：
//  1. 账本里没有命中坐标的 trial ⇒ legacy/unfrozen；
//  2. 命中（父作业轴或 run 轴）⇒ 不是 legacy，身份取**冻结协议原值**，且 M0 下不可晋级；
//  3. 同坐标多次 attempt ⇒ 跟最新一次；
//  4. 判不出来（store 没实现坐标查询 / 账本读失败 / 协议读不回）⇒ 保守判 legacy，
//     并用 reason 区分「真的没注册」与「读不到」——**不返回 error**（旧读面必须可读）。

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

// seedRegistrationProtocol 在内存主账里放一条 M0 词表的冻结协议。
func seedRegistrationProtocol(t *testing.T, store *MemoryStore, protocolID string) {
	t.Helper()
	if _, err := store.SaveProtocol(t.Context(), StoredProtocol{
		ProtocolID:  protocolID,
		Version:     V1,
		ContentHash: strings.Repeat("a", 64),
		Canonical:   `{}`,
		Protocol: ResearchProtocol{
			RegistrationMode:    RegistrationRetrospectiveReplay,
			EvidenceEligibility: EligibilityResearchOnly,
		},
		FrozenAt: time.Date(2026, 12, 6, 9, 0, 0, 0, time.UTC),
	}); err != nil {
		t.Fatalf("save protocol: %v", err)
	}
}

func seedRegistrationTrial(t *testing.T, store *MemoryStore, protocolID, trialID string, attempt int, runID, parentJobID string) {
	t.Helper()
	if _, err := store.AppendTrial(t.Context(), Trial{
		ProtocolHash:    strings.Repeat("a", 64),
		ProtocolID:      protocolID,
		ProtocolVersion: V1,
		TrialID:         trialID,
		Attempt:         attempt,
		ParentJobID:     parentJobID,
		RunID:           runID,
		Status:          TrialStatusSubmitted,
		CreatedAt:       time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC),
	}); err != nil {
		t.Fatalf("append trial: %v", err)
	}
}

func TestRegistration_LegacyCoordinateIsMarkedLegacyUnfrozen(t *testing.T) {
	store := NewMemoryStore()
	seedRegistrationProtocol(t, store, "p1")
	seedRegistrationTrial(t, store, "p1", "t1", 1, "run-research", "parent-research")

	svc := New(store)
	got := svc.RegistrationOf(t.Context(), "run-old", "parent-old")

	if !got.Legacy || !got.Unfrozen {
		t.Fatalf("legacy coordinate = %+v, want legacy && unfrozen", got)
	}
	if got.RegistrationMode != RegistrationModeLegacyUnfrozen {
		t.Fatalf("registration_mode = %q, want %q", got.RegistrationMode, RegistrationModeLegacyUnfrozen)
	}
	if got.PromotionEligible {
		t.Fatalf("legacy object must not be promotion eligible: %+v", got)
	}
	if got.Reason != ReasonNoResearchRegistration {
		t.Fatalf("reason = %q, want %q", got.Reason, ReasonNoResearchRegistration)
	}
	if got.EvidenceEligibility != "" {
		t.Fatalf("legacy object must not carry a contract eligibility word: %q", got.EvidenceEligibility)
	}
	if got.TrialID != "" {
		t.Fatalf("legacy object must not point at a trial: %q", got.TrialID)
	}
}

func TestRegistration_ResearchCoordinateIsNotMislabeled(t *testing.T) {
	store := NewMemoryStore()
	seedRegistrationProtocol(t, store, "p1")
	seedRegistrationTrial(t, store, "p1", "t1", 1, "", "parent-research")

	svc := New(store)

	// 父作业轴：replay 只记父作业，子 run 靠父作业才知道自己是研究对象。
	child := svc.RegistrationOf(t.Context(), "run-child", "parent-research")
	if child.Legacy || child.Unfrozen {
		t.Fatalf("research child = %+v, want legacy=false", child)
	}
	if child.RegistrationMode != string(RegistrationRetrospectiveReplay) ||
		child.EvidenceEligibility != string(EligibilityResearchOnly) {
		t.Fatalf("research identity = %+v, want frozen protocol values", child)
	}
	if child.TrialID != "t1" {
		t.Fatalf("trial_id = %q, want t1", child.TrialID)
	}
	// M0：research_only 即使 passed 也不可晋级（CheckPromotionEligibility 的生产调用方）。
	if child.PromotionEligible {
		t.Fatalf("research_only must not be promotion eligible: %+v", child)
	}
	if child.Reason != ReasonNotPromotionEligible {
		t.Fatalf("reason = %q, want %q", child.Reason, ReasonNotPromotionEligible)
	}

	// 父作业读面：只填父作业坐标。
	parent := svc.RegistrationOf(t.Context(), "", "parent-research")
	if parent.Legacy || parent.TrialID != "t1" {
		t.Fatalf("parent face = %+v, want research", parent)
	}

	// run 轴：trial 行直接写了 run_id。
	seedRegistrationTrial(t, store, "p1", "t2", 1, "run-direct", "")
	direct := svc.RegistrationOf(t.Context(), "run-direct", "")
	if direct.Legacy || direct.TrialID != "t2" {
		t.Fatalf("run axis = %+v, want research/t2", direct)
	}
}

func TestRegistration_FollowsLatestAttempt(t *testing.T) {
	store := NewMemoryStore()
	seedRegistrationProtocol(t, store, "p1")
	seedRegistrationTrial(t, store, "p1", "t-old", 1, "", "parent-research")
	seedRegistrationTrial(t, store, "p1", "t-new", 2, "", "parent-research")

	svc := New(store)
	got := svc.RegistrationOf(t.Context(), "", "parent-research")
	if got.TrialID != "t-new" {
		t.Fatalf("trial_id = %q, want the latest attempt t-new", got.TrialID)
	}
}

// bareStore 只暴露 Store 接口（不实现 CoordinateLookup）：模拟「store 没这个能力」。
type bareStore struct{ Store }

func TestRegistration_StoreWithoutCoordinateLookupIsConservative(t *testing.T) {
	inner := NewMemoryStore()
	seedRegistrationProtocol(t, inner, "p1")
	seedRegistrationTrial(t, inner, "p1", "t1", 1, "", "parent-research")

	svc := New(bareStore{inner})
	got := svc.RegistrationOf(t.Context(), "run-child", "parent-research")
	if !got.Legacy || got.Reason != ReasonLedgerUnconfigured {
		t.Fatalf("= %+v, want legacy with reason %q", got, ReasonLedgerUnconfigured)
	}
}

// failingCoordinateStore 的坐标查询恒失败：模拟账本读不到。
type failingCoordinateStore struct {
	Store
}

func (failingCoordinateStore) TrialsByCoordinates(context.Context, []string, []string) ([]Trial, error) {
	return nil, errors.New("dial tcp: connection refused")
}

func TestRegistration_LedgerFailureIsConservativeAndDistinguishable(t *testing.T) {
	inner := NewMemoryStore()
	seedRegistrationProtocol(t, inner, "p1")
	seedRegistrationTrial(t, inner, "p1", "t1", 1, "", "parent-research")

	svc := New(failingCoordinateStore{inner})
	got := svc.RegistrationOf(t.Context(), "run-child", "parent-research")
	if !got.Legacy || !got.Unfrozen {
		t.Fatalf("= %+v, want legacy/unfrozen", got)
	}
	if got.Reason != ReasonLedgerUnreachable {
		t.Fatalf("reason = %q, want %q（读不到必须与「没注册」可区分）", got.Reason, ReasonLedgerUnreachable)
	}
	if got.PromotionEligible {
		t.Fatalf("unreachable ledger must never yield promotion eligibility: %+v", got)
	}
}

func TestRegistration_ProtocolUnreachableIsConservative(t *testing.T) {
	store := NewMemoryStore()
	// 只放 trial 行，不放协议：命中坐标但读不回冻结身份。
	seedRegistrationTrial(t, store, "p-missing", "t1", 1, "", "parent-research")

	svc := New(store)
	got := svc.RegistrationOf(t.Context(), "", "parent-research")
	if !got.Legacy || got.Reason != ReasonProtocolUnreachable {
		t.Fatalf("= %+v, want legacy with reason %q", got, ReasonProtocolUnreachable)
	}
}

func TestRegistration_BatchKeepsOrderAndDefaults(t *testing.T) {
	store := NewMemoryStore()
	seedRegistrationProtocol(t, store, "p1")
	seedRegistrationTrial(t, store, "p1", "t1", 1, "", "parent-research")

	svc := New(store)
	coords := []Coordinate{
		{RunID: "run-old", ParentJobID: "parent-old"},
		{RunID: "run-child", ParentJobID: "parent-research"},
	}
	got := svc.Registrations(t.Context(), coords)
	if len(got) != len(coords) {
		t.Fatalf("len = %d, want %d", len(got), len(coords))
	}
	if !got[0].Legacy || got[1].Legacy {
		t.Fatalf("batch = %+v, want [legacy, research]", got)
	}
}
