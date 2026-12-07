package httpapi

// M0 出口 #4：旧读面（run / artifact / evidence / parents）必须**明确**标
// `legacy` / `unfrozen`，research 对象不得误标。
//
// 钉住四条：
//  1. 旧对象在**每一条**旧读面上都带 `registration`（additive，旧字段不动）；
//  2. research 对象（父作业轴 / run 轴命中研究账本）不被标 legacy，身份取冻结协议原值；
//  3. 账本读失败 / 未装配时读面**仍 200**，只把标记保守落成 legacy + 可区分的 reason
//     （旧读面必须永久可读，研究账本坏了不能把旧对象读面一起拖成 5xx）；
//  4. 列表读面逐行带标记。

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"tellurion-orchestration/internal/queue"
	"tellurion-orchestration/internal/research"
)

func newRegistrationServer(t *testing.T) (*Server, *queue.Memory, *queue.MemoryArtifacts, *queue.MemoryParents, *research.MemoryStore) {
	t.Helper()
	clock := queue.MemoryOptions{Now: func() time.Time { return baseTime }}
	m := queue.NewMemory(clock)
	arts := queue.NewMemoryArtifacts(m, clock)
	ev := queue.NewMemoryEvidence(m, clock)
	parents := queue.NewMemoryParents(clock)
	store := research.NewMemoryStore()
	s := New(m,
		WithArtifacts(arts),
		WithEvidence(ev),
		WithParents(parents),
		WithResearch(store, nil, nil),
		WithAuthorizer(allowAllAuthorizer{}),
	)
	return s, m, arts, parents, store
}

// registrationOf 从任一旧读面响应体里取出 `registration`（键缺失即失败）。
func registrationOf(t *testing.T, body string) research.Registration {
	t.Helper()
	var parsed struct {
		Registration *research.Registration `json:"registration"`
	}
	if err := json.Unmarshal([]byte(body), &parsed); err != nil {
		t.Fatalf("响应不是 JSON：%v\n%s", err, body)
	}
	if parsed.Registration == nil {
		t.Fatalf("响应体没有 registration 键（旧读面必须显式标）：%s", body)
	}
	return *parsed.Registration
}

func wantLegacy(t *testing.T, reg research.Registration, reason string) {
	t.Helper()
	if !reg.Legacy || !reg.Unfrozen {
		t.Fatalf("registration = %+v, want legacy && unfrozen", reg)
	}
	if reg.RegistrationMode != research.RegistrationModeLegacyUnfrozen {
		t.Fatalf("registration_mode = %q, want %q", reg.RegistrationMode, research.RegistrationModeLegacyUnfrozen)
	}
	if reg.PromotionEligible {
		t.Fatalf("legacy 对象不得可晋级：%+v", reg)
	}
	if reg.Reason != reason {
		t.Fatalf("reason = %q, want %q", reg.Reason, reason)
	}
	if reg.TrialID != "" || reg.EvidenceEligibility != "" {
		t.Fatalf("legacy 对象不得带研究坐标 / 契约词：%+v", reg)
	}
}

func wantResearch(t *testing.T, reg research.Registration, trialID string) {
	t.Helper()
	if reg.Legacy || reg.Unfrozen {
		t.Fatalf("research 对象被误标成 legacy：%+v", reg)
	}
	if reg.RegistrationMode != string(research.RegistrationRetrospectiveReplay) ||
		reg.EvidenceEligibility != string(research.EligibilityResearchOnly) {
		t.Fatalf("research 身份必须取冻结协议原值：%+v", reg)
	}
	if reg.TrialID != trialID {
		t.Fatalf("trial_id = %q, want %q", reg.TrialID, trialID)
	}
	if reg.PromotionEligible {
		t.Fatalf("M0 的 research_only 不得可晋级：%+v", reg)
	}
	if reg.Reason != research.ReasonNotPromotionEligible {
		t.Fatalf("reason = %q, want %q", reg.Reason, research.ReasonNotPromotionEligible)
	}
}

func TestRegistration_LegacyObjectIsMarkedOnEveryReadFace(t *testing.T) {
	s, jobs, arts, parents, _ := newRegistrationServer(t)
	id := seedRun(t, s, jobs, "legacy-run", "completed")
	if _, err := arts.SaveArtifact(t.Context(), artifactOf(t, jobs, id, "completed")); err != nil {
		t.Fatalf("save artifact: %v", err)
	}
	if _, _, err := parents.EnqueueParent(t.Context(), &queue.ParentRecord{
		ID: "parent-legacy", Kind: queue.ParentBatch, IdempotencyKey: "pk-legacy", Total: 1,
		PlanCanonical: `{"kind":"batch","units":1}`,
	}); err != nil {
		t.Fatalf("enqueue parent: %v", err)
	}

	for _, tc := range []struct{ name, path string }{
		{"job", "/api/runs/jobs/" + id},
		{"provenance", "/api/runs/" + id + "/provenance"},
		{"evidence", "/api/runs/" + id + "/evidence"},
		{"evidence-attempts", "/api/runs/" + id + "/evidence-attempts"},
		{"evidence-pack", "/api/runs/" + id + "/evidence-pack"},
		{"parent", "/api/runs/parents/parent-legacy"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, body := do(t, s, http.MethodGet, tc.path, "")
			if code != http.StatusOK {
				t.Fatalf("%s = %d (%s), want 200", tc.path, code, body)
			}
			wantLegacy(t, registrationOf(t, body), research.ReasonNoResearchRegistration)
		})
	}

	// 列表读面逐行带标记。
	code, body := do(t, s, http.MethodGet, "/api/runs/jobs", "")
	if code != http.StatusOK {
		t.Fatalf("list = %d (%s), want 200", code, body)
	}
	var list listBody
	if err := json.Unmarshal([]byte(body), &list); err != nil {
		t.Fatalf("list body: %v\n%s", err, body)
	}
	if len(list.Jobs) == 0 {
		t.Fatalf("list is empty: %s", body)
	}
	for _, job := range list.Jobs {
		wantLegacy(t, job.Registration, research.ReasonNoResearchRegistration)
	}
}

func TestRegistration_ResearchObjectIsNotMislabeled(t *testing.T) {
	s, jobs, _, parents, store := newRegistrationServer(t)
	ctx := t.Context()
	if _, err := store.SaveProtocol(ctx, research.StoredProtocol{
		ProtocolID:  "c3-protocol",
		Version:     research.V1,
		ContentHash: strings.Repeat("a", 64),
		Canonical:   `{}`,
		Protocol: research.ResearchProtocol{
			RegistrationMode:    research.RegistrationRetrospectiveReplay,
			EvidenceEligibility: research.EligibilityResearchOnly,
		},
		FrozenAt: time.Date(2026, 12, 6, 9, 0, 0, 0, time.UTC),
	}); err != nil {
		t.Fatalf("save protocol: %v", err)
	}
	if _, err := store.AppendTrial(ctx, research.Trial{
		ProtocolHash:    strings.Repeat("a", 64),
		ProtocolID:      "c3-protocol",
		ProtocolVersion: research.V1,
		TrialID:         "trial-c3",
		Attempt:         1,
		ParentJobID:     "parent-research",
		Status:          research.TrialStatusSubmitted,
		CreatedAt:       time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC),
	}); err != nil {
		t.Fatalf("append trial: %v", err)
	}

	// 子 run：replay 只记父作业，子 run 靠父作业轴被认成研究对象。
	job, _, err := jobs.Enqueue(ctx, &queue.RunRecord{
		IdempotencyKey: "k-research",
		RequestJSON:    json.RawMessage(runSpecA),
		ParentJobID:    "parent-research",
	})
	if err != nil {
		t.Fatalf("enqueue research child: %v", err)
	}
	code, body := do(t, s, http.MethodGet, "/api/runs/jobs/"+job.ID, "")
	if code != http.StatusOK {
		t.Fatalf("job = %d (%s), want 200", code, body)
	}
	wantResearch(t, registrationOf(t, body), "trial-c3")

	// 父作业读面。
	if _, _, err := parents.EnqueueParent(ctx, &queue.ParentRecord{
		ID: "parent-research", Kind: queue.ParentWalkForward, IdempotencyKey: "pk-research", Total: 3,
		PlanCanonical: `{"kind":"walkforward","units":3}`,
	}); err != nil {
		t.Fatalf("enqueue parent: %v", err)
	}
	code, body = do(t, s, http.MethodGet, "/api/runs/parents/parent-research", "")
	if code != http.StatusOK {
		t.Fatalf("parent = %d (%s), want 200", code, body)
	}
	wantResearch(t, registrationOf(t, body), "trial-c3")

	// 同一批里另一条旧 run 不被顺带标成 research。
	legacyID := submitJob(t, s, "k-legacy-neighbour", runSpecA)
	code, body = do(t, s, http.MethodGet, "/api/runs/jobs/"+legacyID, "")
	if code != http.StatusOK {
		t.Fatalf("legacy neighbour = %d (%s), want 200", code, body)
	}
	wantLegacy(t, registrationOf(t, body), research.ReasonNoResearchRegistration)
}

// failingCoordinateResearchStore 的坐标查询恒失败：模拟研究账本读不到。
type failingCoordinateResearchStore struct {
	research.Store
}

func (failingCoordinateResearchStore) TrialsByCoordinates(context.Context, []string, []string) ([]research.Trial, error) {
	return nil, errors.New("dial tcp: connection refused")
}

func TestRegistration_LedgerFailureKeepsReadFaceReadable(t *testing.T) {
	clock := queue.MemoryOptions{Now: func() time.Time { return baseTime }}
	m := queue.NewMemory(clock)
	s := New(m,
		WithEvidence(queue.NewMemoryEvidence(m, clock)),
		WithResearch(failingCoordinateResearchStore{research.NewMemoryStore()}, nil, nil),
		WithAuthorizer(allowAllAuthorizer{}),
	)
	id := submitJob(t, s, "k-ledger-down", runSpecA)

	code, body := do(t, s, http.MethodGet, "/api/runs/jobs/"+id, "")
	if code != http.StatusOK {
		t.Fatalf("job = %d (%s), want 200（旧读面必须可读）", code, body)
	}
	wantLegacy(t, registrationOf(t, body), research.ReasonLedgerUnreachable)

	code, body = do(t, s, http.MethodGet, "/api/runs/"+id+"/evidence", "")
	if code != http.StatusOK {
		t.Fatalf("evidence = %d (%s), want 200", code, body)
	}
	wantLegacy(t, registrationOf(t, body), research.ReasonLedgerUnreachable)
}

func TestRegistration_WithoutResearchStoreIsConservative(t *testing.T) {
	s, _ := newServer()
	id := submitJob(t, s, "k-no-research", runSpecA)

	code, body := do(t, s, http.MethodGet, "/api/runs/jobs/"+id, "")
	if code != http.StatusOK {
		t.Fatalf("job = %d (%s), want 200", code, body)
	}
	// 「没有研究账本」不等于「这些对象是预注册的」：保守判 legacy，且 reason 可区分。
	wantLegacy(t, registrationOf(t, body), research.ReasonLedgerUnconfigured)
}
