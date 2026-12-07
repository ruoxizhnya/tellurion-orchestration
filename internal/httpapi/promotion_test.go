package httpapi

// V3 M2 T3 · 策略晋级账本三路由的 HTTP 判据（2026-12-07）。
//
// 钉住四件事：
//  1. 复核声明：201 新建 / 200 幂等；agent approved ⇒ 400 `agent_cannot_approve`；
//     同人占两身份 ⇒ 409 `role_separation_violation`；
//  2. 晋级迁移：201 新建 / 200 幂等（同 transition_hash）；跳级 ⇒ 409 `skip_level`；
//     from≠当前 ⇒ 409 `stage_mismatch`；
//  3. 读面：当前态 + 历史 + 各身份最新复核摘要；
//  4. 装配缺席（不装 WithPromotionLedger）⇒ 三条路由不注册（404），不出假读面。

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	cp "github.com/ruoxizhnya/tellurion-contracts/promotion"
	rv "github.com/ruoxizhnya/tellurion-contracts/review"

	"tellurion-orchestration/internal/promotion"
	"tellurion-orchestration/internal/queue"
	"tellurion-orchestration/internal/research"
)

func newPromotionServer(t *testing.T) (*Server, *research.MemoryStore, *queue.MemoryEvidence) {
	t.Helper()
	clock := func() time.Time { return baseTime }
	m := queue.NewMemory(queue.MemoryOptions{Now: clock})
	ev := queue.NewMemoryEvidence(m, queue.MemoryOptions{Now: clock})
	rs := research.NewMemoryStore()
	s := New(m,
		WithAuthorizer(allowAllAuthorizer{}),
		WithEvidence(ev),
		WithResearch(rs, nil, nil),
		WithDefinitionReader(stubDefinitionReader{def: bundleDef}),
		WithPromotionLedger(promotion.NewMemoryStore(promotion.MemoryOptions{Now: clock})),
	)
	return s, rs, ev
}

// promoAttestation 组装一条过 contracts Validate 的声明并编码成请求体
// （body = Attestation JSON，无 exception 字段）。
func promoAttestation(t *testing.T, chain rv.Chain, reviewer string, role rv.Role, decision rv.Decision, exception string) string {
	t.Helper()
	att := rv.Attestation{
		Chain: chain, DefinitionHash: bundleDef, EvidenceID: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		Reviewer: reviewer, Role: role, Decision: decision, DecidedAt: "2026-12-07T00:00:00Z",
	}
	if decision == rv.DecisionApproved || decision == rv.DecisionRejected {
		att.ReportRef = "analytics://" + string(chain) + "/attest"
		att.ReportHash = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	}
	if decision != rv.DecisionApproved {
		att.Reason = "有异议"
	}
	id, err := att.ComputeReviewID()
	if err != nil {
		t.Fatalf("compute review id: %v", err)
	}
	att.ReviewID = id
	raw, err := json.Marshal(att)
	if err != nil {
		t.Fatalf("marshal attestation: %v", err)
	}
	if exception == "" {
		return string(raw)
	}
	return string(raw[:len(raw)-1]) + `,"exception":` + exception + `}`
}

func promoTransitionBody(from, to cp.Stage, actor, reason string) string {
	return `{"definition_hash":"` + bundleDef + `","strategy_ref":"momentum",` +
		`"protocol_id":"m2-bundle","protocol_version":"v1",` +
		`"from":"` + string(from) + `","to":"` + string(to) + `",` +
		`"actor":"` + actor + `","reason":"` + reason + `"}`
}

func TestPromotionReviewEndpoint(t *testing.T) {
	s, _, _ := newPromotionServer(t)

	body := promoAttestation(t, rv.ChainInvestment, "alice", rv.RoleReviewer, rv.DecisionApproved, "")
	code, resp := do(t, s, "POST", "/api/promotions/reviews", body)
	if code != http.StatusCreated {
		t.Fatalf("首写 = %d (body %s)", code, resp)
	}
	// 同 review_id 同载荷 ⇒ 幂等 200。
	code, resp = do(t, s, "POST", "/api/promotions/reviews", body)
	if code != http.StatusOK {
		t.Fatalf("幂等 = %d (body %s)", code, resp)
	}
	// agent approved ⇒ 400 agent_cannot_approve。
	agent := promoAttestation(t, rv.ChainInvestment, "agent:session-1", rv.RoleReviewer, rv.DecisionApproved, "")
	code, resp = do(t, s, "POST", "/api/promotions/reviews", agent)
	if code != http.StatusBadRequest || errorCodeOf(t, resp) != "agent_cannot_approve" {
		t.Fatalf("agent approve = %d %s", code, errorCodeOf(t, resp))
	}
	// 同人占两身份（无例外）⇒ 409 role_separation_violation。
	second := promoAttestation(t, rv.ChainTechnical, "alice", rv.RoleReviewer, rv.DecisionApproved, "")
	code, resp = do(t, s, "POST", "/api/promotions/reviews", second)
	if code != http.StatusConflict || errorCodeOf(t, resp) != "role_separation_violation" {
		t.Fatalf("separation = %d %s", code, errorCodeOf(t, resp))
	}
	// 有限期例外放行（201），过期例外仍拒。
	excepted := promoAttestation(t, rv.ChainTechnical, "bob", rv.RoleReviewer, rv.DecisionRejected,
		`{"reason":"单人时段临时兼任","expires_at":"2026-12-14T00:00:00Z"}`)
	_ = excepted
	// bob 无既有身份：先给一个制造冲突，再带例外放行。
	first := promoAttestation(t, rv.ChainTechnical, "bob", rv.RoleReviewer, rv.DecisionRejected, "")
	if code, resp := do(t, s, "POST", "/api/promotions/reviews", first); code != http.StatusCreated {
		t.Fatalf("bob 首写 = %d (body %s)", code, resp)
	}
	excepted = promoAttestation(t, rv.ChainInvestment, "bob", rv.RoleApprover, rv.DecisionApproved,
		`{"reason":"单人时段临时兼任","expires_at":"2026-12-14T00:00:00Z"}`)
	code, resp = do(t, s, "POST", "/api/promotions/reviews", excepted)
	if code != http.StatusCreated {
		t.Fatalf("有限期例外 = %d (body %s)", code, resp)
	}
	expired := promoAttestation(t, rv.ChainTechnical, "carol", rv.RoleReviewer, rv.DecisionRejected, "")
	if code, resp := do(t, s, "POST", "/api/promotions/reviews", expired); code != http.StatusCreated {
		t.Fatalf("carol 首写 = %d (body %s)", code, resp)
	}
	expiredApprove := promoAttestation(t, rv.ChainInvestment, "carol", rv.RoleApprover, rv.DecisionApproved,
		`{"reason":"过期例外","expires_at":"2026-12-01T00:00:00Z"}`)
	code, resp = do(t, s, "POST", "/api/promotions/reviews", expiredApprove)
	if code != http.StatusConflict || errorCodeOf(t, resp) != "role_separation_violation" {
		t.Fatalf("过期例外 = %d %s", code, errorCodeOf(t, resp))
	}
}

func TestPromotionTransitionEndpoint(t *testing.T) {
	s, rs, _ := newPromotionServer(t)
	saveBundleProtocol(t, rs)

	code, resp := do(t, s, "POST", "/api/promotions/transitions",
		promoTransitionBody(cp.StageDraft, cp.StageResearchReady, "alice", "定义 + 冻结协议齐"))
	if code != http.StatusCreated {
		t.Fatalf("首迁 = %d (body %s)", code, resp)
	}
	// 同 transition_hash 幂等 ⇒ 200。
	code, resp = do(t, s, "POST", "/api/promotions/transitions",
		promoTransitionBody(cp.StageDraft, cp.StageResearchReady, "alice", "定义 + 冻结协议齐"))
	if code != http.StatusOK {
		t.Fatalf("幂等 = %d (body %s)", code, resp)
	}
	// 跳级 ⇒ 409 skip_level。
	code, resp = do(t, s, "POST", "/api/promotions/transitions",
		promoTransitionBody(cp.StageDraft, cp.StageEventValidated, "alice", "想跳级"))
	if code != http.StatusConflict || errorCodeOf(t, resp) != "skip_level" {
		t.Fatalf("skip = %d %s", code, errorCodeOf(t, resp))
	}
	// from≠当前 ⇒ 409 stage_mismatch。
	code, resp = do(t, s, "POST", "/api/promotions/transitions",
		promoTransitionBody(cp.StageChampionCandidate, cp.StageFrozenChampion, "mallory", "乱来"))
	if code != http.StatusConflict || errorCodeOf(t, resp) != "stage_mismatch" {
		t.Fatalf("stage mismatch = %d %s", code, errorCodeOf(t, resp))
	}
	// 相邻回退带 reason ⇒ 放行；缺 reason ⇒ 400。
	code, resp = do(t, s, "POST", "/api/promotions/transitions",
		promoTransitionBody(cp.StageResearchReady, cp.StageDraft, "alice", "协议换版"))
	if code != http.StatusCreated {
		t.Fatalf("回退 = %d (body %s)", code, resp)
	}
	code, _ = do(t, s, "POST", "/api/promotions/transitions",
		promoTransitionBody(cp.StageDraft, cp.StageResearchReady, "alice", "再进"))
	code, resp = do(t, s, "POST", "/api/promotions/transitions", strings.Replace(
		promoTransitionBody(cp.StageResearchReady, cp.StageDraft, "alice", "x"),
		`"reason":"x"`, `"reason":""`, 1))
	if code != http.StatusBadRequest {
		t.Fatalf("回退缺 reason = %d (body %s)", code, resp)
	}
}

func TestPromotionViewEndpoint(t *testing.T) {
	s, rs, _ := newPromotionServer(t)
	saveBundleProtocol(t, rs)
	if code, resp := do(t, s, "POST", "/api/promotions/transitions",
		promoTransitionBody(cp.StageDraft, cp.StageResearchReady, "alice", "推进")); code != http.StatusCreated {
		t.Fatalf("迁移 = %d (body %s)", code, resp)
	}
	if code, resp := do(t, s, "POST", "/api/promotions/reviews",
		promoAttestation(t, rv.ChainInvestment, "alice", rv.RoleReviewer, rv.DecisionApproved, "")); code != http.StatusCreated {
		t.Fatalf("声明 = %d (body %s)", code, resp)
	}

	code, resp := do(t, s, "GET", "/api/promotions/"+bundleDef, "")
	if code != http.StatusOK {
		t.Fatalf("读面 = %d (body %s)", code, resp)
	}
	var view struct {
		CurrentStage  string `json:"current_stage"`
		LadderVersion string `json:"ladder_version"`
		History       []struct {
			Transition struct {
				From string `json:"from"`
				To   string `json:"to"`
			} `json:"transition"`
		} `json:"history"`
		LatestReviews []struct {
			Chain    string `json:"chain"`
			Reviewer string `json:"reviewer"`
			Decision string `json:"decision"`
		} `json:"latest_reviews"`
	}
	if err := json.Unmarshal([]byte(resp), &view); err != nil {
		t.Fatalf("响应不是 promotionView：%v\n%s", err, resp)
	}
	if view.CurrentStage != string(cp.StageResearchReady) || len(view.History) != 1 ||
		view.History[0].Transition.To != string(cp.StageResearchReady) {
		t.Fatalf("当前态/历史不对：%s %+v", view.CurrentStage, view.History)
	}
	if view.LadderVersion != cp.LadderVersion {
		t.Fatalf("ladder_version = %q", view.LadderVersion)
	}
	if len(view.LatestReviews) != 1 || view.LatestReviews[0].Reviewer != "alice" {
		t.Fatalf("复核摘要不对：%+v", view.LatestReviews)
	}

	// 未知定义不是 404：draft 是真实状态。
	code, resp = do(t, s, "GET", "/api/promotions/"+bundleForeign, "")
	if code != http.StatusOK {
		t.Fatalf("未知定义 = %d (body %s)", code, resp)
	}
	if !strings.Contains(resp, `"current_stage":"draft"`) {
		t.Fatalf("未知定义应答 draft：%s", resp)
	}
}

func TestPromotionRoutesUnwired(t *testing.T) {
	// 不装 WithPromotionLedger ⇒ 三条路由不注册（404），不出假读面。
	clock := func() time.Time { return baseTime }
	m := queue.NewMemory(queue.MemoryOptions{Now: clock})
	s := New(m, WithAuthorizer(allowAllAuthorizer{}),
		WithEvidence(queue.NewMemoryEvidence(m, queue.MemoryOptions{Now: clock})),
		WithResearch(research.NewMemoryStore(), nil, nil))
	for _, tc := range []struct{ method, path string }{
		{"POST", "/api/promotions/reviews"},
		{"POST", "/api/promotions/transitions"},
		{"GET", "/api/promotions/" + bundleDef},
	} {
		code, _ := do(t, s, tc.method, tc.path, "{}")
		if code != http.StatusNotFound {
			t.Fatalf("%s %s 未装配应 404，得到 %d", tc.method, tc.path, code)
		}
	}
}
