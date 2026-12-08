package v3m2e2e

// V3 M2 T9（2026-12-08）· 晋级阶梯 / 双重复核 / ForwardPaper 端到端判据腿。
//
// **environment: in-process**：内存 store（research / queue evidence / promotion /
// forwardpaper）+ httptest 直连 httpapi 的完整装配；ForwardPaper 的执行侧用
// fakeRunner（实现 forwardpaper.Runner 端口）注入，**不经 core T8 的 paperday
// 进程**。这是判据腿，不是真栈 e2e：带 DSN 的 PG 腿与 strategy/core 真进程联调
// 不在本单（报告「未做项」如实记录）。
//
// 驱动方式：HTTP 端点为主（三类报告、promotions 两写一读、forward-paper 六条、
// bundle 读面）；store 直写只用于造协议 / trial 夹具（与 T2/T3 测试同风格）。
// 七条用例逐条对应设计 §8 的出口映射行。

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	ce "github.com/ruoxizhnya/tellurion-contracts/evidence"
	cp "github.com/ruoxizhnya/tellurion-contracts/promotion"
	rv "github.com/ruoxizhnya/tellurion-contracts/review"

	"tellurion-orchestration/internal/forwardpaper"
	"tellurion-orchestration/internal/httpapi"
	"tellurion-orchestration/internal/promotion"
	"tellurion-orchestration/internal/queue"
	"tellurion-orchestration/internal/research"
)

// 夹具身份：一律 64 / 32 位小写 hex；时间一律 UTC Z。
var (
	e2eDef        = strings.Repeat("4", 64) // 被晋升的策略定义身份
	e2eForeignDef = strings.Repeat("5", 64) // 别人的定义（负例）
	e2eProto      = strings.Repeat("3", 64) // 冻结协议内容指纹
	e2eReportHash = strings.Repeat("c", 64) // 报告内容指纹
	e2eEvidenceID = strings.Repeat("a", 32) // 复核依据的 bundle 身份占位
)

const (
	e2eStrategyRef      = "momentum-e2e"
	e2eProtocolID       = "m2-e2e"
	e2eProtocolVersion  = "v1"
	e2eDecidedAt        = "2026-12-07T00:00:00Z"
	e2eFPRegisteredAt   = "2026-12-07T09:00:00Z"
	e2eFPStartDay       = "2026-12-08"
	e2eFPSecondDay      = "2026-12-09"
	e2eTransitionActor  = "grace.ops"
	e2eTransitionReason = "按 §3.2 准入行推进"
	e2eRollbackActor    = "grace.ops"
	e2eRollbackReason   = "复核链补证，先回退一步"
)

var e2eBase = time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)

// fakeRunner 是 forwardpaper.Runner 的假执行侧（core T8 进程的替身）：上报的
// metrics 全部低于预注册停止条件阈值（max_drawdown 0.05 < 0.2；data_gap_days
// 0 < 5），所以日循环不触发停止，paper 保持 running 直到显式 complete。
type fakeRunner struct {
	calls int
}

func (r *fakeRunner) RunDay(_ context.Context, _ forwardpaper.Spec, _ string) (forwardpaper.RunRecord, error) {
	r.calls++
	return forwardpaper.RunRecord{Metrics: map[string]float64{
		"max_drawdown":  0.05,
		"data_gap_days": 0,
	}}, nil
}

// newE2EServer 装配全链 in-process 面。withReader=false 时缺 definition reader
// （用例 3 的「unavailable 不降级成 absent」腿）。
func newE2EServer(t *testing.T, withReader bool) (*httpapi.Server, *research.MemoryStore, *queue.MemoryEvidence) {
	t.Helper()
	clock := func() time.Time { return e2eBase }
	m := queue.NewMemory(queue.MemoryOptions{Now: clock})
	ev := queue.NewMemoryEvidence(m, queue.MemoryOptions{Now: clock})
	rs := research.NewMemoryStore()
	opts := []httpapi.Option{
		httpapi.WithAuthorizer(httpapi.NewOpenAuthorizer()),
		httpapi.WithRateLimit(0, 0),
		httpapi.WithEvidence(ev),
		httpapi.WithResearch(rs, nil, nil),
		httpapi.WithPromotionLedger(promotion.NewMemoryStore(promotion.MemoryOptions{Now: clock})),
		httpapi.WithForwardPaper(forwardpaper.NewMemoryStore(), &fakeRunner{}),
	}
	if withReader {
		opts = append(opts, httpapi.WithDefinitionReader(stubReader{}))
	}
	return httpapi.New(m, opts...), rs, ev
}

// stubReader 是 evidencebundle.DefinitionReader 的桩（Definitions 用 stub）：
// 只认 e2eDef 这一版身份。
type stubReader struct{}

func (stubReader) ReadDefinitionHash(_ context.Context, _, definitionHash string) (string, error) {
	if definitionHash == e2eDef {
		return definitionHash, nil
	}
	return "", fmt.Errorf("definition %s not found", definitionHash)
}

// do 直连装配面的 handler（httptest，不经网络）。
func do(t *testing.T, s *httpapi.Server, method, path, body string) (int, string) {
	t.Helper()
	var rd *strings.Reader
	if body != "" {
		rd = strings.NewReader(body)
	} else {
		rd = strings.NewReader("")
	}
	req := httptest.NewRequest(method, path, rd)
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, req)
	return rec.Code, rec.Body.String()
}

func errorCodeOf(t *testing.T, body string) string {
	t.Helper()
	var eb struct {
		Code string `json:"code"`
	}
	if err := json.Unmarshal([]byte(body), &eb); err != nil {
		t.Fatalf("响应不是错误体：%v\n%s", err, body)
	}
	return eb.Code
}

// submitRun 走 HTTP 提交一条 run（202），返回 job_id。
func submitRun(t *testing.T, s *httpapi.Server, key string) string {
	t.Helper()
	code, body := do(t, s, "POST", "/api/runs/jobs",
		fmt.Sprintf(`{"idempotency_key":%q,"run_spec":{"kernel":"default","symbol":"600000.SH"}}`, key))
	if code != http.StatusAccepted {
		t.Fatalf("submit %s = %d (body %s)", key, code, body)
	}
	var sb struct {
		JobID string `json:"job_id"`
	}
	if err := json.Unmarshal([]byte(body), &sb); err != nil {
		t.Fatalf("submit body: %v\n%s", err, body)
	}
	return sb.JobID
}

// saveProtocol / bindTrial 是仅有的 store 直写：造协议与 trial 夹具。
func saveProtocol(t *testing.T, rs *research.MemoryStore) {
	t.Helper()
	if _, err := rs.SaveProtocol(context.Background(), research.StoredProtocol{
		ProtocolID:  e2eProtocolID,
		Version:     e2eProtocolVersion,
		ContentHash: e2eProto,
	}); err != nil {
		t.Fatalf("save protocol: %v", err)
	}
}

func bindTrial(t *testing.T, rs *research.MemoryStore, trialID, runID string) {
	t.Helper()
	if _, err := rs.AppendTrial(context.Background(), research.Trial{
		ProtocolHash:    e2eProto,
		ProtocolID:      e2eProtocolID,
		ProtocolVersion: e2eProtocolVersion,
		TrialID:         trialID,
		Attempt:         1,
		RunID:           runID,
		DefinitionHash:  e2eDef,
		Status:          research.StatusFailed,
		CreatedAt:       e2eBase,
	}); err != nil {
		t.Fatalf("append trial %s: %v", trialID, err)
	}
}

// ---- 报告证据载荷（HTTP 请求体） ----

func e2eDiffBody(def string) string {
	return `{"report_ref":"analytics://diff/r1","report_hash":"` + e2eReportHash + `",` +
		`"conclusion":"inconsistent_attributed","completed":true,"definition_hash":"` + def + `"}`
}

func e2eReviewBody(chain string) string {
	return `{"report_ref":"analytics://` + chain + `/r1","report_hash":"` + e2eReportHash + `",` +
		`"conclusion":"approved","completed":true,"definition_hash":"` + e2eDef + `"}`
}

func e2eShadowBody(runID string) string {
	return `{"baseline_run_id":"run-base","baseline_run_spec_hash":"sha256:base",` +
		`"shadow_spec_hash":"sha256:spec","candidate_run_id":"` + runID + `",` +
		`"candidate_version_hash":"sha256:cand","baseline_version_hash":"sha256:base-v",` +
		`"report_ref":"analytics://shadow/r1","report_hash":"` + strings.Repeat("b", 64) + `",` +
		`"basis":"out_of_sample","complete":true,"metrics_total":5,"metrics_failed":0}`
}

func e2eOOSBody(runID string, passed bool) string {
	return `{"candidate_run_id":"` + runID + `","candidate_version_hash":"sha256:cand",` +
		`"basis":"out_of_sample","report_ref":"core://wfa/r1",` +
		`"report_hash":"` + strings.Repeat("b", 64) + `",` +
		`"completed":true,"passed":` + fmt.Sprintf("%v", passed) + `,` +
		`"windows":8,"isolation_gap_days":8,"train_days":250,"test_days":60,"step_days":60}`
}

// writeLadderEvidence 通过 HTTP 端点写齐 5 类账本证据（跨两条 run，练习聚合）：
// diff / investment / shadow 落 run1，technical / oos 落 run2。
func writeLadderEvidence(t *testing.T, s *httpapi.Server, run1, run2 string, oosPassed bool) {
	t.Helper()
	for _, tc := range []struct{ path, body string }{
		{"/api/runs/jobs/" + run1 + "/batch-event-diff", e2eDiffBody(e2eDef)},
		{"/api/runs/jobs/" + run1 + "/investment-validation", e2eReviewBody("investment")},
		{"/api/runs/jobs/" + run2 + "/technical-validation", e2eReviewBody("technical")},
		{"/api/runs/jobs/" + run1 + "/shadow-comparison", e2eShadowBody(run1)},
		{"/api/runs/jobs/" + run2 + "/oos-evidence", e2eOOSBody(run2, oosPassed)},
	} {
		code, body := do(t, s, "POST", tc.path, tc.body)
		if code != http.StatusCreated {
			t.Fatalf("POST %s = %d, want 201 (body %s)", tc.path, code, body)
		}
	}
}

// attestationBody 组装一条过 contracts Validate 的复核声明（review_id 复算回填）。
func attestationBody(t *testing.T, chain rv.Chain, reviewer string, role rv.Role) string {
	t.Helper()
	att := rv.Attestation{
		Chain: chain, DefinitionHash: e2eDef, EvidenceID: e2eEvidenceID,
		Reviewer: reviewer, Role: role, Decision: rv.DecisionApproved, DecidedAt: e2eDecidedAt,
		ReportRef:  "analytics://" + string(chain) + "/attest",
		ReportHash: strings.Repeat("c", 64),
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
	return string(raw)
}

// recordReviews 落三条复核声明：investment / technical reviewer + approver，
// 三个不同 actor（C-4 身份三元组不得同人）。
func recordReviews(t *testing.T, s *httpapi.Server) {
	t.Helper()
	for _, tc := range []struct {
		chain    rv.Chain
		reviewer string
		role     rv.Role
	}{
		{rv.ChainInvestment, "dana.review", rv.RoleReviewer},
		{rv.ChainTechnical, "elena.tech", rv.RoleReviewer},
		{rv.ChainInvestment, "frank.approve", rv.RoleApprover},
	} {
		code, body := do(t, s, "POST", "/api/promotions/reviews",
			attestationBody(t, tc.chain, tc.reviewer, tc.role))
		if code != http.StatusCreated {
			t.Fatalf("review %s/%s = %d (body %s)", tc.reviewer, tc.role, code, body)
		}
	}
}

// ---- ForwardPaper 驱动（HTTP 端点） ----

func e2eFPSpecBody(paperID string) string {
	return `{"paper_id":"` + paperID + `","definition_hash":"` + e2eDef + `",` +
		`"protocol_ref":"research://protocol/` + e2eProtocolID + `/` + e2eProtocolVersion + `@` + e2eProto + `",` +
		`"account_id":"paper-acct-e2e","universe_ref":"universe://csi300/pit-v1",` +
		`"start_date":"2026-12-08","end_date":"2027-03-31",` +
		`"calendar_ref":"calendar://csi/ashare-v1","cost_model_ref":"fees://ashare/default-v1",` +
		`"risk_policy_ref":"risk://policy/default-v1","baseline_ref":"strategy://baseline/equal-weight-v1",` +
		`"stop_conditions":[{"kind":"max_drawdown","threshold":0.2},{"kind":"data_gap_days","threshold":5}],` +
		`"registered_by":"carol.ops","registered_at":"` + e2eFPRegisteredAt + `"}`
}

// runForwardPaper 走 HTTP 驱动 FP：注册 spec → start → run-day ×2（不触发停止）。
// 返回值不返错误：失败即 Fatal。
func runForwardPaper(t *testing.T, s *httpapi.Server, paperID string) {
	t.Helper()
	code, body := do(t, s, "POST", "/api/forward-paper/specs", e2eFPSpecBody(paperID))
	if code != http.StatusCreated {
		t.Fatalf("fp spec = %d, want 201 (body %s)", code, body)
	}
	code, body = do(t, s, "POST", "/api/forward-paper/"+paperID+"/start", `{"actor":"grace.ops"}`)
	if code != http.StatusOK || !strings.Contains(body, `"state":"running"`) {
		t.Fatalf("fp start = %d (body %s)", code, body)
	}
	for _, day := range []string{e2eFPStartDay, e2eFPSecondDay} {
		code, body = do(t, s, "POST", "/api/forward-paper/"+paperID+"/run-day",
			fmt.Sprintf(`{"trading_day":%q}`, day))
		if code != http.StatusCreated {
			t.Fatalf("fp run-day %s = %d, want 201（fakeRunner 不触发停止）(body %s)", day, code, body)
		}
	}
}

func completeForwardPaper(t *testing.T, s *httpapi.Server, paperID string) {
	t.Helper()
	code, body := do(t, s, "POST", "/api/forward-paper/"+paperID+"/complete", `{"actor":"frank.approve"}`)
	if code != http.StatusOK || !strings.Contains(body, `"state":"completed"`) {
		t.Fatalf("fp complete = %d (body %s)", code, body)
	}
}

// ---- 晋级迁移驱动（HTTP 端点） ----

func e2eTransitionBody(from, to cp.Stage, actor, reason string) string {
	return `{"definition_hash":"` + e2eDef + `","strategy_ref":"` + e2eStrategyRef + `",` +
		`"protocol_id":"` + e2eProtocolID + `","protocol_version":"` + e2eProtocolVersion + `",` +
		`"from":"` + string(from) + `","to":"` + string(to) + `",` +
		`"actor":"` + actor + `","reason":"` + reason + `"}`
}

// stepTransition 执行一步相邻迁移并断言 201（首写）。
func stepTransition(t *testing.T, s *httpapi.Server, from, to cp.Stage, actor, reason string) {
	t.Helper()
	code, body := do(t, s, "POST", "/api/promotions/transitions",
		e2eTransitionBody(from, to, actor, reason))
	if code != http.StatusCreated {
		t.Fatalf("transition %s→%s = %d, want 201 (body %s)", from, to, code, body)
	}
}

// setupFixture 造夹具：协议 + 两条 trial（definition_hash 绑定）。
func setupFixture(t *testing.T, s *httpapi.Server, rs *research.MemoryStore) (string, string) {
	t.Helper()
	saveProtocol(t, rs)
	run1 := submitRun(t, s, "e2e-run-1")
	run2 := submitRun(t, s, "e2e-run-2")
	bindTrial(t, rs, "t-e2e-1", run1)
	bindTrial(t, rs, "t-e2e-2", run2)
	return run1, run2
}

// climbTo 把阶梯从 draft 推进到 upto（含），逐级 201。
func climbTo(t *testing.T, s *httpapi.Server, upto cp.Stage) {
	t.Helper()
	ladder := []cp.Stage{
		cp.StageResearchReady, cp.StageEventValidated, cp.StageIndependentlyChallenged,
		cp.StageShadow, cp.StageForwardPaper, cp.StageChampionCandidate, cp.StageFrozenChampion,
	}
	from := cp.StageDraft
	for _, to := range ladder {
		stepTransition(t, s, from, to, e2eTransitionActor, e2eTransitionReason)
		if to == upto {
			return
		}
		from = to
	}
	t.Fatalf("ladder 未包含目标阶段 %s", upto)
}

func bundlePath() string {
	return fmt.Sprintf("/api/evidence-bundles/%s?strategy_ref=%s&protocol_id=%s&protocol_version=%s",
		e2eDef, e2eStrategyRef, e2eProtocolID, e2eProtocolVersion)
}

// ---- 用例 1：全链正向路径 ----

func TestV3M2FullLadderHappyPath(t *testing.T) {
	s, rs, _ := newE2EServer(t, true)
	run1, run2 := setupFixture(t, s, rs)
	writeLadderEvidence(t, s, run1, run2, true)
	recordReviews(t, s)

	// FP：注册 → start → run-day ×2（fakeRunner 上报 metrics 不触发停止，
	// paper 保持 running）。
	runForwardPaper(t, s, "fp-e2e-1")

	// 逐级 transitions，全部 201：
	//   draft → … → shadow（账本证据判据）；
	//   shadow → forward_paper（FP running = active ⇒ 放行）；
	//   forward_paper → champion_candidate 必须在 FP complete 之后（T7 判据）；
	//   champion_candidate → frozen_champion（本腿只放行迁移；冻结归 strategy）。
	climbTo(t, s, cp.StageShadow)
	stepTransition(t, s, cp.StageShadow, cp.StageForwardPaper, e2eTransitionActor, e2eTransitionReason)
	completeForwardPaper(t, s, "fp-e2e-1")
	stepTransition(t, s, cp.StageForwardPaper, cp.StageChampionCandidate, e2eTransitionActor, e2eTransitionReason)
	stepTransition(t, s, cp.StageChampionCandidate, cp.StageFrozenChampion, e2eTransitionActor, e2eTransitionReason)

	// 读面：current_stage=frozen_champion，history 7 行。
	code, body := do(t, s, "GET", "/api/promotions/"+e2eDef, "")
	if code != http.StatusOK {
		t.Fatalf("promotion read = %d (body %s)", code, body)
	}
	var view struct {
		CurrentStage string `json:"current_stage"`
		History      []struct {
			Transition struct {
				From   string `json:"from"`
				To     string `json:"to"`
				Reason string `json:"reason"`
			} `json:"transition"`
		} `json:"history"`
	}
	if err := json.Unmarshal([]byte(body), &view); err != nil {
		t.Fatalf("响应不是 promotionView：%v\n%s", err, body)
	}
	if view.CurrentStage != string(cp.StageFrozenChampion) {
		t.Fatalf("current_stage = %s, want frozen_champion", view.CurrentStage)
	}
	if len(view.History) != 7 {
		t.Fatalf("history = %d 行, want 7（8 级阶梯 7 步）：%s", len(view.History), body)
	}
	var evRow *string
	for i := range view.History {
		to := view.History[i].Transition.To
		if to == string(cp.StageEventValidated) {
			r := view.History[i].Transition.Reason
			evRow = &r
		}
	}
	if evRow == nil {
		t.Fatalf("history 缺 event_validated 行：%s", body)
	}
	// C-3：event_validated 的迁移行 reason 必须带内核的真实地位（已注册、未获权威）。
	if !strings.Contains(*evRow, "event_kernel=registered_not_authoritative") {
		t.Fatalf("event_validated 行 reason 缺 event_kernel=registered_not_authoritative：%q", *evRow)
	}
}

// ---- 用例 2：缺证据阻断晋级（逐项点名） ----

func TestV3M2MissingEvidenceBlocksPromotion(t *testing.T) {
	s, rs, _ := newE2EServer(t, true)
	saveProtocol(t, rs)
	run1 := submitRun(t, s, "e2e-missing-1")
	bindTrial(t, rs, "t-e2e-m1", run1)

	// 破坏验证③的常态断言：差异结论不在闭集（unattributed 不可入账）⇒ 400，
	// 差异不得被吞成 consistent。
	code, body := do(t, s, "POST", "/api/runs/jobs/"+run1+"/batch-event-diff",
		strings.Replace(e2eDiffBody(e2eDef), `"conclusion":"inconsistent_attributed"`,
			`"conclusion":"inconsistent_unattributed"`, 1))
	if code != http.StatusBadRequest || errorCodeOf(t, body) != "invalid_params" {
		t.Fatalf("闭集外 diff 结论 = %d %s, want 400 invalid_params (body %s)", code, errorCodeOf(t, body), body)
	}

	// 只写 investment 报告：technical 与 diff 均缺席。
	code, body = do(t, s, "POST", "/api/runs/jobs/"+run1+"/investment-validation", e2eReviewBody("investment"))
	if code != http.StatusCreated {
		t.Fatalf("investment report = %d (body %s)", code, body)
	}

	stepTransition(t, s, cp.StageDraft, cp.StageResearchReady, e2eTransitionActor, e2eTransitionReason)

	// 不写 diff ⇒ event_validated 409 missing_evidence，点名 batch_event_diff。
	code, body = do(t, s, "POST", "/api/promotions/transitions",
		e2eTransitionBody(cp.StageResearchReady, cp.StageEventValidated, e2eTransitionActor, e2eTransitionReason))
	if code != http.StatusConflict || errorCodeOf(t, body) != "missing_evidence" {
		t.Fatalf("event_validated = %d %s, want 409 missing_evidence (body %s)", code, errorCodeOf(t, body), body)
	}
	if !strings.Contains(body, "batch_event_diff") {
		t.Fatalf("错误体必须点名 batch_event_diff：%s", body)
	}

	// 补上 diff（technical 仍缺席）：event_validated 放行（201），确认阻断只来自缺席项。
	code, body = do(t, s, "POST", "/api/runs/jobs/"+run1+"/batch-event-diff", e2eDiffBody(e2eDef))
	if code != http.StatusCreated {
		t.Fatalf("diff report = %d (body %s)", code, body)
	}
	stepTransition(t, s, cp.StageResearchReady, cp.StageEventValidated, e2eTransitionActor, e2eTransitionReason)

	// 不写 technical ⇒ independently_challenged 409 missing_evidence，点名 technical_validation。
	code, body = do(t, s, "POST", "/api/promotions/transitions",
		e2eTransitionBody(cp.StageEventValidated, cp.StageIndependentlyChallenged, e2eTransitionActor, e2eTransitionReason))
	if code != http.StatusConflict || errorCodeOf(t, body) != "missing_evidence" {
		t.Fatalf("independently_challenged = %d %s, want 409 missing_evidence (body %s)", code, errorCodeOf(t, body), body)
	}
	if !strings.Contains(body, "technical_validation") {
		t.Fatalf("错误体必须点名 technical_validation：%s", body)
	}
}

// ---- 用例 3：unavailable 不降级成 absent ----

func TestV3M2UnavailableIsNotAbsent(t *testing.T) {
	// definition reader 未装配的 server。
	s, rs, _ := newE2EServer(t, false)
	run1, run2 := setupFixture(t, s, rs)
	writeLadderEvidence(t, s, run1, run2, true)
	recordReviews(t, s)

	// bundle 读面：strategy_identity = unavailable + definition_reader_unwired
	//（不伪造 present，也不降级成 absent）。
	code, body := do(t, s, "GET", bundlePath(), "")
	if code != http.StatusOK {
		t.Fatalf("bundle = %d (body %s)", code, body)
	}
	var bundle ce.Bundle
	if err := json.Unmarshal([]byte(body), &bundle); err != nil {
		t.Fatalf("响应不是 Bundle：%v\n%s", err, body)
	}
	foundIdentity := false
	for _, item := range bundle.Items {
		if item.Class == ce.ClassStrategyIdentity {
			foundIdentity = true
			if item.Status != ce.StatusUnavailable || !strings.Contains(item.Reason, "definition_reader_unwired") {
				t.Fatalf("strategy_identity = %s/%s, want unavailable/definition_reader_unwired", item.Status, item.Reason)
			}
		}
	}
	if !foundIdentity {
		t.Fatalf("bundle 缺 strategy_identity 条目：%s", body)
	}

	// identity 不阻断账本证据判据：推进到 shadow 的每一步都按账本证据判 ⇒ 全 201。
	climbTo(t, s, cp.StageShadow)

	// FP active（running）⇒ →forward_paper 放行；随后 complete。
	runForwardPaper(t, s, "fp-e2e-u")
	stepTransition(t, s, cp.StageShadow, cp.StageForwardPaper, e2eTransitionActor, e2eTransitionReason)
	completeForwardPaper(t, s, "fp-e2e-u")

	// champion_candidate：coverage=unavailable（有类目读不到）⇒ 409 missing_evidence。
	code, body = do(t, s, "POST", "/api/promotions/transitions",
		e2eTransitionBody(cp.StageForwardPaper, cp.StageChampionCandidate, e2eTransitionActor, e2eTransitionReason))
	if code != http.StatusConflict || errorCodeOf(t, body) != "missing_evidence" {
		t.Fatalf("champion_candidate = %d %s, want 409 missing_evidence (body %s)", code, errorCodeOf(t, body), body)
	}
	if !strings.Contains(body, "coverage=unavailable") {
		t.Fatalf("错误体必须点名 coverage=unavailable：%s", body)
	}
}

// ---- 用例 4：ForwardPaper 门禁接在晋级上 ----

func TestV3M2ForwardPaperGateOnPromotion(t *testing.T) {
	s, rs, _ := newE2EServer(t, true)
	run1, run2 := setupFixture(t, s, rs)
	writeLadderEvidence(t, s, run1, run2, true)
	recordReviews(t, s)
	runForwardPaper(t, s, "fp-e2e-g")
	climbTo(t, s, cp.StageForwardPaper) // FP running ⇒ →forward_paper 放行

	// FP running（未完成）⇒ →champion_candidate 409 forward_paper_not_finished。
	code, body := do(t, s, "POST", "/api/promotions/transitions",
		e2eTransitionBody(cp.StageForwardPaper, cp.StageChampionCandidate, e2eTransitionActor, e2eTransitionReason))
	if code != http.StatusConflict || errorCodeOf(t, body) != "forward_paper_not_finished" {
		t.Fatalf("champion while running = %d %s, want 409 forward_paper_not_finished (body %s)",
			code, errorCodeOf(t, body), body)
	}

	// complete 后放行。
	completeForwardPaper(t, s, "fp-e2e-g")
	stepTransition(t, s, cp.StageForwardPaper, cp.StageChampionCandidate, e2eTransitionActor, e2eTransitionReason)
}

// ---- 用例 5：回退不吞旧证据 ----

func TestV3M2RollbackKeepsOldEvidenceReadable(t *testing.T) {
	s, rs, _ := newE2EServer(t, true)
	run1, run2 := setupFixture(t, s, rs)
	writeLadderEvidence(t, s, run1, run2, true)
	recordReviews(t, s)
	climbTo(t, s, cp.StageShadow)

	// 回退前 bundle 读面（旧证据的基线快照）。
	code, before := do(t, s, "GET", bundlePath(), "")
	if code != http.StatusOK {
		t.Fatalf("bundle before rollback = %d (body %s)", code, before)
	}

	// 回退一步（带 actor / reason）⇒ 成功。
	code, body := do(t, s, "POST", "/api/promotions/transitions",
		e2eTransitionBody(cp.StageShadow, cp.StageIndependentlyChallenged, e2eRollbackActor, e2eRollbackReason))
	if code != http.StatusCreated {
		t.Fatalf("rollback = %d, want 201 (body %s)", code, body)
	}

	// 回退后 bundle 各类条目与回退前逐字段一致（旧证据不因回退消失）。
	code, after := do(t, s, "GET", bundlePath(), "")
	if code != http.StatusOK {
		t.Fatalf("bundle after rollback = %d (body %s)", code, after)
	}
	if before != after {
		t.Fatalf("回退后 bundle 读面变化（旧证据被吞）：\nbefore=%s\nafter=%s", before, after)
	}

	// 账本：回退行在案，当前态回退一级、历史 5 行。
	code, body = do(t, s, "GET", "/api/promotions/"+e2eDef, "")
	if code != http.StatusOK {
		t.Fatalf("promotion read = %d (body %s)", code, body)
	}
	var view struct {
		CurrentStage string `json:"current_stage"`
		History      []struct {
			Transition struct {
				From   string `json:"from"`
				To     string `json:"to"`
				Actor  string `json:"actor"`
				Reason string `json:"reason"`
			} `json:"transition"`
		} `json:"history"`
	}
	if err := json.Unmarshal([]byte(body), &view); err != nil {
		t.Fatalf("响应不是 promotionView：%v\n%s", err, body)
	}
	if view.CurrentStage != string(cp.StageIndependentlyChallenged) || len(view.History) != 5 {
		t.Fatalf("回退后账本 = %s / %d 行, want independently_challenged / 5：%s",
			view.CurrentStage, len(view.History), body)
	}
	last := view.History[len(view.History)-1].Transition
	if last.From != string(cp.StageShadow) || last.To != string(cp.StageIndependentlyChallenged) ||
		last.Actor != e2eRollbackActor || last.Reason != e2eRollbackReason {
		t.Fatalf("回退行不完整：%+v", last)
	}
}

// ---- 用例 6：跳级一律拒 ----

func TestV3M2SkipLevelRejected(t *testing.T) {
	s, rs, _ := newE2EServer(t, true)
	saveProtocol(t, rs)
	run1 := submitRun(t, s, "e2e-skip-1")
	bindTrial(t, rs, "t-e2e-s1", run1)

	// draft → shadow 直跳 ⇒ 409 skip_level（阶梯没有破例通道）。
	code, body := do(t, s, "POST", "/api/promotions/transitions",
		e2eTransitionBody(cp.StageDraft, cp.StageShadow, e2eTransitionActor, "想一步到位"))
	if code != http.StatusConflict || errorCodeOf(t, body) != "skip_level" {
		t.Fatalf("skip level = %d %s, want 409 skip_level (body %s)", code, errorCodeOf(t, body), body)
	}
}

// ---- 用例 7：负结论下平台面照常（不 5xx） ----

func TestV3M2NegativeConclusionStillValidPlatform(t *testing.T) {
	s, rs, _ := newE2EServer(t, true)
	run1, run2 := setupFixture(t, s, rs)
	// OOS passed=false：平台正常记录一条**失败**证据（completed=true 才是半成品判据）。
	writeLadderEvidence(t, s, run1, run2, false)
	recordReviews(t, s)
	climbTo(t, s, cp.StageShadow)
	runForwardPaper(t, s, "fp-e2e-n")
	stepTransition(t, s, cp.StageShadow, cp.StageForwardPaper, e2eTransitionActor, e2eTransitionReason)
	completeForwardPaper(t, s, "fp-e2e-n")

	// champion_candidate 409 missing_evidence，点名 oos_conclusion（passed=false）。
	// 平台面不报错、不 5xx：负结论是合法读面。
	code, body := do(t, s, "POST", "/api/promotions/transitions",
		e2eTransitionBody(cp.StageForwardPaper, cp.StageChampionCandidate, e2eTransitionActor, e2eTransitionReason))
	if code != http.StatusConflict || errorCodeOf(t, body) != "missing_evidence" {
		t.Fatalf("champion on failed OOS = %d %s, want 409 missing_evidence（不得 5xx）(body %s)",
			code, errorCodeOf(t, body), body)
	}
	if !strings.Contains(body, "oos_conclusion") {
		t.Fatalf("错误体必须点名 oos_conclusion：%s", body)
	}
	if strings.Contains(body, "internal") {
		t.Fatalf("负结论不得塌成 500 internal：%s", body)
	}

	// 读面照常：bundle 与 promotion 读端点仍 200。
	if code, _ := do(t, s, "GET", bundlePath(), ""); code != http.StatusOK {
		t.Fatalf("负结论下 bundle 读面 = %d, want 200", code)
	}
	if code, _ := do(t, s, "GET", "/api/promotions/"+e2eDef, ""); code != http.StatusOK {
		t.Fatalf("负结论下 promotion 读面 = %d, want 200", code)
	}
}
