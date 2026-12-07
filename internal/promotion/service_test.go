package promotion

// V3 M2 T3 · 晋级账本服务层的判据用例（2026-12-07）。
//
// 覆盖验收单全部十类：research_ready 正常晋升、event_validated 缺 diff 拒且点名、
// 两链 reviewer 同人拒、approver 与 reviewer 同人拒 champion、跳级 skip_level、
// from≠当前 stage_mismatch、回退缺 reason 拒、分离 + 有限期例外放行、agent approved
// 400、同 transition_hash 幂等。forward_paper fail-closed 与 shadow 准入一并钉住。
//
// 不可达级（forward_paper / champion_candidate / frozen_champion）的准入用例通过
// store 直接种子迁移行制造当前态——T7 施工后这些种子会被真实链路取代，判据不变。

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	cp "github.com/ruoxizhnya/tellurion-contracts/promotion"
	rv "github.com/ruoxizhnya/tellurion-contracts/review"

	"tellurion-orchestration/internal/queue"
	"tellurion-orchestration/internal/research"
)

const (
	def         = "1111111111111111111111111111111111111111111111111111111111111111"
	defForeign  = "2222222222222222222222222222222222222222222222222222222222222222"
	protoHash   = "3333333333333333333333333333333333333333333333333333333333333333"
	reportHash  = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	evID32      = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	baseTimeStr = "2026-12-07T00:00:00Z"
	hex64       = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"
)

var baseTime = time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)

// harness 是一张干净的账本 + 研究账本 + 证据账本 + 定义读面。
type harness struct {
	svc  *Service
	rs   *research.MemoryStore
	ev   *queue.MemoryEvidence
	st   *MemoryStore
	run1 string
	run2 string
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	clock := func() time.Time { return baseTime }
	m := queue.NewMemory(queue.MemoryOptions{Now: clock})
	ev := queue.NewMemoryEvidence(m, queue.MemoryOptions{Now: clock})
	rs := research.NewMemoryStore()
	st := NewMemoryStore(MemoryOptions{Now: clock})
	svc := New(Deps{
		Store:       st,
		Research:    rs,
		Evidence:    ev,
		Definitions: stubReader{},
		Now:         clock,
	})
	if _, err := rs.SaveProtocol(context.Background(), research.StoredProtocol{
		ProtocolID: "m2-promo", Version: "v1", ContentHash: protoHash,
	}); err != nil {
		t.Fatalf("save protocol: %v", err)
	}
	run1 := submitRun(t, m, "promo-run-1")
	run2 := submitRun(t, m, "promo-run-2")
	bindTrial(t, rs, "t1", run1, def)
	bindTrial(t, rs, "t2", run2, def)
	return &harness{svc: svc, rs: rs, ev: ev, st: st, run1: run1, run2: run2}
}

func submitRun(t *testing.T, m *queue.Memory, key string) string {
	t.Helper()
	spec := json.RawMessage(`{"kernel":"default","engine_version":"1.0.0","strategy_ref":"s"}`)
	job, _, err := m.Enqueue(context.Background(), &queue.RunRecord{IdempotencyKey: key, RequestJSON: spec})
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	return job.ID
}

func bindTrial(t *testing.T, rs *research.MemoryStore, trialID, runID, defHash string) {
	t.Helper()
	if _, err := rs.AppendTrial(context.Background(), research.Trial{
		ProtocolHash: protoHash, ProtocolID: "m2-promo", ProtocolVersion: "v1",
		TrialID: trialID, Attempt: 1, RunID: runID, DefinitionHash: defHash,
		Status: research.StatusFailed, CreatedAt: baseTime,
	}); err != nil {
		t.Fatalf("append trial: %v", err)
	}
}

type stubReader struct{}

func (stubReader) ReadDefinitionHash(_ context.Context, _, definitionHash string) (string, error) {
	return definitionHash, nil
}

func saveRow(t *testing.T, h *harness, runID string, kind queue.EvidenceKind, payload string) {
	t.Helper()
	if _, err := h.ev.SaveEvidence(context.Background(), &queue.EvidenceRecord{
		Kind: kind, RunID: runID, Payload: json.RawMessage(payload),
	}); err != nil {
		t.Fatalf("save %s: %v", kind, err)
	}
}

func diffBody(conclusion string) string {
	return `{"report_ref":"analytics://diff/r1","report_hash":"` + reportHash + `",` +
		`"conclusion":"` + conclusion + `","completed":true,"definition_hash":"` + def + `"}`
}

func reviewReportBody(kind, conclusion string) string {
	return `{"report_ref":"analytics://` + kind + `/r1","report_hash":"` + reportHash + `",` +
		`"conclusion":"` + conclusion + `","completed":true,"definition_hash":"` + def + `"}`
}

func shadowBody(runID string) string {
	return `{"candidate_run_id":"` + runID + `","baseline_run_id":"run-base",` +
		`"baseline_run_spec_hash":"sha256:base","shadow_spec_hash":"sha256:spec",` +
		`"candidate_version_hash":"sha256:cand","baseline_version_hash":"sha256:base-v",` +
		`"report_ref":"analytics://shadow/r1","report_hash":"` + reportHash + `",` +
		`"basis":"out_of_sample","complete":true,"metrics_total":5,"metrics_failed":0}`
}

func oosBody(runID string, passed bool) string {
	return `{"candidate_run_id":"` + runID + `","candidate_version_hash":"sha256:cand",` +
		`"basis":"out_of_sample","report_ref":"core://wfa/r1","report_hash":"` + reportHash + `",` +
		`"completed":true,"passed":` + fmt.Sprintf("%t", passed) +
		`,"windows":8,"isolation_gap_days":8,"train_days":250,"test_days":60,"step_days":60}`
}

// mkAttest 组装一条通过 contracts Validate 的复核声明（review_id 内容派生）。
func mkAttest(t *testing.T, chain rv.Chain, reviewer string, role rv.Role, decision rv.Decision) rv.Attestation {
	t.Helper()
	att := rv.Attestation{
		Chain: chain, DefinitionHash: def, EvidenceID: evID32,
		Reviewer: reviewer, Role: role, Decision: decision, DecidedAt: baseTimeStr,
	}
	if decision == rv.DecisionApproved || decision == rv.DecisionRejected {
		att.ReportRef = "analytics://" + string(chain) + "/attest"
		att.ReportHash = hex64
	}
	if decision == rv.DecisionRejected || decision == rv.DecisionIncomplete {
		att.Reason = "有异议"
	}
	if decision == rv.DecisionChallenged {
		att.Reason = "有挑战"
		att.ChallengeRefs = []string{"analytics://challenge/1"}
	}
	id, err := att.ComputeReviewID()
	if err != nil {
		t.Fatalf("compute review id: %v", err)
	}
	att.ReviewID = id
	return att
}

func req(from, to cp.Stage, actor, reason string) TransitionRequest {
	return TransitionRequest{
		DefinitionHash: def, StrategyRef: "momentum",
		ProtocolID: "m2-promo", ProtocolVersion: "v1",
		From: from, To: to, Actor: actor, Reason: reason,
	}
}

// advance 走一步正常前迁（断言成功），供铺路用。
func advance(t *testing.T, h *harness, from, to cp.Stage) {
	t.Helper()
	if _, created, err := h.svc.ApplyTransition(context.Background(), req(from, to, "alice", "按判据推进")); err != nil {
		t.Fatalf("advance %s→%s: %v", from, to, err)
	} else if !created {
		t.Fatalf("advance %s→%s: expected created", from, to)
	}
}

// seedTransition 绕过服务层直接落一条迁移行（制造不可达级的当前态）。
func seedTransition(t *testing.T, h *harness, from, to cp.Stage) {
	t.Helper()
	tr := cp.Transition{
		DefinitionHash: def, From: from, To: to, Actor: "t7-era", Reason: "历史行（种子）",
		EvidenceID: evID32, EvidenceHash: hex64,
		EvidenceRefs: []string{"research://protocol/m2-promo/v1@" + protoHash},
		DecidedAt:    baseTimeStr,
	}
	hash, err := tr.ContentHash()
	if err != nil {
		t.Fatalf("seed content hash: %v", err)
	}
	if _, err := h.st.AppendTransition(context.Background(), TransitionRecord{
		LadderVersion: cp.LadderVersion, TransitionHash: hash, Transition: tr,
	}); err != nil {
		t.Fatalf("seed transition: %v", err)
	}
}

func stageOf(t *testing.T, h *harness) cp.Stage {
	t.Helper()
	stage, _, err := h.svc.CurrentStage(context.Background(), def)
	if err != nil {
		t.Fatalf("current stage: %v", err)
	}
	return stage
}

// 至 independently_challenged 的完整诚实链路（diff + 双链 approved 报告 + 两链 approved 声明）。
func pathToChallenged(t *testing.T, h *harness) {
	t.Helper()
	saveRow(t, h, h.run1, queue.EvidenceKindBatchEventDiff, diffBody(queue.DiffConsistent))
	saveRow(t, h, h.run2, queue.EvidenceKindInvestmentValidation, reviewReportBody("investment", queue.ReviewApproved))
	saveRow(t, h, h.run2, queue.EvidenceKindTechnicalValidation, reviewReportBody("technical", queue.ReviewApproved))
	for _, att := range []rv.Attestation{
		mkAttest(t, rv.ChainInvestment, "alice", rv.RoleReviewer, rv.DecisionApproved),
		mkAttest(t, rv.ChainTechnical, "bob", rv.RoleReviewer, rv.DecisionApproved),
	} {
		if created, err := h.svc.RecordReview(context.Background(), att, nil); err != nil || !created {
			t.Fatalf("record review %s: created=%v err=%v", att.Reviewer, created, err)
		}
	}
	advance(t, h, cp.StageDraft, cp.StageResearchReady)
	advance(t, h, cp.StageResearchReady, cp.StageEventValidated)
	advance(t, h, cp.StageEventValidated, cp.StageIndependentlyChallenged)
}

func TestResearchReadyPromotesFromDraft(t *testing.T) {
	h := newHarness(t)
	tr, created, err := h.svc.ApplyTransition(context.Background(), req(cp.StageDraft, cp.StageResearchReady, "alice", "定义 + 冻结协议齐"))
	if err != nil {
		t.Fatalf("research_ready: %v", err)
	}
	if !created || stageOf(t, h) != cp.StageResearchReady {
		t.Fatalf("created=%v stage=%s", created, stageOf(t, h))
	}
	if tr.EvidenceID == "" || tr.EvidenceHash == "" || len(tr.EvidenceRefs) == 0 {
		t.Fatalf("证据身份缺失：%+v", tr)
	}
	hasProtocol := false
	for _, ref := range tr.EvidenceRefs {
		if strings.Contains(ref, "research://protocol/") {
			hasProtocol = true
		}
	}
	if !hasProtocol {
		t.Fatalf("协议坐标应在 refs 里：%v", tr.EvidenceRefs)
	}
}

func TestEventValidatedRequiresDiffAndWritesEventKernelAbsent(t *testing.T) {
	h := newHarness(t)
	advance(t, h, cp.StageDraft, cp.StageResearchReady)

	// 缺 diff ⇒ 409 missing_evidence 且点名 batch_event_diff。
	_, _, err := h.svc.ApplyTransition(context.Background(), req(cp.StageResearchReady, cp.StageEventValidated, "alice", "推进"))
	if err == nil || !strings.Contains(err.Error(), "batch_event_diff") {
		t.Fatalf("缺 diff 应点名 batch_event_diff，得到 %v", err)
	}
	// inconclusive 可入账但不得据此晋级。
	saveRow(t, h, h.run1, queue.EvidenceKindBatchEventDiff, diffBody(queue.DiffInconclusive))
	_, _, err = h.svc.ApplyTransition(context.Background(), req(cp.StageResearchReady, cp.StageEventValidated, "alice", "推进"))
	if err == nil || !strings.Contains(err.Error(), "inconclusive") {
		t.Fatalf("inconclusive 应被点名拒，得到 %v", err)
	}
	// consistent ⇒ 放行，且 reason 固定写 event_kernel=absent（C-3）。
	saveRow(t, h, h.run1, queue.EvidenceKindBatchEventDiff, diffBody(queue.DiffConsistent))
	tr, created, err := h.svc.ApplyTransition(context.Background(), req(cp.StageResearchReady, cp.StageEventValidated, "alice", "推进"))
	if err != nil || !created {
		t.Fatalf("consistent 应放行：%v", err)
	}
	if !strings.Contains(tr.Reason, "event_kernel=absent") {
		t.Fatalf("C-3：reason 必须含 event_kernel=absent：%q", tr.Reason)
	}
}

func TestChallengedRequiresDistinctReviewers(t *testing.T) {
	h := newHarness(t)
	saveRow(t, h, h.run1, queue.EvidenceKindBatchEventDiff, diffBody(queue.DiffConsistent))
	saveRow(t, h, h.run2, queue.EvidenceKindInvestmentValidation, reviewReportBody("investment", queue.ReviewApproved))
	saveRow(t, h, h.run2, queue.EvidenceKindTechnicalValidation, reviewReportBody("technical", queue.ReviewApproved))
	// 两链 reviewer 同人：RecordReview 直接拒（C-4 分离）。
	if _, err := h.svc.RecordReview(context.Background(), mkAttest(t, rv.ChainInvestment, "alice", rv.RoleReviewer, rv.DecisionApproved), nil); err != nil {
		t.Fatalf("investment review: %v", err)
	}
	_, err := h.svc.RecordReview(context.Background(), mkAttest(t, rv.ChainTechnical, "alice", rv.RoleReviewer, rv.DecisionApproved), nil)
	if err == nil {
		t.Fatalf("同人占两链应被拒")
	}
	// 换人后仍缺声明的链 ⇒ 迁移点名。
	advance(t, h, cp.StageDraft, cp.StageResearchReady)
	advance(t, h, cp.StageResearchReady, cp.StageEventValidated)
	_, _, err = h.svc.ApplyTransition(context.Background(), req(cp.StageEventValidated, cp.StageIndependentlyChallenged, "alice", "推进"))
	if err == nil || !strings.Contains(err.Error(), "technical") {
		t.Fatalf("缺 technical 声明应点名，得到 %v", err)
	}
	// 两链不同人且都 approved ⇒ 放行。
	if _, err := h.svc.RecordReview(context.Background(), mkAttest(t, rv.ChainTechnical, "bob", rv.RoleReviewer, rv.DecisionApproved), nil); err != nil {
		t.Fatalf("technical review bob: %v", err)
	}
	if _, _, err := h.svc.ApplyTransition(context.Background(), req(cp.StageEventValidated, cp.StageIndependentlyChallenged, "alice", "推进")); err != nil {
		t.Fatalf("不同人应放行：%v", err)
	}
}

func TestChampionCandidateRejectsApproverSameAsReviewer(t *testing.T) {
	h := newHarness(t)
	pathToChallenged(t, h)
	saveRow(t, h, h.run1, queue.EvidenceKindShadowComparison, shadowBody(h.run1))
	saveRow(t, h, h.run2, queue.EvidenceKindOOS, oosBody(h.run2, true))
	advance(t, h, cp.StageIndependentlyChallenged, cp.StageShadow)
	// T7 未施工 ⇒ forward_paper 不可经真实链路到达；champion 准入用种子迁移行
	// 制造当前态（T7 施工后这些种子会被真实链路取代，判据不变）。
	seedTransition(t, h, cp.StageShadow, cp.StageForwardPaper)
	// approver 与 investment reviewer 同人（alice）：直接入账种子行，绕过服务层
	// 分离闸——模拟「历史遗留的同人声明」。
	same := mkAttest(t, rv.ChainInvestment, "alice", rv.RoleApprover, rv.DecisionApproved)
	if _, err := h.st.AppendReview(context.Background(), ReviewRecord{Attestation: same}); err != nil {
		t.Fatalf("seed approver: %v", err)
	}
	_, _, err := h.svc.ApplyTransition(context.Background(), req(cp.StageForwardPaper, cp.StageChampionCandidate, "alice", "推进"))
	if err == nil {
		t.Fatalf("approver 与 reviewer 同人应拒")
	}
	// approver 与两链 reviewer 都不同人 ⇒ 放行。
	other := mkAttest(t, rv.ChainInvestment, "carol", rv.RoleApprover, rv.DecisionApproved)
	if _, err := h.svc.RecordReview(context.Background(), other, nil); err != nil {
		t.Fatalf("carol approver: %v", err)
	}
	if _, created, err := h.svc.ApplyTransition(context.Background(), req(cp.StageForwardPaper, cp.StageChampionCandidate, "alice", "推进")); err != nil || !created {
		t.Fatalf("不同人 approver 应放行：%v", err)
	}
}

func TestSkipLevelRejected(t *testing.T) {
	h := newHarness(t)
	_, _, err := h.svc.ApplyTransition(context.Background(), req(cp.StageDraft, cp.StageEventValidated, "alice", "想跳级"))
	if err == nil || !strings.Contains(err.Error(), "skip_level") && !strings.Contains(fmt.Sprintf("%v", err), "相邻") {
		t.Fatalf("跳级应拒（skip_level），得到 %v", err)
	}
	// 多级回退同样拒（相邻性先于当前态判定：skip_level 而不是 stage_mismatch）。
	advance(t, h, cp.StageDraft, cp.StageResearchReady)
	_, _, err = h.svc.ApplyTransition(context.Background(), req(cp.StageChampionCandidate, cp.StageDraft, "alice", "想一口气退回草稿"))
	if err == nil || !strings.Contains(err.Error(), "skip") && !strings.Contains(err.Error(), "相邻") {
		t.Fatalf("多级回退应拒（skip_level），得到 %v", err)
	}
	// 相邻回退放行（带 reason）。
	if _, created, err := h.svc.ApplyTransition(context.Background(), req(cp.StageResearchReady, cp.StageDraft, "alice", "协议换版，回到草稿")); err != nil || !created {
		t.Fatalf("相邻回退应放行：%v", err)
	}
}

func TestStageMismatchAndIdempotentRetry(t *testing.T) {
	h := newHarness(t)
	if _, _, err := h.svc.ApplyTransition(context.Background(), req(cp.StageDraft, cp.StageResearchReady, "alice", "首次")); err != nil {
		t.Fatalf("first: %v", err)
	}
	// 同内容重试（同 actor、同证据指纹）⇒ 幂等命中 created=false。
	_, created, err := h.svc.ApplyTransition(context.Background(), req(cp.StageDraft, cp.StageResearchReady, "alice", "首次"))
	if err != nil {
		t.Fatalf("retry should be idempotent: %v", err)
	}
	if created {
		t.Fatalf("重试不该新增行")
	}
	// 不同 actor 的同 from→to ⇒ stage_mismatch。
	_, _, err = h.svc.ApplyTransition(context.Background(), req(cp.StageDraft, cp.StageResearchReady, "mallory", "换人重投"))
	if err == nil || !strings.Contains(err.Error(), "stage_mismatch") && !strings.Contains(err.Error(), "当前态") {
		t.Fatalf("from≠当前应拒，得到 %v", err)
	}
}

func TestRollbackRequiresReason(t *testing.T) {
	h := newHarness(t)
	advance(t, h, cp.StageDraft, cp.StageResearchReady)
	// 回退缺 reason ⇒ 拒（形状闸 + 显式检查双重兜底）。
	if _, _, err := h.svc.ApplyTransition(context.Background(), req(cp.StageResearchReady, cp.StageDraft, "alice", "")); err == nil {
		t.Fatalf("回退缺 reason 应拒")
	}
	// 带 reason ⇒ 放行，历史保留（回退是新增行，不是改旧行）。
	if _, created, err := h.svc.ApplyTransition(context.Background(), req(cp.StageResearchReady, cp.StageDraft, "alice", "协议发现缺陷，回退")); err != nil || !created {
		t.Fatalf("带 reason 回退应放行：%v", err)
	}
	_, history, err := h.svc.CurrentStage(context.Background(), def)
	if err != nil {
		t.Fatalf("history: %v", err)
	}
	if len(history) != 2 || history[0].Transition.To != cp.StageResearchReady || history[1].Transition.To != cp.StageDraft {
		t.Fatalf("回退必须是新增行，历史 = %+v", history)
	}
}

func TestRoleSeparationExceptionLimitedWindow(t *testing.T) {
	h := newHarness(t)
	if _, err := h.svc.RecordReview(context.Background(), mkAttest(t, rv.ChainInvestment, "alice", rv.RoleReviewer, rv.DecisionApproved), nil); err != nil {
		t.Fatalf("investment review: %v", err)
	}
	// 同人占第二身份，无例外 ⇒ 409 role_separation_violation。
	_, err := h.svc.RecordReview(context.Background(), mkAttest(t, rv.ChainTechnical, "alice", rv.RoleReviewer, rv.DecisionApproved), nil)
	if err == nil || !strings.Contains(err.Error(), "role_separation") && !strings.Contains(err.Error(), "身份") {
		t.Fatalf("同人应拒，得到 %v", err)
	}
	// 有限期例外（未到期）⇒ 放行，例外事实留痕。
	future := mkAttest(t, rv.ChainTechnical, "alice", rv.RoleReviewer, rv.DecisionApproved)
	created, err := h.svc.RecordReview(context.Background(), future, &RoleException{
		Reason: "单人时段临时兼任", ExpiresAt: "2026-12-14T00:00:00Z",
	})
	if err != nil || !created {
		t.Fatalf("有限期例外应放行：%v", err)
	}
	rows, _ := h.st.ListReviews(context.Background(), def)
	var withException bool
	for _, row := range rows {
		if row.ReviewID == future.ReviewID {
			withException = row.ExceptionReason != "" && row.ExceptionExpiresAt != nil
		}
	}
	if !withException {
		t.Fatalf("例外事实必须留痕")
	}
	// 过期的例外 ⇒ 拒（过期即拒）。先给 bob 一个 technical 身份制造分离冲突。
	if _, err := h.svc.RecordReview(context.Background(), mkAttest(t, rv.ChainTechnical, "bob", rv.RoleReviewer, rv.DecisionRejected), nil); err != nil {
		t.Fatalf("bob technical: %v", err)
	}
	_, err = h.svc.RecordReview(context.Background(), mkAttest(t, rv.ChainInvestment, "bob", rv.RoleApprover, rv.DecisionApproved), &RoleException{
		Reason: "过期例外", ExpiresAt: "2026-12-01T00:00:00Z",
	})
	if err == nil {
		t.Fatalf("过期例外应拒")
	}
	// 未过期的例外 ⇒ 放行。
	if created, err := h.svc.RecordReview(context.Background(), mkAttest(t, rv.ChainInvestment, "carol", rv.RoleApprover, rv.DecisionApproved), &RoleException{
		Reason: "临时兼任已批", ExpiresAt: "2026-12-14T00:00:00Z",
	}); err != nil || !created {
		t.Fatalf("未过期例外应放行：%v", err)
	}
}

func TestAgentCannotApprove(t *testing.T) {
	h := newHarness(t)
	_, err := h.svc.RecordReview(context.Background(), mkAttest(t, rv.ChainInvestment, "agent:session-1", rv.RoleReviewer, rv.DecisionApproved), nil)
	if err == nil || !strings.Contains(err.Error(), "agent") {
		t.Fatalf("agent approved 应 400，得到 %v", err)
	}
	// agent 可以签 rejected（非 approved 决策不受限）。
	if created, err := h.svc.RecordReview(context.Background(), mkAttest(t, rv.ChainInvestment, "agent:session-1", rv.RoleReviewer, rv.DecisionRejected), nil); err != nil || !created {
		t.Fatalf("agent rejected 应放行：%v", err)
	}
}

func TestReviewIdempotencyAndPayloadConflict(t *testing.T) {
	h := newHarness(t)
	att := mkAttest(t, rv.ChainInvestment, "alice", rv.RoleReviewer, rv.DecisionApproved)
	if created, err := h.svc.RecordReview(context.Background(), att, nil); err != nil || !created {
		t.Fatalf("first: %v", err)
	}
	// 同 review_id 同载荷 ⇒ 幂等 created=false。
	if created, err := h.svc.RecordReview(context.Background(), att, nil); err != nil || created {
		t.Fatalf("幂等重投应 created=false：%v %v", created, err)
	}
	// 同 review_id 不同载荷 ⇒ 冲突。
	drifted := att
	drifted.Reason = "换了个理由"
	drifted.ReportHash = strings.Repeat("e", 64)
	if _, err := h.svc.RecordReview(context.Background(), drifted, nil); err == nil {
		t.Fatalf("同 id 不同载荷应冲突")
	}
}

func TestForwardPaperFailsClosed(t *testing.T) {
	h := newHarness(t)
	pathToChallenged(t, h)
	saveRow(t, h, h.run1, queue.EvidenceKindShadowComparison, shadowBody(h.run1))
	advance(t, h, cp.StageIndependentlyChallenged, cp.StageShadow)
	_, _, err := h.svc.ApplyTransition(context.Background(), req(cp.StageShadow, cp.StageForwardPaper, "alice", "想进前瞻 paper"))
	if err == nil || !strings.Contains(err.Error(), "forward_paper_spec_missing") && !strings.Contains(err.Error(), "FP spec") {
		t.Fatalf("FP spec 未接入应 fail-closed，得到 %v", err)
	}
}

func TestShadowGateReadsLedgerPayload(t *testing.T) {
	h := newHarness(t)
	pathToChallenged(t, h)
	// 样本内对照 ⇒ 拒且点名 basis。
	saveRow(t, h, h.run1, queue.EvidenceKindShadowComparison, strings.Replace(
		shadowBody(h.run1), `"basis":"out_of_sample"`, `"basis":"in_sample"`, 1))
	_, _, err := h.svc.ApplyTransition(context.Background(), req(cp.StageIndependentlyChallenged, cp.StageShadow, "alice", "推进"))
	if err == nil || !strings.Contains(err.Error(), "basis") {
		t.Fatalf("in_sample 对照应点名拒，得到 %v", err)
	}
	// 有指标没达标 ⇒ 拒。
	saveRow(t, h, h.run1, queue.EvidenceKindShadowComparison, strings.Replace(
		shadowBody(h.run1), `"metrics_failed":0`, `"metrics_failed":1`, 1))
	_, _, err = h.svc.ApplyTransition(context.Background(), req(cp.StageIndependentlyChallenged, cp.StageShadow, "alice", "推进"))
	if err == nil || !strings.Contains(err.Error(), "metrics_failed") {
		t.Fatalf("metrics_failed>0 应点名拒，得到 %v", err)
	}
	// 合格对照 ⇒ 放行。
	saveRow(t, h, h.run1, queue.EvidenceKindShadowComparison, shadowBody(h.run1))
	if _, created, err := h.svc.ApplyTransition(context.Background(), req(cp.StageIndependentlyChallenged, cp.StageShadow, "alice", "推进")); err != nil || !created {
		t.Fatalf("合格对照应放行：%v", err)
	}
}

func TestCurrentStageDefaultsToDraft(t *testing.T) {
	h := newHarness(t)
	if stage := stageOf(t, h); stage != cp.StageDraft {
		t.Fatalf("无迁移行 = draft，得到 %s", stage)
	}
	_, history, err := h.svc.CurrentStage(context.Background(), defForeign)
	if err != nil || len(history) != 0 {
		t.Fatalf("未知定义也应答 draft：%v %v", history, err)
	}
}

func TestFrozenChampionRequiresChampionAdmission(t *testing.T) {
	h := newHarness(t)
	pathToChallenged(t, h)
	saveRow(t, h, h.run1, queue.EvidenceKindShadowComparison, shadowBody(h.run1))
	saveRow(t, h, h.run2, queue.EvidenceKindOOS, oosBody(h.run2, true))
	if _, err := h.svc.RecordReview(context.Background(), mkAttest(t, rv.ChainInvestment, "carol", rv.RoleApprover, rv.DecisionApproved), nil); err != nil {
		t.Fatalf("carol approver: %v", err)
	}
	advance(t, h, cp.StageIndependentlyChallenged, cp.StageShadow)
	seedTransition(t, h, cp.StageShadow, cp.StageForwardPaper)
	seedTransition(t, h, cp.StageForwardPaper, cp.StageChampionCandidate)
	// frozen_champion 的准入 = champion 准入仍成立 + approver approved ⇒ 放行。
	if _, created, err := h.svc.ApplyTransition(context.Background(), req(cp.StageChampionCandidate, cp.StageFrozenChampion, "carol", "冻结节由 strategy T4 落")); err != nil || !created {
		t.Fatalf("frozen_champion 应放行：%v", err)
	}
	// 冻结态回退必须带解冻审计坐标（scheme://）。
	seedTransition(t, h, cp.StageChampionCandidate, cp.StageFrozenChampion)
	_, _, err := h.svc.ApplyTransition(context.Background(), req(cp.StageFrozenChampion, cp.StageChampionCandidate, "carol", "想解冻但没给坐标"))
	if err == nil || !strings.Contains(err.Error(), "解冻审计坐标") {
		t.Fatalf("frozen 回退缺坐标应拒，得到 %v", err)
	}
	if _, created, err := h.svc.ApplyTransition(context.Background(), req(cp.StageFrozenChampion, cp.StageChampionCandidate, "carol", "解冻审计：audit://strategy/unfreeze-1")); err != nil || !created {
		t.Fatalf("带坐标回退应放行：%v", err)
	}
}
