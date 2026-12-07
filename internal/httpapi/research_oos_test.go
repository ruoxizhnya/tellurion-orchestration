package httpapi

// C3：OOS 证据**生产者**端点的 HTTP 腿（`POST /api/research/trials/{trial_id}/oos-evidence`）。
//
// 这条端点与既有 `POST /api/runs/jobs/{id}/oos-evidence`（调用方自报）分工不同：
// 它**没有入参**，载荷的每一项都由生产者从既有坐标取。本文件钉住传输层的五条判据：
//
//  1. 201 新写入 / 200 幂等重放（不追加第二行）；
//  2. 调用方传任何字段 ⇒ 400 `invalid_params`（自报一个样本外结论 = 假证据）；
//  3. 未知 trial ⇒ 404 `research_not_found`；trial 还没有 `parent_job_id` ⇒ 409 `replay_not_ready`；
//  4. 生产者侧的哨兵按依赖面 / 状态面分档（503 / 502 / 409），不被兜底吞成 500；
//  5. **未装配生产者时不注册路由**（404 且不是 research 错误码）——注册一个永远 503 的
//     端点会让调用方把「没接 core」读成「证据还没产出」。
//
// 生产者本身（折边界 / 逐窗指标 / 载荷组装）在 internal/research 的 oos_test.go 里钉；
// 这里只钉「传输层不替它做决定」。

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"tellurion-orchestration/internal/queue"
	"tellurion-orchestration/internal/research"
)

// oosProducerStub 是 OOS 生产者的桩：只回答「按父作业取到哪一行、是不是新写入」。
type oosProducerStub struct {
	record    *queue.EvidenceRecord
	created   bool
	err       error
	gotParent string
	calls     int
}

func (p *oosProducerStub) Collect(_ context.Context, parentJobID string) (*queue.EvidenceRecord, bool, error) {
	p.calls++
	p.gotParent = parentJobID
	if p.err != nil {
		return nil, false, p.err
	}
	return p.record, p.created, nil
}

// oosProducerWithTrades 同时实现 TradeCountSource（真实采集器就是这种形状）。
type oosProducerWithTrades struct {
	oosProducerStub
	trades *int
}

func (p *oosProducerWithTrades) TradeCount(context.Context, string) (*int, error) {
	return p.trades, nil
}

// oosRecord 是一条已经入账的 OOS 证据行（形状取自真实载荷，本文件不校验它——
// 校验在 `queue.PrepareEvidence` / `evidence.OOSPayload.Validate`）。
func oosRecord() *queue.EvidenceRecord {
	return &queue.EvidenceRecord{
		EvidenceID: "ev-oos-1", Kind: queue.EvidenceKindOOS,
		SubjectKind: queue.SubjectKindRun, SubjectID: "run-test-1", RunID: "run-test-1",
		Payload:     json.RawMessage(`{"candidate_run_id":"run-test-1","completed":true,"passed":false,"windows":3}`),
		PayloadHash: strings.Repeat("a", 64),
		CreatedAt:   time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC),
	}
}

// newResearchServerWithOOS 装协议主账 + 可选的 OOS 生产者（producer=nil ⇒ 不装配）。
func newResearchServerWithOOS(t *testing.T, submitter research.WalkForwardSubmitter, calendar research.CalendarSource, producer research.OOSProducer) *Server {
	t.Helper()
	opts := []Option{
		WithResearch(research.NewMemoryStore(), nil, calendar),
		WithResearchSubmitter(submitter),
		WithResearchUniverseMembers(&membersStub{res: fixtureMembers()}),
		WithAuthorizer(principalAuthorizer{principal: "svc-research"}),
	}
	if producer != nil {
		opts = append(opts, WithResearchOOS(producer))
	}
	return New(queue.NewMemory(), opts...)
}

// registerAndReplay 走一遍 课题 → 协议 → replay，返回 trial_id。
func registerAndReplay(t *testing.T, s *Server, key string) string {
	t.Helper()
	specBody := buildSpecJSON(t)
	var specReg struct {
		ContentHash string `json:"content_hash"`
	}
	mustDecode(t, specBodyHashResp(t, s, specBody), &specReg)
	protoBody := buildProtocolJSON(t, specReg.ContentHash, strings.Repeat("b", 64), strings.Repeat("c", 64))
	protoBody = strings.Replace(protoBody, `"content_hash":"PENDING"`, fmt.Sprintf(`"content_hash":%q`, protocolHashOf(t, protoBody)), 1)
	if code, resp := do(t, s, http.MethodPost, "/api/research/protocols", protoBody); code != http.StatusCreated {
		t.Fatalf("protocol = %d (%s), want 201", code, resp)
	}
	code, resp := do(t, s, http.MethodPost, "/api/research/protocols/m0-replay-01/v1/replay", fmt.Sprintf(`{"idempotency_key":%q,"definition_hash":%q}`, key, researchDefinitionHash))
	if code != http.StatusAccepted {
		t.Fatalf("replay = %d (%s), want 202", code, resp)
	}
	var body struct {
		TrialID string `json:"trial_id"`
	}
	mustDecode(t, resp, &body)
	if body.TrialID == "" {
		t.Fatalf("replay body has no trial_id: %s", resp)
	}
	return body.TrialID
}

func TestResearchOOSEvidenceProducerHTTP(t *testing.T) {
	days := []time.Time{time.Date(2025, 1, 2, 0, 0, 0, 0, time.UTC)}
	producer := &oosProducerStub{record: oosRecord(), created: true}
	s := newResearchServerWithOOS(t, &fakeWFSubmitter{}, calendarStub(days), producer)
	trialID := registerAndReplay(t, s, "oos-http-1")
	path := "/api/research/trials/" + trialID + "/oos-evidence"

	// 201：生产者写入了新的一行。
	code, resp := do(t, s, http.MethodPost, path, "")
	if code != http.StatusCreated {
		t.Fatalf("collect = %d (%s), want 201", code, resp)
	}
	if !strings.Contains(resp, `"evidence_id":"ev-oos-1"`) || !strings.Contains(resp, `"kind":"oos"`) {
		t.Fatalf("collect body = %s, want the producer's row verbatim", resp)
	}
	if producer.calls != 1 || producer.gotParent != "parent-1" {
		t.Fatalf("producer calls=%d parent=%q, want 1 / parent-1（最新 attempt 的父作业）", producer.calls, producer.gotParent)
	}

	// 200：同载荷幂等重放（生产者说没新写入 ⇒ 传输层不得再报 201）。
	producer.created = false
	if code, resp := do(t, s, http.MethodPost, path, ""); code != http.StatusOK {
		t.Fatalf("idempotent collect = %d (%s), want 200", code, resp)
	}
	if producer.calls != 2 {
		t.Fatalf("producer calls = %d, want 2", producer.calls)
	}
}

// TestResearchOOSEvidenceRejectsCallerSuppliedFields 钉住「端点没有入参」：
// 自报 passed / trades / report_ref 一律 400，且**不得**触达生产者。
func TestResearchOOSEvidenceRejectsCallerSuppliedFields(t *testing.T) {
	days := []time.Time{time.Date(2025, 1, 2, 0, 0, 0, 0, time.UTC)}
	producer := &oosProducerStub{record: oosRecord(), created: true}
	s := newResearchServerWithOOS(t, &fakeWFSubmitter{}, calendarStub(days), producer)
	trialID := registerAndReplay(t, s, "oos-http-2")
	path := "/api/research/trials/" + trialID + "/oos-evidence"

	for _, body := range []string{
		`{"passed":true}`,
		`{"trades":42}`,
		`{"report_ref":"core://walkforward/metrics/x"}`,
	} {
		code, resp := do(t, s, http.MethodPost, path, body)
		if code != http.StatusBadRequest || !strings.Contains(resp, "invalid_params") {
			t.Fatalf("body %s = %d (%s), want 400 invalid_params", body, code, resp)
		}
	}
	if producer.calls != 0 {
		t.Fatalf("producer calls = %d, want 0（自报字段不得触达生产者）", producer.calls)
	}
}

func TestResearchOOSEvidenceUnknownTrialIs404(t *testing.T) {
	days := []time.Time{time.Date(2025, 1, 2, 0, 0, 0, 0, time.UTC)}
	producer := &oosProducerStub{record: oosRecord(), created: true}
	s := newResearchServerWithOOS(t, &fakeWFSubmitter{}, calendarStub(days), producer)

	code, resp := do(t, s, http.MethodPost, "/api/research/trials/nope/oos-evidence", "")
	if code != http.StatusNotFound || !strings.Contains(resp, "research_not_found") {
		t.Fatalf("unknown trial = %d (%s), want 404 research_not_found", code, resp)
	}
	if producer.calls != 0 {
		t.Fatalf("producer calls = %d, want 0", producer.calls)
	}
}

// TestResearchOOSEvidenceWithoutParentJobIs409 走真实触发条件：提交门失败时
// attempt 记为 environment_failed 且**没有** parent_job_id，此时要求取证必须是
// 409 `replay_not_ready`，不能拿一个不存在的父作业去问生产者。
func TestResearchOOSEvidenceWithoutParentJobIs409(t *testing.T) {
	days := []time.Time{time.Date(2025, 1, 2, 0, 0, 0, 0, time.UTC)}
	sub := &fakeWFSubmitter{fail: fmt.Errorf("core rejected the walk-forward submission")}
	producer := &oosProducerStub{record: oosRecord(), created: true}
	s := newResearchServerWithOOS(t, sub, calendarStub(days), producer)

	specBody := buildSpecJSON(t)
	var specReg struct {
		ContentHash string `json:"content_hash"`
	}
	mustDecode(t, specBodyHashResp(t, s, specBody), &specReg)
	protoBody := buildProtocolJSON(t, specReg.ContentHash, strings.Repeat("b", 64), strings.Repeat("c", 64))
	protoBody = strings.Replace(protoBody, `"content_hash":"PENDING"`, fmt.Sprintf(`"content_hash":%q`, protocolHashOf(t, protoBody)), 1)
	if code, resp := do(t, s, http.MethodPost, "/api/research/protocols", protoBody); code != http.StatusCreated {
		t.Fatalf("protocol = %d (%s), want 201", code, resp)
	}
	// 提交失败：attempt 仍入账（计数不丢），但没有父作业。
	if code, resp := do(t, s, http.MethodPost, "/api/research/protocols/m0-replay-01/v1/replay", fmt.Sprintf(`{"idempotency_key":"oos-http-3","definition_hash":%q}`, researchDefinitionHash)); code == http.StatusAccepted {
		t.Fatalf("replay = %d (%s), want failure", code, resp)
	}
	code, resp := do(t, s, http.MethodGet, "/api/research/protocols/m0-replay-01/v1/trials", "")
	if code != http.StatusOK {
		t.Fatalf("trials = %d (%s)", code, resp)
	}
	var list struct {
		Trials []struct {
			TrialID string `json:"trial_id"`
		} `json:"trials"`
	}
	mustDecode(t, resp, &list)
	if len(list.Trials) != 1 || list.Trials[0].TrialID == "" {
		t.Fatalf("trials body = %s, want exactly one failed attempt", resp)
	}

	code, resp = do(t, s, http.MethodPost, "/api/research/trials/"+list.Trials[0].TrialID+"/oos-evidence", "")
	if code != http.StatusConflict || !strings.Contains(resp, "replay_not_ready") {
		t.Fatalf("collect without parent = %d (%s), want 409 replay_not_ready", code, resp)
	}
	if producer.calls != 0 {
		t.Fatalf("producer calls = %d, want 0", producer.calls)
	}
}

// TestResearchOOSEvidenceMapsProducerErrors 钉住生产者哨兵的 HTTP 档位：
// 依赖面（core 不可达 / 拒绝）⇒ 503 / 502；状态面（子 run 没跑完 / 锁没复判 /
// 缺 version_hash）⇒ 409。两者都不得退化成 500 `internal`。
func TestResearchOOSEvidenceMapsProducerErrors(t *testing.T) {
	cases := []struct {
		name     string
		err      error
		wantCode int
		wantBody string
	}{
		{"core_unavailable", research.ErrCoreUnavailable, http.StatusServiceUnavailable, "core_unavailable"},
		{"core_rejected", research.ErrCoreRejected, http.StatusBadGateway, "core_rejected"},
		{"run_not_ready", research.ErrRunNotReady, http.StatusConflict, "run_not_ready"},
		{"run_not_found", research.ErrRunNotFound, http.StatusConflict, "run_not_found"},
		{"replay_not_ready", research.ErrReplayNotReady, http.StatusConflict, "replay_not_ready"},
		{"window_lock_incomplete", research.ErrWindowLockIncomplete, http.StatusConflict, "window_lock_incomplete"},
		{"version_hash_unavailable", research.ErrVersionHashUnavailable, http.StatusConflict, "version_hash_unavailable"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			days := []time.Time{time.Date(2025, 1, 2, 0, 0, 0, 0, time.UTC)}
			producer := &oosProducerStub{err: c.err}
			s := newResearchServerWithOOS(t, &fakeWFSubmitter{}, calendarStub(days), producer)
			trialID := registerAndReplay(t, s, "oos-err-"+c.name)

			code, resp := do(t, s, http.MethodPost, "/api/research/trials/"+trialID+"/oos-evidence", "")
			if code != c.wantCode || !strings.Contains(resp, c.wantBody) {
				t.Fatalf("collect = %d (%s), want %d %s", code, resp, c.wantCode, c.wantBody)
			}
		})
	}
}

// TestResearchOOSRouteNotRegisteredWithoutProducer 钉住「不注册假端点」：
// 没接 core 的部署里这条路径必须是不存在（纯 404），而不是一个永远 503 的端点。
func TestResearchOOSRouteNotRegisteredWithoutProducer(t *testing.T) {
	days := []time.Time{time.Date(2025, 1, 2, 0, 0, 0, 0, time.UTC)}
	s := newResearchServerWithOOS(t, &fakeWFSubmitter{}, calendarStub(days), nil)
	trialID := registerAndReplay(t, s, "oos-http-4")

	code, resp := do(t, s, http.MethodPost, "/api/research/trials/"+trialID+"/oos-evidence", "")
	if code != http.StatusNotFound {
		t.Fatalf("collect without producer = %d (%s), want 404", code, resp)
	}
	if strings.Contains(resp, "research_not_found") || strings.Contains(resp, "oos_producer_unavailable") {
		t.Fatalf("route must be absent, got a handled research error: %s", resp)
	}
	// 同一台服务上，结论侧缺证据门 ⇒ environment_failed（依赖未装配），**不是** passed。
	code, resp = do(t, s, http.MethodGet, "/api/research/trials/"+trialID, "")
	if code != http.StatusOK || !strings.Contains(resp, `"status":"environment_failed"`) ||
		!strings.Contains(resp, "evidence_store_unconfigured") {
		t.Fatalf("trial = %d (%s), want environment_failed / evidence_store_unconfigured", code, resp)
	}
}

// TestWithResearchOOSWiresTradeCount 钉住装配语义：同一个采集器既是生产者也是
// 成交数读回门（类型断言接上），只实现生产者接口的桩不得凭空多出一条成交数腿。
func TestWithResearchOOSWiresTradeCount(t *testing.T) {
	trades := 6
	full := &oosProducerWithTrades{trades: &trades}
	s := New(queue.NewMemory(), WithResearch(research.NewMemoryStore(), nil, nil), WithResearchOOS(full))
	if s.researchOOS == nil || s.researchTrades == nil {
		t.Fatalf("collector must wire both producer and trades, got oos=%v trades=%v", s.researchOOS != nil, s.researchTrades != nil)
	}
	plain := &oosProducerStub{record: oosRecord()}
	s2 := New(queue.NewMemory(), WithResearch(research.NewMemoryStore(), nil, nil), WithResearchOOS(plain))
	if s2.researchOOS == nil || s2.researchTrades != nil {
		t.Fatalf("producer-only stub must not wire trades, got oos=%v trades=%v", s2.researchOOS != nil, s2.researchTrades != nil)
	}
	// nil 生产者：什么都不接（不 panic、不装一个 nil 接口）。
	s3 := New(queue.NewMemory(), WithResearch(research.NewMemoryStore(), nil, nil), WithResearchOOS(nil))
	if s3.researchOOS != nil || s3.researchTrades != nil {
		t.Fatalf("nil producer must wire nothing")
	}
}
