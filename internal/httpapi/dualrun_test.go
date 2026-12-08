package httpapi

// V3 M3a T2 · 双跑控制面的 HTTP 用例（2026-12-08）。

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	cdr "github.com/ruoxizhnya/tellurion-contracts/dualrun"

	"tellurion-orchestration/internal/dualrun"
	"tellurion-orchestration/internal/queue"
)

// drSpec 组装一份合法预注册（窗口 = 单日 2026-12-08）。
func drSpec(t *testing.T, dualRunID string) cdr.Spec {
	t.Helper()
	spec := cdr.Spec{
		DualRunID:               dualRunID,
		CandidateDefinitionHash: strings.Repeat("a", 64),
		CandidatePaperID:        "fp-candidate-1",
		AuthorityDefinitionHash: strings.Repeat("b", 64),
		AuthorityFreezeID:       strings.Repeat("c", 32),
		WindowStart:             "2026-12-08",
		WindowEnd:               "2026-12-08",
		CalendarRef:             "calendar://csi/ashare-v1",
		UniverseRef:             "universe://csi300/pit-v1",
		CostModelRef:            "fees://ashare/default-v1",
		RiskPolicyRef:           "risk://policy/default-v1",
		BaselineRef:             "strategy://baseline/equal-weight-v1",
		ToleranceRef:            "tolerance://dual_run_tolerance/v1@" + strings.Repeat("d", 64),
		ShadowSpecHash:          strings.Repeat("e", 64),
		RegisteredBy:            "carol.ops",
		RegisteredAt:            "2026-12-07T09:00:00Z",
	}
	hash, err := spec.ComputeSpecHash()
	if err != nil {
		t.Fatalf("compute spec hash: %v", err)
	}
	spec.SpecHash = hash
	return spec
}

// drSpecJSON 把 spec 编成报文（按需删字段模拟缺项）。
func drSpecJSON(t *testing.T, spec cdr.Spec) string {
	t.Helper()
	raw, err := json.Marshal(spec)
	if err != nil {
		t.Fatalf("marshal spec: %v", err)
	}
	return string(raw)
}

// drDayJSON 编一行日账（两链都正常、结论一致）。
func drDayJSON(t *testing.T, dualRunID, tradingDay string) string {
	t.Helper()
	equity := 1.0
	rec := cdr.DailyRecord{
		DualRunID:  dualRunID,
		TradingDay: tradingDay,
		Candidate: cdr.ChainDay{
			ChainID: "candidate", RunID: "cand-run-" + tradingDay,
			DecisionIDs: []string{"dec-" + tradingDay}, Equity: &equity, FillCount: 3,
			Status: cdr.ChainStatusOK,
		},
		Authority: cdr.ChainDay{
			ChainID: "authority", RunID: "auth-run-" + tradingDay,
			DecisionIDs: []string{"dec-" + tradingDay}, Equity: &equity, FillCount: 2,
			Status: cdr.ChainStatusOK,
		},
		Diff: cdr.DiffConclusion{Conclusion: cdr.ConclusionConsistent},
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		t.Fatalf("marshal day: %v", err)
	}
	return string(raw)
}

// drSwitchJSON 编一条切换记录（hash 由内容派生）。
func drSwitchJSON(t *testing.T, spec cdr.Spec, approver string) string {
	t.Helper()
	sw := cdr.AuthoritySwitch{
		SwitchID:            strings.Repeat("9", 32),
		FromDefinitionHash:  spec.AuthorityDefinitionHash,
		ToDefinitionHash:    spec.CandidateDefinitionHash,
		FromFreezeID:        spec.AuthorityFreezeID,
		DualRunID:           spec.DualRunID,
		DiffRef:             "analytics://reports/dual-run/" + spec.DualRunID,
		DiffHash:            strings.Repeat("7", 64),
		CandidateEvidenceID: strings.Repeat("8", 32),
		Approver:            approver,
		DecidedAt:           "2026-12-08T10:00:00Z",
		RollbackTo:          spec.AuthorityFreezeID,
		Reason:              "四类归因全部接受",
	}
	hash, err := sw.ComputeSwitchHash()
	if err != nil {
		t.Fatalf("compute switch hash: %v", err)
	}
	sw.SwitchHash = hash
	raw, err := json.Marshal(sw)
	if err != nil {
		t.Fatalf("marshal switch: %v", err)
	}
	return string(raw)
}

func newDRServer(t *testing.T) *Server {
	t.Helper()
	return New(queue.NewMemory(queue.MemoryOptions{}),
		WithDualRun(dualrun.NewMemoryStore()),
		WithAuthorizer(allowAllAuthorizer{}),
		WithRateLimit(0, 0),
	)
}

// TestDualRunHTTPRegisterValidation：缺冻结点 / 缺容差引用 / 未登记字段都 400。
func TestDualRunHTTPRegisterValidation(t *testing.T) {
	s := newDRServer(t)
	spec := drSpec(t, strings.Repeat("1", 32))

	code, body := do(t, s, http.MethodPost, "/api/dual-runs/specs", drSpecJSON(t, spec))
	if code != http.StatusCreated {
		t.Fatalf("register = %d, want 201 (body %s)", code, body)
	}

	noFreeze := spec
	noFreeze.AuthorityFreezeID = ""
	code, body = do(t, s, http.MethodPost, "/api/dual-runs/specs", drSpecJSON(t, noFreeze))
	wantCode(t, code, body, http.StatusBadRequest, "invalid_params")
	if !strings.Contains(body, "authority_freeze_id") {
		t.Fatalf("错误必须点名缺的字段：%s", body)
	}

	noTolerance := drSpec(t, strings.Repeat("2", 32))
	noTolerance.ToleranceRef = ""
	code, body = do(t, s, http.MethodPost, "/api/dual-runs/specs", drSpecJSON(t, noTolerance))
	wantCode(t, code, body, http.StatusBadRequest, "invalid_params")
	if !strings.Contains(body, "tolerance_ref") {
		t.Fatalf("错误必须点名缺的字段：%s", body)
	}

	// 未登记字段（严格解码）⇒ 400：多带一个字段而 hash 照旧正是要被挡住的那种漂移。
	withUnknown := strings.Replace(drSpecJSON(t, spec), `"registered_by"`, `"authority_switch_on_complete":true,"registered_by"`, 1)
	code, body = do(t, s, http.MethodPost, "/api/dual-runs/specs", withUnknown)
	wantCode(t, code, body, http.StatusBadRequest, "invalid_params")
}

// TestDualRunHTTPReadIsolation：默认读面只有权威链；候选链读面逐行标 candidate。
func TestDualRunHTTPReadIsolation(t *testing.T) {
	s := newDRServer(t)
	spec := drSpec(t, strings.Repeat("3", 32))
	if code, body := do(t, s, http.MethodPost, "/api/dual-runs/specs", drSpecJSON(t, spec)); code != http.StatusCreated {
		t.Fatalf("register = %d (body %s)", code, body)
	}
	if code, body := do(t, s, http.MethodPost, "/api/dual-runs/"+spec.DualRunID+"/start", `{"actor":"alice"}`); code != http.StatusOK {
		t.Fatalf("start = %d (body %s)", code, body)
	}
	code, body := do(t, s, http.MethodPost, "/api/dual-runs/"+spec.DualRunID+"/days", drDayJSON(t, spec.DualRunID, "2026-12-08"))
	if code != http.StatusCreated {
		t.Fatalf("day = %d (body %s)", code, body)
	}
	// 同日重放 ⇒ 200 + created:false（幂等）。
	code, body = do(t, s, http.MethodPost, "/api/dual-runs/"+spec.DualRunID+"/days", drDayJSON(t, spec.DualRunID, "2026-12-08"))
	if code != http.StatusOK || !strings.Contains(body, `"created":false`) {
		t.Fatalf("同日重放 = %d, want 200/created:false (body %s)", code, body)
	}

	// 默认读面：只有 authority_chain，且不含候选链的运行号。
	code, body = do(t, s, http.MethodGet, "/api/dual-runs/"+spec.DualRunID, "")
	if code != http.StatusOK {
		t.Fatalf("get = %d (body %s)", code, body)
	}
	if !strings.Contains(body, `"authority_chain"`) {
		t.Fatalf("读面必须给权威链：%s", body)
	}
	if strings.Contains(body, "cand-run-2026-12-08") {
		t.Fatalf("权威读面混入了候选链的运行号：%s", body)
	}
	if strings.Contains(body, `"authority":"candidate"`) {
		t.Fatalf("权威读面不得出现 candidate 标注：%s", body)
	}

	// 候选链读面：逐行标 candidate，且带候选链的运行号。
	code, body = do(t, s, http.MethodGet, "/api/dual-runs/"+spec.DualRunID+"/chains/candidate", "")
	if code != http.StatusOK {
		t.Fatalf("candidate chain = %d (body %s)", code, body)
	}
	if !strings.Contains(body, `"authority":"candidate"`) || !strings.Contains(body, "cand-run-2026-12-08") {
		t.Fatalf("候选链读面必须自带 authority=candidate：%s", body)
	}

	// 未知角色 ⇒ 400（不静默降级成权威链）。
	code, body = do(t, s, http.MethodGet, "/api/dual-runs/"+spec.DualRunID+"/chains/both", "")
	wantCode(t, code, body, http.StatusBadRequest, "invalid_params")

	// 未知双跑 ⇒ 404。
	code, body = do(t, s, http.MethodGet, "/api/dual-runs/"+strings.Repeat("f", 32), "")
	wantCode(t, code, body, http.StatusNotFound, "dual_run_not_found")
}

// TestDualRunHTTPAgentApproverRejected：agent 批准人是具名 wire code，不是兜底
// invalid_params；人类批准人落账 201。
func TestDualRunHTTPAgentApproverRejected(t *testing.T) {
	s := newDRServer(t)
	spec := drSpec(t, strings.Repeat("4", 32))
	do(t, s, http.MethodPost, "/api/dual-runs/specs", drSpecJSON(t, spec))
	do(t, s, http.MethodPost, "/api/dual-runs/"+spec.DualRunID+"/start", `{"actor":"alice"}`)
	do(t, s, http.MethodPost, "/api/dual-runs/"+spec.DualRunID+"/days", drDayJSON(t, spec.DualRunID, "2026-12-08"))

	// 未完成就提交 ⇒ 409（先确认形状与身份，再判状态）。
	code, body := do(t, s, http.MethodPost, "/api/dual-runs/"+spec.DualRunID+"/switches", drSwitchJSON(t, spec, "carol.director"))
	wantCode(t, code, body, http.StatusConflict, "dual_run_not_completed")

	code, body = do(t, s, http.MethodPost, "/api/dual-runs/"+spec.DualRunID+"/complete", `{"actor":"carol"}`)
	if code != http.StatusOK {
		t.Fatalf("complete = %d (body %s)", code, body)
	}

	code, body = do(t, s, http.MethodPost, "/api/dual-runs/"+spec.DualRunID+"/switches", drSwitchJSON(t, spec, "agent:session-1"))
	wantCode(t, code, body, http.StatusBadRequest, "agent_cannot_approve")

	code, body = do(t, s, http.MethodPost, "/api/dual-runs/"+spec.DualRunID+"/switches", drSwitchJSON(t, spec, "carol.director"))
	if code != http.StatusCreated {
		t.Fatalf("人类批准人应落账 = %d (body %s)", code, body)
	}
	if !strings.Contains(body, `"created":true`) {
		t.Fatalf("响应必须带 created：%s", body)
	}
	// 读面能看到这条裁决（append-only 的审计面），且状态没被切换动作改动。
	code, body = do(t, s, http.MethodGet, "/api/dual-runs/"+spec.DualRunID, "")
	if code != http.StatusOK || !strings.Contains(body, `"authority_switches":[`) {
		t.Fatalf("读面应带切换记录：%d %s", code, body)
	}
	if !strings.Contains(body, `"state":"completed"`) {
		t.Fatalf("切换记录不得改动双跑状态：%s", body)
	}
}

// TestDualRunRoutesUnwiredWithoutStore：store 未装配 ⇒ 八条路由不注册（不给假读面）。
func TestDualRunRoutesUnwiredWithoutStore(t *testing.T) {
	s := New(queue.NewMemory(queue.MemoryOptions{}), WithAuthorizer(allowAllAuthorizer{}), WithRateLimit(0, 0))
	code, _ := do(t, s, http.MethodGet, "/api/dual-runs/"+strings.Repeat("1", 32), "")
	if code != http.StatusNotFound {
		t.Fatalf("未装配 store 应 404，得到 %d", code)
	}
}
