package httpapi

// V3 M2 T7 · ForwardPaper 控制面的 HTTP 用例（2026-12-07）。

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"tellurion-orchestration/internal/forwardpaper"
	"tellurion-orchestration/internal/queue"
)

// fpSpecBody 是一份可入账的最小预注册 spec（spec_hash 留空：服务端复算补上）。
func fpSpecBody(paperID, registeredAt string) string {
	return `{"paper_id":"` + paperID + `","definition_hash":"` + strings.Repeat("1", 64) + `",` +
		`"protocol_ref":"research://protocol/m2-t7/v1@` + strings.Repeat("3", 64) + `",` +
		`"account_id":"paper-acct-t7","universe_ref":"universe://csi300/pit-v1",` +
		`"start_date":"2026-12-08","end_date":"2027-03-31",` +
		`"calendar_ref":"calendar://csi/ashare-v1","cost_model_ref":"fees://ashare/default-v1",` +
		`"risk_policy_ref":"risk://policy/default-v1","baseline_ref":"strategy://baseline/equal-weight-v1",` +
		`"stop_conditions":[{"kind":"max_drawdown","threshold":0.2},{"kind":"data_gap_days","threshold":5}],` +
		`"registered_by":"carol.ops","registered_at":"` + registeredAt + `"}`
}

// fpStubRunner 是 Runner 桩：可控的当日行（含 metrics）。
type fpStubRunner struct {
	rec    forwardpaper.RunRecord
	err    error
	calls  int
	metric map[string]float64
}

func (r *fpStubRunner) RunDay(_ context.Context, _ forwardpaper.Spec, day string) (forwardpaper.RunRecord, error) {
	r.calls++
	if r.err != nil {
		return forwardpaper.RunRecord{}, r.err
	}
	out := r.rec
	if out.Metrics == nil {
		out.Metrics = r.metric
	}
	_ = day
	return out, nil
}

func newFPServer(t *testing.T, runner forwardpaper.Runner) *Server {
	t.Helper()
	m := queue.NewMemory(queue.MemoryOptions{})
	s := New(m,
		WithForwardPaper(forwardpaper.NewMemoryStore(), runner),
		WithAuthorizer(allowAllAuthorizer{}),
		WithRateLimit(0, 0),
	)
	return s
}

func TestForwardPaperSpecRegisterEndpoints(t *testing.T) {
	s := newFPServer(t, nil)
	code, body := do(t, s, http.MethodPost, "/api/forward-paper/specs", fpSpecBody("fp-1", "2026-12-07T09:00:00Z"))
	if code != http.StatusCreated {
		t.Fatalf("first register = %d, want 201 (body %s)", code, body)
	}
	if !strings.Contains(body, `"created":true`) || !strings.Contains(body, `"spec_hash":"`) {
		t.Fatalf("响应必须带 created 与复算的 spec_hash：%s", body)
	}
	// 同 paper_id 同载荷 ⇒ 幂等 200。
	code, body = do(t, s, http.MethodPost, "/api/forward-paper/specs", fpSpecBody("fp-1", "2026-12-07T09:00:00Z"))
	if code != http.StatusOK || !strings.Contains(body, `"created":false`) {
		t.Fatalf("replay = %d, want 200 (body %s)", code, body)
	}
	// 同 paper_id 不同载荷 ⇒ 409 paper_id_conflict。
	code, body = do(t, s, http.MethodPost, "/api/forward-paper/specs", fpSpecBody("fp-1", "2026-12-07T10:00:00Z"))
	wantCode(t, code, body, http.StatusConflict, "paper_id_conflict")
	// 形状不合法（无停止条件）⇒ 400。
	bad := strings.Replace(fpSpecBody("fp-2", "2026-12-07T09:00:00Z"),
		`"stop_conditions":[{"kind":"max_drawdown","threshold":0.2},{"kind":"data_gap_days","threshold":5}],`, "", 1)
	code, body = do(t, s, http.MethodPost, "/api/forward-paper/specs", bad)
	wantCode(t, code, body, http.StatusBadRequest, "invalid_params")
}

func TestForwardPaperStartUnwired503AndUnregistered404(t *testing.T) {
	s := newFPServer(t, nil) // runner 未装配
	do(t, s, http.MethodPost, "/api/forward-paper/specs", fpSpecBody("fp-1", "2026-12-07T09:00:00Z"))
	code, body := do(t, s, http.MethodPost, "/api/forward-paper/fp-1/start", `{"actor":"alice"}`)
	wantCode(t, code, body, http.StatusServiceUnavailable, "forward_paper_runner_unwired")

	s2 := newFPServer(t, &fpStubRunner{})
	code, body = do(t, s2, http.MethodPost, "/api/forward-paper/no-such/start", `{"actor":"alice"}`)
	wantCode(t, code, body, http.StatusNotFound, "paper_not_found")
}

func TestForwardPaperRunDayIdempotentAndStop(t *testing.T) {
	s := newFPServer(t, &fpStubRunner{metric: map[string]float64{"max_drawdown": 0.25}})
	do(t, s, http.MethodPost, "/api/forward-paper/specs", fpSpecBody("fp-1", "2026-12-07T09:00:00Z"))
	code, body := do(t, s, http.MethodPost, "/api/forward-paper/fp-1/start", `{"actor":"alice"}`)
	if code != http.StatusOK || !strings.Contains(body, `"state":"running"`) {
		t.Fatalf("start = %d (body %s)", code, body)
	}

	// 触发停止条件（实测 0.25 > 阈值 0.2）⇒ 201 + stopped + stop_condition。
	code, body = do(t, s, http.MethodPost, "/api/forward-paper/fp-1/run-day", `{"trading_day":"2026-12-08"}`)
	if code != http.StatusCreated {
		t.Fatalf("run-day = %d, want 201 (body %s)", code, body)
	}
	if !strings.Contains(body, `"state":"stopped"`) || !strings.Contains(body, `"error_code":"stop_condition"`) {
		t.Fatalf("停止条件应触发：%s", body)
	}

	// stopped 后再 RunDay ⇒ 409 forward_paper_not_running（停止只触发一次）。
	code, body = do(t, s, http.MethodPost, "/api/forward-paper/fp-1/run-day", `{"trading_day":"2026-12-09"}`)
	wantCode(t, code, body, http.StatusConflict, "forward_paper_not_running")

	// 同日幂等路径（另一份 running 的 paper）：201 → 200，且行数不增。
	s2 := newFPServer(t, &fpStubRunner{})
	do(t, s2, http.MethodPost, "/api/forward-paper/specs", fpSpecBody("fp-2", "2026-12-07T09:00:00Z"))
	do(t, s2, http.MethodPost, "/api/forward-paper/fp-2/start", `{"actor":"alice"}`)
	if code, _ := do(t, s2, http.MethodPost, "/api/forward-paper/fp-2/run-day", `{"trading_day":"2026-12-08"}`); code != http.StatusCreated {
		t.Fatalf("first run-day = %d, want 201", code)
	}
	if code, body := do(t, s2, http.MethodPost, "/api/forward-paper/fp-2/run-day", `{"trading_day":"2026-12-08"}`); code != http.StatusOK || !strings.Contains(body, `"created":false`) {
		t.Fatalf("幂等重放 = %d, want 200 (body %s)", code, body)
	}
}

func TestForwardPaperCompleteAbortAndGet(t *testing.T) {
	s := newFPServer(t, &fpStubRunner{})
	do(t, s, http.MethodPost, "/api/forward-paper/specs", fpSpecBody("fp-1", "2026-12-07T09:00:00Z"))

	// 缺 reason ⇒ 400 abort_reason_missing（先于状态判定：审计原因必填）。
	code, body := do(t, s, http.MethodPost, "/api/forward-paper/fp-1/abort", `{"actor":"alice"}`)
	wantCode(t, code, body, http.StatusBadRequest, "abort_reason_missing")

	// registered 直接 complete ⇒ 409 invalid_transition。
	code, body = do(t, s, http.MethodPost, "/api/forward-paper/fp-1/complete", `{"actor":"alice"}`)
	wantCode(t, code, body, http.StatusConflict, "invalid_transition")

	// running → aborted（reason 必填已给）。
	do(t, s, http.MethodPost, "/api/forward-paper/fp-1/start", `{"actor":"alice"}`)
	code, body = do(t, s, http.MethodPost, "/api/forward-paper/fp-1/abort", `{"actor":"alice","reason":"定义缺陷"}`)
	if code != http.StatusOK || !strings.Contains(body, `"state":"aborted"`) {
		t.Fatalf("abort = %d (body %s)", code, body)
	}
	// aborted 不可 complete。
	code, body = do(t, s, http.MethodPost, "/api/forward-paper/fp-1/complete", `{"actor":"carol"}`)
	wantCode(t, code, body, http.StatusConflict, "invalid_transition")

	// 读面：spec + 全部 run 行 + 当前态。
	code, body = do(t, s, http.MethodGet, "/api/forward-paper/fp-1", "")
	if code != http.StatusOK || !strings.Contains(body, `"state":"aborted"`) || !strings.Contains(body, `"runs":`) {
		t.Fatalf("get = %d (body %s)", code, body)
	}
	// 未知 paper ⇒ 404。
	code, body = do(t, s, http.MethodGet, "/api/forward-paper/no-such", "")
	wantCode(t, code, body, http.StatusNotFound, "paper_not_found")
}

func TestForwardPaperRoutesUnwiredWithoutStore(t *testing.T) {
	// store 未装配 ⇒ 六条路由不注册（404，由 mux 的缺省处理）——不给假读面。
	s := New(queue.NewMemory(queue.MemoryOptions{}), WithAuthorizer(allowAllAuthorizer{}), WithRateLimit(0, 0))
	code, _ := do(t, s, http.MethodGet, "/api/forward-paper/fp-1", "")
	if code != http.StatusNotFound {
		t.Fatalf("未装配 store 应 404，得到 %d", code)
	}
}
