package httpapi

// 影子提交端点的 HTTP 腿（I-V25.P4，内存实现，无库）。
//
// 钉住：202 新建 / 200 幂等重放 / 400 坐标不全 / 429 影子车道满（**不是** 503）。
// 响应必须回 run_id + priority：调用方要能自己核对「它进的是影子车道」。

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"tellurion-orchestration/internal/queue"
)

// newShadowServer 装配内存队列 + 证据门，并种一条**已收尾且带 shadow_spec 证据**
// 的基线 run：口径指纹只能从基线证据搬运（V-25.P2），没有它收单就该拒绝。
func newShadowServer(t *testing.T, opts ...queue.MemoryOptions) (*Server, string) {
	t.Helper()
	m := queue.NewMemory(opts...)
	ev := queue.NewMemoryEvidence(m)
	baselineID := seedShadowBaseline(t, m, ev)
	return New(m,
		WithEvidence(ev),
		WithAuthorizer(allowAllAuthorizer{}),
	), baselineID
}

func seedShadowBaseline(t *testing.T, m *queue.Memory, ev *queue.MemoryEvidence) string {
	t.Helper()
	ctx := t.Context()
	baseline, _, err := m.Enqueue(ctx, &queue.RunRecord{
		IdempotencyKey: "http-baseline",
		RequestJSON:    json.RawMessage(`{"strategy":"momentum"}`),
	})
	if err != nil {
		t.Fatalf("seed baseline: %v", err)
	}
	if _, err := ev.SaveEvidence(ctx, &queue.EvidenceRecord{
		Kind:  queue.EvidenceKindShadowSpec,
		RunID: baseline.ID,
		Payload: json.RawMessage(`{"time_window":"2021-01-04~2023-12-29","universe":"index=000300.SH;pool=",` +
			`"cost":"model=linear;slippage=0.0005;fees={}","matching":"fill_timing=next_open;price_limit=ashare_10pct;t_plus=t+1;lot=100",` +
			`"turnover":{"state":"not_attached"},"hash":"sha256:shadow-spec"}`),
	}); err != nil {
		t.Fatalf("seed baseline shadow_spec evidence: %v", err)
	}
	if _, err := m.Claim(ctx, "seed-worker", time.Minute); err != nil {
		t.Fatalf("claim baseline: %v", err)
	}
	if err := m.Complete(ctx, baseline.ID, "seed-worker", string(queue.ResultCompleted), "backtest:"+baseline.ID); err != nil {
		t.Fatalf("complete baseline: %v", err)
	}
	return baseline.ID
}

func shadowBody(key, baselineRunID string) string {
	raw, _ := json.Marshal(key)
	baseline, _ := json.Marshal(baselineRunID)
	return `{"idempotency_key": ` + string(raw) + `,
		"run_spec": {"strategy":"momentum","lookback":20},
		"baseline": {"run_id":` + string(baseline) + `,"run_spec_hash":"sha256:baseline"}}`
}

func TestSubmitShadowHTTP(t *testing.T) {
	t.Run("新建 202 且回影子车道", func(t *testing.T) {
		s, baselineID := newShadowServer(t)
		code, resp := do(t, s, "POST", "/api/runs/shadow", shadowBody("shadow-http-1", baselineID))
		if code != http.StatusAccepted {
			t.Fatalf("status = %d, want 202 (body %s)", code, resp)
		}
		var body struct {
			RunID          string `json:"run_id"`
			Status         string `json:"status"`
			Priority       int    `json:"priority"`
			ShadowSpecHash string `json:"shadow_spec_hash"`
			EvidenceID     string `json:"evidence_id"`
		}
		if err := json.Unmarshal([]byte(resp), &body); err != nil {
			t.Fatalf("decode 202 body: %v (%s)", err, resp)
		}
		if body.RunID == "" || body.EvidenceID == "" {
			t.Fatalf("body = %s, want run_id and evidence_id", resp)
		}
		if body.Priority != queue.ShadowPriority {
			t.Fatalf("priority = %d, want %d", body.Priority, queue.ShadowPriority)
		}
		if body.Status != string(queue.RunPending) {
			t.Fatalf("status = %q, want pending", body.Status)
		}
		// 响应的指纹来自基线证据，而不是请求体。
		if body.ShadowSpecHash != "sha256:shadow-spec" {
			t.Fatalf("shadow_spec_hash = %q, want the baseline evidence value", body.ShadowSpecHash)
		}

		code, resp = do(t, s, "POST", "/api/runs/shadow", shadowBody("shadow-http-1", baselineID))
		if code != http.StatusOK {
			t.Fatalf("replay status = %d, want 200 (body %s)", code, resp)
		}
	})

	t.Run("坐标不全 400", func(t *testing.T) {
		s, baselineID := newShadowServer(t)
		_ = baselineID
		code, resp := do(t, s, "POST", "/api/runs/shadow", `{"idempotency_key":"k","run_spec":{"a":1}}`)
		if code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400 (body %s)", code, resp)
		}
	})

	// 破坏判据③：调用方再传 shadow_spec_hash 必须 400（DisallowUnknownFields），
	// 不能悄悄接受一个「自报口径」的输入。
	t.Run("调用方自报口径指纹 400", func(t *testing.T) {
		s, baselineID := newShadowServer(t)
		raw, _ := json.Marshal(baselineID)
		body := `{"idempotency_key":"shadow-self-report","run_spec":{"a":1},` +
			`"baseline":{"run_id":` + string(raw) + `,"run_spec_hash":"sha256:baseline"},` +
			`"shadow_spec_hash":"sha256:whatever"}`
		code, resp := do(t, s, "POST", "/api/runs/shadow", body)
		if code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400 (body %s)", code, resp)
		}
		if !strings.Contains(resp, "shadow_spec_hash") {
			t.Fatalf("body = %s, want it to name the rejected field", resp)
		}
	})

	// 破坏判据④：基线没有 shadow_spec 证据 ⇒ 400 并点名，不能当成「没给就空着」。
	t.Run("基线缺口径锁证据 400", func(t *testing.T) {
		m := queue.NewMemory()
		s := New(m, WithEvidence(queue.NewMemoryEvidence(m)), WithAuthorizer(allowAllAuthorizer{}))
		baseline, _, err := m.Enqueue(t.Context(), &queue.RunRecord{IdempotencyKey: "no-spec-baseline", RequestJSON: json.RawMessage(`{"a":1}`)})
		if err != nil {
			t.Fatalf("seed baseline: %v", err)
		}
		code, resp := do(t, s, "POST", "/api/runs/shadow", shadowBody("shadow-http-no-spec", baseline.ID))
		if code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400 (body %s)", code, resp)
		}
		if !strings.Contains(resp, "shadow_spec") {
			t.Fatalf("body = %s, want it to name the missing evidence kind", resp)
		}
	})

	t.Run("影子车道满 429 而不是 503", func(t *testing.T) {
		s, baselineID := newShadowServer(t, queue.MemoryOptions{MaxShadowPending: 1})
		if code, resp := do(t, s, "POST", "/api/runs/shadow", shadowBody("shadow-http-full-1", baselineID)); code != http.StatusAccepted {
			t.Fatalf("first shadow status = %d (body %s)", code, resp)
		}
		code, resp := do(t, s, "POST", "/api/runs/shadow", shadowBody("shadow-http-full-2", baselineID))
		if code != http.StatusTooManyRequests {
			t.Fatalf("second shadow status = %d, want 429 (body %s)", code, resp)
		}
		var body struct {
			Code string `json:"code"`
		}
		if err := json.Unmarshal([]byte(resp), &body); err != nil {
			t.Fatalf("decode 429 body: %v (%s)", err, resp)
		}
		if body.Code != "shadow_lane_full" {
			t.Fatalf("code = %q, want shadow_lane_full", body.Code)
		}
	})
}
