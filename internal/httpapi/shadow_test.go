package httpapi

// 影子提交端点的 HTTP 腿（I-V25.P4，内存实现，无库）。
//
// 钉住：202 新建 / 200 幂等重放 / 400 坐标不全 / 429 影子车道满（**不是** 503）。
// 响应必须回 run_id + priority：调用方要能自己核对「它进的是影子车道」。

import (
	"encoding/json"
	"net/http"
	"testing"

	"tellurion-orchestration/internal/queue"
)

func newShadowServer(t *testing.T, opts ...queue.MemoryOptions) *Server {
	t.Helper()
	m := queue.NewMemory(opts...)
	return New(m,
		WithEvidence(queue.NewMemoryEvidence(m)),
		WithAuthorizer(allowAllAuthorizer{}),
	)
}

func shadowBody(key string) string {
	raw, _ := json.Marshal(key)
	return `{"idempotency_key": ` + string(raw) + `,
		"run_spec": {"strategy":"momentum","lookback":20},
		"baseline": {"run_id":"baseline-run","run_spec_hash":"sha256:baseline"},
		"shadow_spec_hash": "sha256:shadow-spec"}`
}

func TestSubmitShadowHTTP(t *testing.T) {
	t.Run("新建 202 且回影子车道", func(t *testing.T) {
		s := newShadowServer(t)
		code, resp := do(t, s, "POST", "/api/runs/shadow", shadowBody("shadow-http-1"))
		if code != http.StatusAccepted {
			t.Fatalf("status = %d, want 202 (body %s)", code, resp)
		}
		var body struct {
			RunID      string `json:"run_id"`
			Status     string `json:"status"`
			Priority   int    `json:"priority"`
			EvidenceID string `json:"evidence_id"`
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

		code, resp = do(t, s, "POST", "/api/runs/shadow", shadowBody("shadow-http-1"))
		if code != http.StatusOK {
			t.Fatalf("replay status = %d, want 200 (body %s)", code, resp)
		}
	})

	t.Run("坐标不全 400", func(t *testing.T) {
		s := newShadowServer(t)
		code, resp := do(t, s, "POST", "/api/runs/shadow", `{"idempotency_key":"k","run_spec":{"a":1}}`)
		if code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400 (body %s)", code, resp)
		}
	})

	t.Run("影子车道满 429 而不是 503", func(t *testing.T) {
		s := newShadowServer(t, queue.MemoryOptions{MaxShadowPending: 1})
		if code, resp := do(t, s, "POST", "/api/runs/shadow", shadowBody("shadow-http-full-1")); code != http.StatusAccepted {
			t.Fatalf("first shadow status = %d (body %s)", code, resp)
		}
		code, resp := do(t, s, "POST", "/api/runs/shadow", shadowBody("shadow-http-full-2"))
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
