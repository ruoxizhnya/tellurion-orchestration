package httpapi

// 网格搜索端点的 HTTP 腿（I-V24.P6，内存实现，无库）。
//
// 钉住三件事：
//   - 超预算 = 422 `budget_exceeded`，报文带判决（required / budget / reused）；
//   - 通过时 202 且判决随成功响应一起回；同请求重放 200；
//   - 预算与口径缺一即 400（没有预算就没有闸门，没有口径就没有可证明的身份）。

import (
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	"tellurion-orchestration/internal/queue"
)

func newGridServer(t *testing.T) *Server {
	t.Helper()
	m := queue.NewMemory(queue.MemoryOptions{Now: func() time.Time { return baseTime }})
	store := queue.NewMemoryParents(queue.MemoryOptions{
		Now:   func() time.Time { return baseTime },
		NewID: func() string { return "parent-grid" },
	})
	arts := queue.NewMemoryArtifacts(m)
	return New(m,
		WithParents(store),
		WithArtifacts(arts),
		WithEvidence(queue.NewMemoryEvidence(m)),
		WithReuseIndex(queue.NewMemoryReuseIndex(m, arts)),
		WithAuthorizer(allowAllAuthorizer{}),
	)
}

func gridBody(key string, budget int, caliber string) string {
	return fmt.Sprintf(`{
		"idempotency_key": %q,
		"base_run_spec": %s,
		"grid": {"lookback": [10, 20]},
		"budget": {"max_evaluations": %d},
		"caliber": %s}`, key, parentBaseSpec, budget, caliber)
}

const gridCaliberJSON = `{"dataset_snapshot_hash":"ds-1","engine_version":"engine-1"}`

func TestSubmitGridHTTP(t *testing.T) {
	t.Run("超预算 422 并带判决", func(t *testing.T) {
		s := newGridServer(t)
		code, resp := do(t, s, "POST", "/api/runs/grid", gridBody("grid-key-1", 1, gridCaliberJSON))
		if code != http.StatusUnprocessableEntity {
			t.Fatalf("status = %d, want 422 (body %s)", code, resp)
		}
		var body struct {
			Code   string `json:"code"`
			Budget struct {
				Planned  int `json:"planned"`
				Reused   int `json:"reused"`
				Required int `json:"required"`
				Budget   int `json:"budget"`
			} `json:"budget"`
		}
		if err := json.Unmarshal([]byte(resp), &body); err != nil {
			t.Fatalf("decode 422 body: %v (%s)", err, resp)
		}
		if body.Code != "budget_exceeded" {
			t.Fatalf("code = %q, want budget_exceeded", body.Code)
		}
		if body.Budget.Planned != 2 || body.Budget.Required != 2 || body.Budget.Budget != 1 {
			t.Fatalf("budget verdict = %+v, want planned=2 required=2 budget=1", body.Budget)
		}
	})

	t.Run("通过 202 且判决随响应回", func(t *testing.T) {
		s := newGridServer(t)
		code, resp := do(t, s, "POST", "/api/runs/grid", gridBody("grid-key-2", 2, gridCaliberJSON))
		if code != http.StatusAccepted {
			t.Fatalf("status = %d, want 202 (body %s)", code, resp)
		}
		var body struct {
			ParentJobID string `json:"parent_job_id"`
			Total       int    `json:"total"`
			Budget      struct {
				Required int `json:"required"`
				Reused   int `json:"reused"`
			} `json:"budget"`
		}
		if err := json.Unmarshal([]byte(resp), &body); err != nil {
			t.Fatalf("decode 202 body: %v (%s)", err, resp)
		}
		if body.ParentJobID != "parent-grid" || body.Total != 2 {
			t.Fatalf("body = %s, want parent-grid with total 2", resp)
		}
		if body.Budget.Required != 2 || body.Budget.Reused != 0 {
			t.Fatalf("budget verdict = %+v, want required=2 reused=0", body.Budget)
		}

		code, resp = do(t, s, "POST", "/api/runs/grid", gridBody("grid-key-2", 2, gridCaliberJSON))
		if code != http.StatusOK {
			t.Fatalf("replay status = %d, want 200 (body %s)", code, resp)
		}
	})

	t.Run("缺预算或缺口径 400", func(t *testing.T) {
		s := newGridServer(t)
		code, resp := do(t, s, "POST", "/api/runs/grid", gridBody("grid-key-3", 0, gridCaliberJSON))
		if code != http.StatusBadRequest {
			t.Fatalf("missing budget status = %d, want 400 (body %s)", code, resp)
		}
		// 口径交给复用门校验：缺 dataset 时命中不了，也就没法证明同值，必须 400。
		code, resp = do(t, s, "POST", "/api/runs/grid", gridBody("grid-key-4", 2, `{"engine_version":"engine-1"}`))
		if code != http.StatusBadRequest {
			t.Fatalf("missing caliber status = %d, want 400 (body %s)", code, resp)
		}
	})

	t.Run("缺幂等键 400", func(t *testing.T) {
		s := newGridServer(t)
		code, resp := do(t, s, "POST", "/api/runs/grid", gridBody("", 2, gridCaliberJSON))
		if code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400 (body %s)", code, resp)
		}
	})
}
