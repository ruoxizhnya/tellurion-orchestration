package httpapi

// 技能运行面的 HTTP 腿（I-V40.P3，内存实现，无库）。
//
// 钉住：202 新建 / 200 幂等重放 / 400 入参错 / 200 读面 / 404 未知 id，
// 以及**提交人可追**：鉴权闸放行时的身份落进 `submitted_by`（开放装配归一成
// `open-access`，与限流分桶同一个词）。

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"tellurion-orchestration/internal/queue"
)

// principalAuthorizer 是一个「有身份」的鉴权闸：用来验证身份真的落到了行上。
type principalAuthorizer struct{ principal string }

func (a principalAuthorizer) Authorize(*http.Request) (string, error) { return a.principal, nil }

func newSkillServer(t *testing.T, auth Authorizer) (*Server, *queue.MemorySkills) {
	t.Helper()
	m := queue.NewMemory()
	skills := queue.NewMemorySkills()
	return New(m, WithSkillJobs(skills), WithAuthorizer(auth)), skills
}

const skillHTTPBody = `{
	"idempotency_key": "skill-http-1",
	"skill_name": "grid-search",
	"skill_version": "1.2.0",
	"locked_params": {"fill_timing":"next_open","slippage_rate":0.00030,"commission_rate":0.0001},
	"backtest": {"strategy_id":"s-1","start_date":"2026-01-01"}
}`

func TestSubmitSkillHTTP(t *testing.T) {
	t.Run("新建 202 且回技能身份", func(t *testing.T) {
		s, _ := newSkillServer(t, principalAuthorizer{principal: "svc-analytics"})
		code, resp := do(t, s, "POST", "/api/runs/skills", skillHTTPBody)
		if code != http.StatusAccepted {
			t.Fatalf("status = %d, want 202 (body %s)", code, resp)
		}
		var body struct {
			JobID            string `json:"job_id"`
			Status           string `json:"status"`
			SkillName        string `json:"skill_name"`
			SkillVersion     string `json:"skill_version"`
			LockedParamsHash string `json:"locked_params_hash"`
			SubmittedBy      string `json:"submitted_by"`
			MaxAttempts      int    `json:"max_attempts"`
		}
		if err := json.Unmarshal([]byte(resp), &body); err != nil {
			t.Fatalf("decode 202 body: %v (%s)", err, resp)
		}
		if body.JobID == "" {
			t.Fatalf("body = %s, want job_id", resp)
		}
		if body.Status != string(queue.RunPending) {
			t.Fatalf("status = %q, want pending", body.Status)
		}
		if body.SkillName != "grid-search" || body.SkillVersion != "1.2.0" {
			t.Fatalf("skill = %s@%s, want grid-search@1.2.0", body.SkillName, body.SkillVersion)
		}
		if len(body.LockedParamsHash) != 64 {
			t.Fatalf("locked_params_hash = %q, want sha256 hex", body.LockedParamsHash)
		}
		// 谁提交的：鉴权闸放行时的身份，不是空串。
		if body.SubmittedBy != "svc-analytics" {
			t.Fatalf("submitted_by = %q, want svc-analytics", body.SubmittedBy)
		}
		if body.MaxAttempts <= 0 {
			t.Fatalf("max_attempts = %d, want resolved default", body.MaxAttempts)
		}

		code, resp = do(t, s, "POST", "/api/runs/skills", skillHTTPBody)
		if code != http.StatusOK {
			t.Fatalf("replay status = %d, want 200 (body %s)", code, resp)
		}
		var replay struct {
			IdempotentReplay bool `json:"idempotent_replay"`
		}
		if err := json.Unmarshal([]byte(resp), &replay); err != nil || !replay.IdempotentReplay {
			t.Fatalf("replay body = %s (err %v), want idempotent_replay=true", resp, err)
		}
	})

	t.Run("开放装配也留得下提交人", func(t *testing.T) {
		s, _ := newSkillServer(t, allowAllAuthorizer{})
		code, resp := do(t, s, "POST", "/api/runs/skills", skillHTTPBody)
		if code != http.StatusAccepted {
			t.Fatalf("status = %d, want 202 (body %s)", code, resp)
		}
		var body struct {
			SubmittedBy string `json:"submitted_by"`
		}
		if err := json.Unmarshal([]byte(resp), &body); err != nil {
			t.Fatalf("decode body: %v", err)
		}
		if body.SubmittedBy != "open-access" {
			t.Fatalf("submitted_by = %q, want open-access（开放装配不留空串）", body.SubmittedBy)
		}
	})

	t.Run("锁定参数缺失 400", func(t *testing.T) {
		s, _ := newSkillServer(t, allowAllAuthorizer{})
		body := `{"idempotency_key":"k","skill_name":"s","skill_version":"1","backtest":{}}`
		code, resp := do(t, s, "POST", "/api/runs/skills", body)
		if code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400 (body %s)", code, resp)
		}
		if !strings.Contains(resp, "locked_params") {
			t.Fatalf("body = %s, want it to name locked_params", resp)
		}
	})

	t.Run("锁定参数非对象 400", func(t *testing.T) {
		s, _ := newSkillServer(t, allowAllAuthorizer{})
		body := `{"idempotency_key":"k","skill_name":"s","skill_version":"1","locked_params":[],"backtest":{}}`
		code, resp := do(t, s, "POST", "/api/runs/skills", body)
		if code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400 (body %s)", code, resp)
		}
	})

	t.Run("同键换锁定参数 409", func(t *testing.T) {
		s, _ := newSkillServer(t, allowAllAuthorizer{})
		if code, resp := do(t, s, "POST", "/api/runs/skills", skillHTTPBody); code != http.StatusAccepted {
			t.Fatalf("first submit = %d (%s), want 202", code, resp)
		}
		other := `{"idempotency_key":"skill-http-1","skill_name":"grid-search","skill_version":"1.2.0",
			"locked_params":{"fill_timing":"next_open","slippage_rate":0.001,"commission_rate":0.0001},
			"backtest":{"strategy_id":"s-1","start_date":"2026-01-01"}}`
		code, resp := do(t, s, "POST", "/api/runs/skills", other)
		if code != http.StatusConflict {
			t.Fatalf("conflicting submit = %d, want 409 (body %s)", code, resp)
		}
	})
}

func TestGetSkillHTTP(t *testing.T) {
	s, _ := newSkillServer(t, principalAuthorizer{principal: "svc-core"})
	code, resp := do(t, s, "POST", "/api/runs/skills", skillHTTPBody)
	if code != http.StatusAccepted {
		t.Fatalf("submit = %d (%s), want 202", code, resp)
	}
	var created struct {
		JobID string `json:"job_id"`
	}
	if err := json.Unmarshal([]byte(resp), &created); err != nil {
		t.Fatalf("decode submit body: %v", err)
	}

	code, resp = do(t, s, "GET", "/api/runs/skills/"+created.JobID, "")
	if code != http.StatusOK {
		t.Fatalf("get = %d (%s), want 200", code, resp)
	}
	var row queue.SkillJob
	if err := json.Unmarshal([]byte(resp), &row); err != nil {
		t.Fatalf("decode skill row: %v", err)
	}
	// 读面必须把六件证据原样答出（ADR 0005 的「行即证据」）。
	if row.SkillName != "grid-search" || row.SkillVersion != "1.2.0" {
		t.Fatalf("skill = %s@%s", row.SkillName, row.SkillVersion)
	}
	if string(row.LockedParams) != `{"fill_timing":"next_open","slippage_rate":0.00030,"commission_rate":0.0001}` {
		t.Fatalf("locked_params = %s, want the submitted bytes verbatim", row.LockedParams)
	}
	if row.LockedParamsHash == "" || row.SubmittedBy != "svc-core" {
		t.Fatalf("row = %+v, want hash + submitted_by", row)
	}
	if row.Attempts != 0 || row.MaxAttempts == 0 || row.Status != queue.RunPending {
		t.Fatalf("row = %+v, want pending with attempts/budget", row)
	}

	// 未知 id：404 且码可读（不是 catch-all 的 500）。
	code, resp = do(t, s, "GET", "/api/runs/skills/nope", "")
	if code != http.StatusNotFound {
		t.Fatalf("unknown id = %d (%s), want 404", code, resp)
	}
}
