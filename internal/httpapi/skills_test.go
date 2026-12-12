package httpapi

// 技能运行面的 HTTP 腿（I-V40.P3，内存实现，无库）。
//
// 钉住：202 新建 / 200 幂等重放 / 400 入参错 / 200 读面 / 404 未知 id，
// 以及**提交人可追**：鉴权闸放行时的身份落进 `submitted_by`（开放装配归一成
// `open-access`，与限流分桶同一个词）。

import (
	"encoding/json"
	"fmt"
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
	"backtest": {"strategy_id":"s-1","universe":"600000.SH","start_date":"2026-01-01"}
}`

// TestSkillHTTPBodyCarriesCoreAsyncShape 钉住夹具与真实 core 的异步形状一致
// （C1，2026-12-12）：core 的 `classifyBacktestRequest` 要求 `strategy_id` 与
// `universe` 两件套齐全，缺 universe 直接 400「async backtest requires
// universe」。此前夹具只有 strategy_id，fake core 不回 400，只有接真 core 才暴露。
func TestSkillHTTPBodyCarriesCoreAsyncShape(t *testing.T) {
	var envelope struct {
		Backtest map[string]json.RawMessage `json:"backtest"`
	}
	if err := json.Unmarshal([]byte(skillHTTPBody), &envelope); err != nil {
		t.Fatalf("decode fixture: %v", err)
	}
	for _, field := range []string{"strategy_id", "universe"} {
		var s string
		raw, ok := envelope.Backtest[field]
		if !ok {
			t.Fatalf("fixture backtest missing %q: %s", field, skillHTTPBody)
		}
		if err := json.Unmarshal(raw, &s); err != nil || strings.TrimSpace(s) == "" {
			t.Fatalf("fixture backtest.%s = %s (err %v), want non-empty string", field, raw, err)
		}
	}
}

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
			"backtest":{"strategy_id":"s-1","universe":"600000.SH","start_date":"2026-01-01"}}`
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

// TestGetSkillEvidenceHTTP 钉住证据合并后的读面：技能证据在 `run.run_evidence`
// （kind=skill，主体 skill_job），一次查全七项，不需要调用方拼 `run.skill_jobs`。
func TestGetSkillEvidenceHTTP(t *testing.T) {
	m := queue.NewMemory()
	skills := queue.NewMemorySkills()
	evidence := queue.NewMemoryEvidence(nil)
	s := New(m, WithSkillJobs(skills), WithEvidence(evidence), WithAuthorizer(allowAllAuthorizer{}))

	code, resp := do(t, s, "POST", "/api/runs/skills", skillHTTPBody)
	if code != http.StatusAccepted {
		t.Fatalf("submit = %d (%s), want 202", code, resp)
	}
	var created struct {
		JobID            string `json:"job_id"`
		LockedParamsHash string `json:"locked_params_hash"`
	}
	if err := json.Unmarshal([]byte(resp), &created); err != nil {
		t.Fatalf("decode submit body: %v", err)
	}
	// 显式提交只能落在主车道：触发来源与优先级是行上的值，不是调用方参数。
	var lane struct {
		TriggerKind string `json:"trigger_kind"`
		Priority    int    `json:"priority"`
	}
	code, resp = do(t, s, "GET", "/api/runs/skills/"+created.JobID, "")
	if code != http.StatusOK {
		t.Fatalf("get skill = %d (%s), want 200", code, resp)
	}
	if err := json.Unmarshal([]byte(resp), &lane); err != nil {
		t.Fatalf("decode skill row: %v", err)
	}
	if lane.TriggerKind != "explicit" || lane.Priority != 0 {
		t.Fatalf("提交面车道 = %q/%d, want explicit/0", lane.TriggerKind, lane.Priority)
	}

	// 还没收尾：200 空数组（「没记过」是可观测事实，不是错误）。
	code, resp = do(t, s, "GET", "/api/runs/skills/"+created.JobID+"/evidence", "")
	if code != http.StatusOK {
		t.Fatalf("empty evidence = %d (%s), want 200", code, resp)
	}
	var empty struct {
		JobID    string            `json:"job_id"`
		Evidence []json.RawMessage `json:"evidence"`
	}
	if err := json.Unmarshal([]byte(resp), &empty); err != nil {
		t.Fatalf("decode empty body: %v", err)
	}
	if empty.JobID != created.JobID || len(empty.Evidence) != 0 {
		t.Fatalf("empty body = %s, want job_id + []", resp)
	}

	rawParams := `{"fill_timing":"next_open","slippage_rate":0.00030,"commission_rate":0.0001}`
	payload := fmt.Sprintf(`{"skill_name":"grid-search","skill_version":"1.2.0",`+
		`"locked_params_raw":%q,"locked_params_hash":%q,"submitted_by":"open-access",`+
		`"attempts":0,"max_attempts":3,"status":"completed","result_status":"completed",`+
		`"failure_kind":"","error_code":"","core_run_id":"core-run-9"}`, rawParams, created.LockedParamsHash)
	if _, err := evidence.SaveEvidence(t.Context(), &queue.EvidenceRecord{
		Kind:        queue.EvidenceKindSkill,
		SubjectKind: queue.SubjectKindSkillJob,
		SubjectID:   created.JobID,
		Payload:     []byte(payload),
	}); err != nil {
		t.Fatalf("save skill evidence: %v", err)
	}

	code, resp = do(t, s, "GET", "/api/runs/skills/"+created.JobID+"/evidence", "")
	if code != http.StatusOK {
		t.Fatalf("evidence = %d (%s), want 200", code, resp)
	}
	var body struct {
		JobID    string `json:"job_id"`
		Evidence []struct {
			Kind        string                     `json:"kind"`
			SubjectKind string                     `json:"subject_kind"`
			SubjectID   string                     `json:"subject_id"`
			RunID       string                     `json:"run_id"`
			Payload     map[string]json.RawMessage `json:"payload"`
		} `json:"evidence"`
	}
	if err := json.Unmarshal([]byte(resp), &body); err != nil {
		t.Fatalf("decode evidence body: %v (%s)", err, resp)
	}
	if len(body.Evidence) != 1 {
		t.Fatalf("evidence rows = %d, want 1 (body %s)", len(body.Evidence), resp)
	}
	row := body.Evidence[0]
	if row.Kind != string(queue.EvidenceKindSkill) || row.SubjectKind != queue.SubjectKindSkillJob || row.SubjectID != created.JobID {
		t.Fatalf("row subject = %s/%s/%s, want skill/skill_job/%s", row.Kind, row.SubjectKind, row.SubjectID, created.JobID)
	}
	if row.RunID != "" {
		t.Fatalf("run_id = %q, want empty (subject is a skill job)", row.RunID)
	}
	for _, key := range []string{
		"skill_name", "skill_version", "locked_params_raw", "locked_params_hash",
		"submitted_by", "attempts", "max_attempts", "status", "result_status",
		"error_code", "core_run_id",
	} {
		if _, ok := row.Payload[key]; !ok {
			t.Fatalf("payload missing %q: %s", key, resp)
		}
	}
	var raw string
	if err := json.Unmarshal(row.Payload["locked_params_raw"], &raw); err != nil || raw != rawParams {
		t.Fatalf("locked_params_raw = %q (err %v), want verbatim %q", raw, err, rawParams)
	}

	// 未知技能行：404 `skill_job_not_found`（不是空数组，也不是 catch-all 的 500）。
	code, resp = do(t, s, "GET", "/api/runs/skills/nope/evidence", "")
	if code != http.StatusNotFound || !strings.Contains(resp, "skill_job_not_found") {
		t.Fatalf("unknown id = %d (%s), want 404 skill_job_not_found", code, resp)
	}
}
