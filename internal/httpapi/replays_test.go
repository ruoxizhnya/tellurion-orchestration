package httpapi

// ORCH-V2-P1A-REPLAY-JOB 的 HTTP 腿与证据读面。
//
// 验收判据（工单 ①–④）：
//   - 同一 run_spec 提交两次 → 两条 task、父子关系正确；
//   - 证据坐标含三 hash + data_version + 数据集身份 + 调用参数；
//   - 子任务失败/超时 → failed 且不自动重试（max_attempts=1）；
//   - 调度器不比较结果、不下结论，只保证同参数可再次提交。

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"tellurion-orchestration/internal/queue"
)

const (
	replaySpecHTTP    = `{"kernel":"default","seed":42,"symbol":"600000.SH"}`
	replayDatasetHash = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	replayRiskHash    = "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210"
)

func newReplayServer(t *testing.T) (*Server, *queue.Memory, *queue.MemoryEvidence) {
	t.Helper()
	m := queue.NewMemory(queue.MemoryOptions{Now: func() time.Time { return baseTime }})
	evidence := queue.NewMemoryEvidence(m, queue.MemoryOptions{Now: func() time.Time { return baseTime }})
	s := New(m, WithAuthorizer(allowAllAuthorizer{}), WithEvidence(evidence))
	return s, m, evidence
}

func replayBody(spec, dataVersion string) string {
	return fmt.Sprintf(`{
		"parent_run_id": "run-parent",
		"run_spec": %s,
		"dataset": {"snapshot_hash": %q, "data_version": %q,
			"identity": {"universe": ["600000.SH"], "frequency": "1d"}},
		"risk_rules_hash": %q,
		"params": {"window": 20}
	}`, spec, replayDatasetHash, dataVersion, replayRiskHash)
}

func submitReplay(t *testing.T, s *Server, body string) replayResponse {
	t.Helper()
	code, resp := do(t, s, "POST", "/api/runs/replays", body)
	if code != 202 {
		t.Fatalf("submit replay: status = %d, want 202 (body %s)", code, resp)
	}
	var out replayResponse
	if err := json.Unmarshal([]byte(resp), &out); err != nil {
		t.Fatalf("replay body: %v\n%s", err, resp)
	}
	if out.RunID == "" || out.EvidenceID == "" || out.ParentRunID != "run-parent" {
		t.Fatalf("replay body = %s", resp)
	}
	return out
}

func TestReplayJob_SubmitAndParentChild(t *testing.T) {
	s, jobs, evidence := newReplayServer(t)
	body := replayBody(replaySpecHTTP, "1d:2026-11-29+1250=987654#c=3f2a")

	first := submitReplay(t, s, body)
	second := submitReplay(t, s, body)

	// 同一份冻结输入重放两次 = 两条 task（重放不是幂等键，工单 ④）。
	if first.RunID == second.RunID {
		t.Fatalf("same run_spec must yield two tasks, got %q twice", first.RunID)
	}

	for _, res := range []replayResponse{first, second} {
		job, err := jobs.Get(t.Context(), res.RunID)
		if err != nil {
			t.Fatalf("child %s: %v", res.RunID, err)
		}
		if job.Status != queue.RunPending {
			t.Fatalf("child status = %s, want pending", job.Status)
		}
		// 不静默重试：重放任务只跑一次（工单 ③ 的预算面）。
		if job.MaxAttempts != 1 {
			t.Fatalf("max_attempts = %d, want 1", job.MaxAttempts)
		}
		if string(job.RequestJSON) != `{"kernel":"default","seed":42,"symbol":"600000.SH"}` {
			t.Fatalf("child request = %s, want the original run_spec", job.RequestJSON)
		}
		rows, err := evidence.ListEvidence(t.Context(), res.RunID)
		if err != nil {
			t.Fatalf("evidence for %s: %v", res.RunID, err)
		}
		if len(rows) != 1 {
			t.Fatalf("evidence rows for %s = %d, want 1", res.RunID, len(rows))
		}
		if rows[0].ParentRunID != "run-parent" || rows[0].RunID != res.RunID {
			t.Fatalf("parent/child relation = %+v", rows[0])
		}
	}
}

func TestReplayJob_EvidenceCoordinates(t *testing.T) {
	s, jobs, _ := newReplayServer(t)
	const dataVersion = "1d:2026-11-29+1250=987654#c=3f2a"
	res := submitReplay(t, s, replayBody(replaySpecHTTP, dataVersion))

	code, body := do(t, s, "GET", "/api/runs/"+res.RunID+"/evidence", "")
	wantCode(t, code, body, 200, "")
	var list evidenceListBody
	if err := json.Unmarshal([]byte(body), &list); err != nil {
		t.Fatalf("evidence body: %v\n%s", err, body)
	}
	if list.RunID != res.RunID || len(list.Evidence) != 1 {
		t.Fatalf("evidence body = %s", body)
	}
	view := list.Evidence[0]
	if view.Kind != string(queue.EvidenceKindReplay) || view.ParentRunID != "run-parent" {
		t.Fatalf("evidence view = %+v", view)
	}
	if view.CreatedAt == nil || view.PayloadHash == "" {
		t.Fatalf("evidence view = %+v", view)
	}

	var payload map[string]json.RawMessage
	if err := json.Unmarshal(view.Payload, &payload); err != nil {
		t.Fatalf("payload: %v\n%s", err, view.Payload)
	}
	job, err := jobs.Get(t.Context(), res.RunID)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		"parent_run_id":         `"run-parent"`,
		"child_run_id":          `"` + res.RunID + `"`,
		"run_spec_hash":         `"` + job.RequestHash + `"`,
		"dataset_snapshot_hash": `"` + replayDatasetHash + `"`,
		"risk_rules_hash":       `"` + replayRiskHash + `"`,
		"data_version":          `"` + dataVersion + `"`,
	}
	for key, wantRaw := range want {
		if got := string(payload[key]); got != wantRaw {
			t.Fatalf("payload[%q] = %s, want %s", key, got, wantRaw)
		}
	}
	var dataset map[string]json.RawMessage
	if err := json.Unmarshal(payload["dataset"], &dataset); err != nil {
		t.Fatal(err)
	}
	if string(dataset["frequency"]) != `"1d"` {
		t.Fatalf("payload.dataset = %s", payload["dataset"])
	}
	if string(payload["params"]) != `{"window":20}` {
		t.Fatalf("payload.params = %s", payload["params"])
	}
	if string(payload["seed"]) != `42` {
		t.Fatalf("payload.seed = %s", payload["seed"])
	}

	// 破坏验证的 HTTP 面：改 run_spec 一个字段 ⇒ run_spec_hash 变。
	changed := submitReplay(t, s, replayBody(`{"kernel":"default","seed":7,"symbol":"600000.SH"}`, dataVersion))
	if changed.RunSpecHash == res.RunSpecHash {
		t.Fatal("changing run_spec must change run_spec_hash")
	}
	code, body = do(t, s, "GET", "/api/runs/"+changed.RunID+"/evidence", "")
	wantCode(t, code, body, 200, "")
	var changedList evidenceListBody
	if err := json.Unmarshal([]byte(body), &changedList); err != nil {
		t.Fatal(err)
	}
	var changedPayload map[string]json.RawMessage
	if err := json.Unmarshal(changedList.Evidence[0].Payload, &changedPayload); err != nil {
		t.Fatal(err)
	}
	if string(changedPayload["run_spec_hash"]) == string(payload["run_spec_hash"]) {
		t.Fatal("evidence coordinate run_spec_hash did not change with run_spec")
	}
}

func TestReplayJob_RejectsIncompleteInput(t *testing.T) {
	s, jobs, _ := newReplayServer(t)
	for name, body := range map[string]string{
		"missing dataset hash": replayBody(replaySpecHTTP, ""),
		"run_spec not object": fmt.Sprintf(`{"parent_run_id":"p","run_spec":[1],"dataset":
			{"snapshot_hash":%q,"data_version":"v"}}`, replayDatasetHash),
		"unknown field": fmt.Sprintf(`{"parent_run_id":"p","run_spec":%s,"dataset":
			{"snapshot_hash":%q,"data_version":"v"},"idempotency_key":"x"}`, replaySpecHTTP, replayDatasetHash),
	} {
		t.Run(name, func(t *testing.T) {
			doWant(t, s, "POST", "/api/runs/replays", body, 400, "invalid_params")
		})
	}
	if rows, _ := jobs.List(t.Context(), queue.ListFilter{}); len(rows) != 0 {
		t.Fatalf("rejected submissions enqueued %d runs, want 0", len(rows))
	}
}

func TestReplayJob_FailedChildDoesNotRetry(t *testing.T) {
	s, jobs, _ := newReplayServer(t)
	res := submitReplay(t, s, replayBody(replaySpecHTTP, "dv-1"))

	if _, err := jobs.Claim(t.Context(), "worker-1", time.Nanosecond); err != nil {
		t.Fatalf("claim: %v", err)
	}
	// 租约过期一次：max_attempts=1 ⇒ 直接 failed，不回到 pending。
	if n, err := jobs.ReapExpired(t.Context(), baseTime.Add(time.Second)); err != nil || n != 1 {
		t.Fatalf("reap = %d, err = %v; want 1", n, err)
	}
	job, err := jobs.Get(t.Context(), res.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != queue.RunFailed || job.Attempts != 1 || job.MaxAttempts != 1 {
		t.Fatalf("job = status %s, attempts %d/%d; want failed 1/1", job.Status, job.Attempts, job.MaxAttempts)
	}
	// 再回收一轮也不会重投。
	if _, err := jobs.ReapExpired(t.Context(), baseTime.Add(2*time.Second)); err != nil {
		t.Fatal(err)
	}
	job, err = jobs.Get(t.Context(), res.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != queue.RunFailed || job.Attempts != 1 {
		t.Fatalf("after second reap: status %s, attempts %d; want failed 1", job.Status, job.Attempts)
	}
}

func TestEvidenceRead_UnknownRunAndUnwired(t *testing.T) {
	s, _, _ := newReplayServer(t)
	doWant(t, s, "GET", "/api/runs/missing/evidence", "", 404, "job_not_found")

	// 未装配证据门就不注册读面：不给「这个 run 没有证据」的假 404 语义。
	plain, _ := newServer()
	code, body := do(t, plain, "GET", "/api/runs/whatever/evidence", "")
	if code != 404 {
		t.Fatalf("unwired evidence read status = %d, want 404 (body %s)", code, body)
	}
}

// 上游原文按原字节回读：证据存的是响应本体，不是重编码后的副本。
func TestEvidenceRead_ResponseBytesAreVerbatim(t *testing.T) {
	store := queue.NewMemoryEvidence(nil)
	raw := json.RawMessage(`{"b": 2, "a": 1}`)
	saved, err := store.SaveEvidence(t.Context(), &queue.EvidenceRecord{
		Kind:     queue.EvidenceKindCorrelation,
		RunID:    "run-x",
		Payload:  json.RawMessage(`{"baseline_run_ids":["v1"],"candidate_run_id":"run-x","window":5,"threshold":0.5,"method_version":"m1"}`),
		Response: raw,
	})
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(raw)
	if saved.ResponseHash != hex.EncodeToString(sum[:]) {
		t.Fatalf("response_hash = %q, want sha256(raw)", saved.ResponseHash)
	}
	if string(saved.Response) != string(raw) {
		t.Fatalf("response bytes = %s, want %s", saved.Response, raw)
	}
	if !strings.Contains(string(saved.Payload), `"method_version":"m1"`) {
		t.Fatalf("payload = %s", saved.Payload)
	}
}
