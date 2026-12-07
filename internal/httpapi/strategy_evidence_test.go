package httpapi

// V3 M2 T2 · 三类策略级报告证据端点与 EvidenceBundle 读面的 HTTP 判据（2026-12-07）。
//
// 钉住六件事：
//  1. 三类报告首写 201 / 幂等 200；半成品 400；
//  2. 报告声明的 `definition_hash` ≠ run 绑定的定义 ⇒ 409 `strategy_definition_mismatch`；
//  3. run 没有 trial 绑定（或 M0 遗留 NULL）⇒ 409 `definition_unbound`；
//  4. bundle 读面：7 类逐类三态；非协议 run ⇒ 全类 `unavailable + not_protocol_run`（200）；
//  5. 协议不存在 ⇒ 404 `protocol_not_found`；缺 strategy_ref ⇒ 400；
//  6. 定义读面未装配 ⇒ `strategy_identity` unavailable + `definition_reader_unwired`。

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/ruoxizhnya/tellurion-contracts/evidence"

	"tellurion-orchestration/internal/queue"
	"tellurion-orchestration/internal/research"
)

const (
	bundleDef      = "1111111111111111111111111111111111111111111111111111111111111111"
	bundleForeign  = "2222222222222222222222222222222222222222222222222222222222222222"
	bundleProto    = "3333333333333333333333333333333333333333333333333333333333333333"
	bundleReportRh = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
)

type stubDefinitionReader struct{ def string }

func (s stubDefinitionReader) ReadDefinitionHash(ctx context.Context, strategyRef, definitionHash string) (string, error) {
	if definitionHash == s.def {
		return definitionHash, nil
	}
	return "", fmt.Errorf("strategy %s: definition %s not found", strategyRef, definitionHash)
}

func newBundleServer(t *testing.T) (*Server, *research.MemoryStore, *queue.MemoryEvidence) {
	t.Helper()
	clock := func() time.Time { return baseTime }
	m := queue.NewMemory(queue.MemoryOptions{Now: clock})
	ev := queue.NewMemoryEvidence(m, queue.MemoryOptions{Now: clock})
	rs := research.NewMemoryStore()
	s := New(m,
		WithAuthorizer(allowAllAuthorizer{}),
		WithEvidence(ev),
		WithResearch(rs, nil, nil),
		WithDefinitionReader(stubDefinitionReader{def: bundleDef}),
	)
	return s, rs, ev
}

func saveBundleProtocol(t *testing.T, rs *research.MemoryStore) {
	t.Helper()
	if _, err := rs.SaveProtocol(context.Background(), research.StoredProtocol{
		ProtocolID:  "m2-bundle",
		Version:     "v1",
		ContentHash: bundleProto,
	}); err != nil {
		t.Fatalf("save protocol: %v", err)
	}
}

func bindTrial(t *testing.T, rs *research.MemoryStore, trialID, runID, def string) {
	t.Helper()
	if _, err := rs.AppendTrial(context.Background(), research.Trial{
		ProtocolHash:    bundleProto,
		ProtocolID:      "m2-bundle",
		ProtocolVersion: "v1",
		TrialID:         trialID,
		Attempt:         1,
		RunID:           runID,
		DefinitionHash:  def,
		Status:          research.StatusFailed,
		CreatedAt:       baseTime,
	}); err != nil {
		t.Fatalf("append trial %s: %v", trialID, err)
	}
}

func bundleReportBody(def string) string {
	return `{"report_ref":"analytics://diff/r1","report_hash":"` + bundleReportRh + `",` +
		`"conclusion":"inconsistent_attributed","completed":true,"definition_hash":"` + def + `"}`
}

func bundleShadowBody(runID string) string {
	return `{"baseline_run_id":"run-base","baseline_run_spec_hash":"sha256:base",` +
		`"shadow_spec_hash":"sha256:spec","candidate_run_id":"` + runID + `",` +
		`"candidate_version_hash":"sha256:cand","baseline_version_hash":"sha256:base-v",` +
		`"report_ref":"analytics://shadow/r1",` +
		`"report_hash":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",` +
		`"basis":"out_of_sample","complete":true,"metrics_total":5,"metrics_failed":0}`
}

func bundleOOSBody(runID string) string {
	return `{"candidate_run_id":"` + runID + `","candidate_version_hash":"sha256:cand",` +
		`"basis":"out_of_sample","report_ref":"core://wfa/r1",` +
		`"report_hash":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",` +
		`"completed":true,"passed":true,"windows":8,"isolation_gap_days":8,` +
		`"train_days":250,"test_days":60,"step_days":60}`
}

func bundleReviewBody(kind string) string {
	return `{"report_ref":"analytics://` + kind + `/r1","report_hash":"` + bundleReportRh + `",` +
		`"conclusion":"approved","completed":true,"definition_hash":"` + bundleDef + `"}`
}

func saveBundleRow(t *testing.T, ev *queue.MemoryEvidence, runID string, kind queue.EvidenceKind, payload string) {
	t.Helper()
	if _, err := ev.SaveEvidence(context.Background(), &queue.EvidenceRecord{
		Kind: kind, RunID: runID, Payload: json.RawMessage(payload),
	}); err != nil {
		t.Fatalf("save %s on %s: %v", kind, runID, err)
	}
}

func errorCodeOf(t *testing.T, body string) string {
	t.Helper()
	var eb struct {
		Error string `json:"error"`
		Code  string `json:"code"`
	}
	if err := json.Unmarshal([]byte(body), &eb); err != nil {
		t.Fatalf("响应不是错误体：%v\n%s", err, body)
	}
	return eb.Code
}

func TestStrategyReportEvidenceEndpoints(t *testing.T) {
	s, rs, _ := newBundleServer(t)
	saveBundleProtocol(t, rs)
	job := submitJob(t, s, "m2-report", runSpecA)
	bindTrial(t, rs, "t-report", job, bundleDef)

	path := "/api/runs/jobs/" + job + "/batch-event-diff"
	code, body := do(t, s, "POST", path, bundleReportBody(bundleDef))
	if code != http.StatusCreated {
		t.Fatalf("首写 status = %d (body %s)", code, body)
	}
	code, body = do(t, s, "POST", path, bundleReportBody(bundleDef))
	if code != http.StatusOK {
		t.Fatalf("幂等重投 status = %d (body %s)", code, body)
	}

	// 绑定别人的定义 ⇒ 409 strategy_definition_mismatch。
	code, body = do(t, s, "POST", path, bundleReportBody(bundleForeign))
	if code != http.StatusConflict || errorCodeOf(t, body) != "strategy_definition_mismatch" {
		t.Fatalf("foreign def = %d %s (code %s)", code, body, errorCodeOf(t, body))
	}
	// 缺 definition_hash ⇒ 400。
	code, _ = do(t, s, "POST", path, strings.Replace(bundleReportBody(bundleDef),
		`"definition_hash":"`+bundleDef+`"`, "", 1))
	if code != http.StatusBadRequest {
		t.Fatalf("missing definition_hash = %d, want 400", code)
	}

	// 没有 trial 绑定的 run ⇒ 409 definition_unbound。
	unbound := submitJob(t, s, "m2-unbound", runSpecA)
	code, body = do(t, s, "POST", "/api/runs/jobs/"+unbound+"/batch-event-diff", bundleReportBody(bundleDef))
	if code != http.StatusConflict || errorCodeOf(t, body) != "definition_unbound" {
		t.Fatalf("unbound = %d %s (code %s)", code, body, errorCodeOf(t, body))
	}

	// 两条复核链各自 201。
	for _, kind := range []string{"investment-validation", "technical-validation"} {
		code, body = do(t, s, "POST", "/api/runs/jobs/"+job+"/"+kind, bundleReviewBody(strings.TrimSuffix(kind, "-validation")))
		if code != http.StatusCreated {
			t.Fatalf("%s 首写 = %d (body %s)", kind, code, body)
		}
	}
}

func TestEvidenceBundleEndpoint(t *testing.T) {
	s, rs, ev := newBundleServer(t)
	saveBundleProtocol(t, rs)
	job := submitJob(t, s, "m2-bundle", runSpecA)
	bindTrial(t, rs, "t-bundle", job, bundleDef)
	saveBundleRow(t, ev, job, queue.EvidenceKindShadowComparison, bundleShadowBody(job))
	saveBundleRow(t, ev, job, queue.EvidenceKindOOS, bundleOOSBody(job))
	saveBundleRow(t, ev, job, queue.EvidenceKindBatchEventDiff, bundleReportBody(bundleDef))
	saveBundleRow(t, ev, job, queue.EvidenceKindInvestmentValidation, bundleReviewBody("investment"))
	saveBundleRow(t, ev, job, queue.EvidenceKindTechnicalValidation, bundleReviewBody("technical"))

	path := fmt.Sprintf("/api/evidence-bundles/%s?strategy_ref=momentum&protocol_id=m2-bundle&protocol_version=v1", bundleDef)
	code, body := do(t, s, "GET", path, "")
	if code != http.StatusOK {
		t.Fatalf("bundle status = %d (body %s)", code, body)
	}
	var bundle evidence.Bundle
	if err := json.Unmarshal([]byte(body), &bundle); err != nil {
		t.Fatalf("响应不是 Bundle：%v\n%s", err, body)
	}
	if bundle.Coverage != evidence.CoverageComplete || len(bundle.Items) != 7 {
		t.Fatalf("coverage=%s items=%d unresolved=%v", bundle.Coverage, len(bundle.Items), bundle.Unresolved)
	}
	if bundle.EvidenceID == "" || bundle.ContentHash == "" {
		t.Fatalf("派生身份缺失：%s", body)
	}

	// 非协议 run：200 + 全类 unavailable + not_protocol_run。
	foreignPath := fmt.Sprintf("/api/evidence-bundles/%s?strategy_ref=momentum&protocol_id=m2-bundle&protocol_version=v1", bundleForeign)
	code, body = do(t, s, "GET", foreignPath, "")
	if code != http.StatusOK {
		t.Fatalf("非协议 bundle status = %d (body %s)", code, body)
	}
	var foreign evidence.Bundle
	if err := json.Unmarshal([]byte(body), &foreign); err != nil {
		t.Fatalf("响应不是 Bundle：%v", err)
	}
	if foreign.Coverage != evidence.CoverageUnavailable {
		t.Fatalf("非协议 coverage = %s, want unavailable", foreign.Coverage)
	}
	for _, item := range foreign.Items {
		if item.Status != evidence.StatusUnavailable || !strings.Contains(item.Reason, "not_protocol_run") {
			t.Fatalf("class %s = %s/%s", item.Class, item.Status, item.Reason)
		}
	}

	// 协议不存在 ⇒ 404 protocol_not_found；缺 strategy_ref ⇒ 400。
	code, body = do(t, s, "GET",
		fmt.Sprintf("/api/evidence-bundles/%s?strategy_ref=momentum&protocol_id=nope&protocol_version=v1", bundleDef), "")
	if code != http.StatusNotFound || errorCodeOf(t, body) != "protocol_not_found" {
		t.Fatalf("unknown protocol = %d %s (code %s)", code, body, errorCodeOf(t, body))
	}
	code, _ = do(t, s, "GET",
		fmt.Sprintf("/api/evidence-bundles/%s?protocol_id=m2-bundle&protocol_version=v1", bundleDef), "")
	if code != http.StatusBadRequest {
		t.Fatalf("missing strategy_ref = %d, want 400", code)
	}
}

func TestEvidenceBundleUnwiredDefinitionReader(t *testing.T) {
	clock := func() time.Time { return baseTime }
	m := queue.NewMemory(queue.MemoryOptions{Now: clock})
	ev := queue.NewMemoryEvidence(m, queue.MemoryOptions{Now: clock})
	rs := research.NewMemoryStore()
	// 不装配 WithDefinitionReader：strategy_identity 必须 unavailable，不得伪造 present。
	s := New(m, WithAuthorizer(allowAllAuthorizer{}), WithEvidence(ev), WithResearch(rs, nil, nil))
	saveBundleProtocol(t, rs)
	job := submitJob(t, s, "m2-unwired", runSpecA)
	bindTrial(t, rs, "t-unwired", job, bundleDef)

	code, body := do(t, s, "GET",
		fmt.Sprintf("/api/evidence-bundles/%s?strategy_ref=momentum&protocol_id=m2-bundle&protocol_version=v1", bundleDef), "")
	if code != http.StatusOK {
		t.Fatalf("bundle status = %d (body %s)", code, body)
	}
	var bundle evidence.Bundle
	if err := json.Unmarshal([]byte(body), &bundle); err != nil {
		t.Fatalf("响应不是 Bundle：%v", err)
	}
	for _, item := range bundle.Items {
		if item.Class == evidence.ClassStrategyIdentity {
			if item.Status != evidence.StatusUnavailable || !strings.Contains(item.Reason, "definition_reader_unwired") {
				t.Fatalf("strategy_identity = %s/%s", item.Status, item.Reason)
			}
			return
		}
	}
	t.Fatalf("bundle 缺少 strategy_identity：%s", body)
}
