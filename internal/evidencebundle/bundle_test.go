package evidencebundle

// V3 M2 T2 · bundle 聚合的判据（2026-12-07）。
//
// 钉住六件事（与 T2 施工单一一对应）：
//  1. 7 类齐全时 coverage=complete、counts 逐项正确、`content_hash` 可复算且与
//     契约派生的 `evidence_id` 自洽；
//  2. 非协议 run（`(protocol_hash, definition_hash)` 无 trial）⇒ 7 类全
//     `unavailable + not_protocol_run`，不得造「空 bundle」；
//  3. `absent` 与 `unavailable` 不互借：有行但报告绑定别人的定义 ⇒ unavailable；
//     run 可读但没行 ⇒ absent；全部 run 读不到 ⇒ unavailable；
//  4. 定义读面缺席 ⇒ `strategy_identity` unavailable + `definition_reader_unwired`；
//  5. 协议不存在 ⇒ `ErrProtocolNotFound`；入参非法 ⇒ research 具名 400；
//  6. `evidence_id` 的 golden 用**手工 canonical 字符串**对拍（不调被测函数生成期望）。

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/ruoxizhnya/tellurion-contracts/canonical"
	"github.com/ruoxizhnya/tellurion-contracts/evidence"

	"tellurion-orchestration/internal/queue"
	"tellurion-orchestration/internal/research"
)

// 固定身份（64 位小写 hex），golden 复算用。
const (
	defA      = "1111111111111111111111111111111111111111111111111111111111111111"
	defB      = "2222222222222222222222222222222222222222222222222222222222222222"
	hashR     = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	hashO     = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	hashD     = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	hashI     = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"
	hashT     = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
	protoHash = "3333333333333333333333333333333333333333333333333333333333333333"
)

const testNow = "2026-12-07T12:00:00Z"

// fixedReader 是 DefinitionReader 的假实现：只认 defA。
type fixedReader struct{ def string }

func (f fixedReader) ReadDefinitionHash(ctx context.Context, strategyRef, definitionHash string) (string, error) {
	if definitionHash == f.def {
		return definitionHash, nil
	}
	return "", fmt.Errorf("strategy %s: definition %s not found", strategyRef, definitionHash)
}

// failingEvidence 包装内存证据：指定 run 的 ListEvidence 一律失败（模拟账本故障）。
type failingEvidence struct {
	queue.EvidenceStore
	failRun string
}

func (f failingEvidence) ListEvidence(ctx context.Context, runID string) ([]*queue.EvidenceRecord, error) {
	if runID == f.failRun {
		return nil, errors.New("ledger down")
	}
	return f.EvidenceStore.ListEvidence(ctx, runID)
}

// fixture 是一份可复用的聚合环境：协议 + 两条 trial（都绑 defA）+ 证据账本。
type fixture struct {
	store    *research.MemoryStore
	evidence queue.EvidenceStore
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	return &fixture{store: research.NewMemoryStore(), evidence: queue.NewMemoryEvidence(nil)}
}

func (f *fixture) saveProtocol(t *testing.T) {
	t.Helper()
	_, err := f.store.SaveProtocol(context.Background(), research.StoredProtocol{
		ProtocolID:  "m2-bundle",
		Version:     "v1",
		ContentHash: protoHash,
	})
	if err != nil {
		t.Fatalf("save protocol: %v", err)
	}
}

func (f *fixture) appendTrial(t *testing.T, trialID string, attempt int, runID, def, status string) {
	t.Helper()
	_, err := f.store.AppendTrial(context.Background(), research.Trial{
		ProtocolHash:    protoHash,
		ProtocolID:      "m2-bundle",
		ProtocolVersion: "v1",
		TrialID:         trialID,
		Attempt:         attempt,
		RunID:           runID,
		DefinitionHash:  def,
		Status:          status,
		CreatedAt:       mustTime(t),
	})
	if err != nil {
		t.Fatalf("append trial %s#%d: %v", trialID, attempt, err)
	}
}

func mustTime(t *testing.T) time.Time {
	t.Helper()
	at, err := time.Parse(time.RFC3339, testNow)
	if err != nil {
		t.Fatalf("parse time: %v", err)
	}
	return at
}

// shadowJSON / oosJSON 是两条既有结论证据的合法载荷（形状沿用 B1 契约）。
func shadowJSON(runID string) string {
	return `{"baseline_run_id":"run-base","baseline_run_spec_hash":"sha256:base",` +
		`"shadow_spec_hash":"sha256:spec","candidate_run_id":"` + runID + `",` +
		`"candidate_version_hash":"sha256:cand",` +
		`"baseline_version_hash":"sha256:base-v","report_ref":"analytics://shadow/r1",` +
		`"report_hash":"` + hashR + `","basis":"out_of_sample","complete":true,` +
		`"metrics_total":5,"metrics_failed":0}`
}

func oosJSON(runID string) string {
	return `{"candidate_run_id":"` + runID + `","candidate_version_hash":"sha256:cand","basis":"out_of_sample",` +
		`"report_ref":"core://wfa/r1","report_hash":"` + hashO + `","completed":true,` +
		`"passed":true,"windows":8,"isolation_gap_days":8,"train_days":250,` +
		`"test_days":60,"step_days":60}`
}

// reportJSON 是三类策略级报告的合法载荷（绑定 defA）。
func reportJSON(ref, hash, conclusion string) string {
	return `{"report_ref":"` + ref + `","report_hash":"` + hash + `","conclusion":"` +
		conclusion + `","completed":true,"definition_hash":"` + defA + `"}`
}

// saveRow 直接往账本写一条证据（绕过 HTTP 层；载荷必须过 PrepareEvidence 校验）。
func (f *fixture) saveRow(t *testing.T, runID string, kind queue.EvidenceKind, payload string) {
	t.Helper()
	_, err := f.evidence.SaveEvidence(context.Background(), &queue.EvidenceRecord{
		Kind:    kind,
		RunID:   runID,
		Payload: json.RawMessage(payload),
	})
	if err != nil {
		t.Fatalf("save %s evidence on %s: %v", kind, runID, err)
	}
}

// completeLedger 给 run-1 写齐 5 类账本证据（strategy_identity / trial_counts 由聚合造）。
func (f *fixture) completeLedger(t *testing.T, runID string) {
	t.Helper()
	f.saveRow(t, runID, queue.EvidenceKindShadowComparison, shadowJSON(runID))
	f.saveRow(t, runID, queue.EvidenceKindOOS, oosJSON(runID))
	f.saveRow(t, runID, queue.EvidenceKindBatchEventDiff,
		reportJSON("analytics://diff/r1", hashD, "inconsistent_attributed"))
	f.saveRow(t, runID, queue.EvidenceKindInvestmentValidation,
		reportJSON("analytics://review/inv-1", hashI, "approved"))
	f.saveRow(t, runID, queue.EvidenceKindTechnicalValidation,
		reportJSON("analytics://review/tech-1", hashT, "approved"))
}

func buildReq(def, strategy string) (Request, Deps) {
	return Request{
			DefinitionHash:  def,
			StrategyRef:     strategy,
			ProtocolID:      "m2-bundle",
			ProtocolVersion: "v1",
		}, Deps{
			Definitions: fixedReader{def: defA},
		}
}

func classOf(t *testing.T, b evidence.Bundle, class evidence.Class) evidence.PackItem {
	t.Helper()
	for _, item := range b.Items {
		if item.Class == class {
			return item
		}
	}
	t.Fatalf("bundle 缺少类目 %s", class)
	return evidence.PackItem{}
}

func TestBundleSevenClassesComplete(t *testing.T) {
	f := newFixture(t)
	f.saveProtocol(t)
	f.appendTrial(t, "t-1", 1, "run-1", defA, research.StatusFailed)
	f.appendTrial(t, "t-2", 1, "run-2", defA, research.StatusPassed)
	f.completeLedger(t, "run-1")

	req, deps := buildReq(defA, "momentum-alpha")
	deps.Research, deps.Evidence = f.store, f.evidence
	bundle, err := Build(context.Background(), deps, req)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if bundle.Coverage != evidence.CoverageComplete {
		t.Fatalf("coverage = %s, want complete（7 类全 present）", bundle.Coverage)
	}
	if len(bundle.Items) != 7 {
		t.Fatalf("items = %d, want 7", len(bundle.Items))
	}
	if len(bundle.Unresolved) != 0 {
		t.Fatalf("unresolved = %v, want 空", bundle.Unresolved)
	}
	if bundle.EvidenceID == "" || bundle.ContentHash == "" {
		t.Fatalf("派生身份缺失：%+v", bundle)
	}
	// 计数：2 条 attempt，1 条 failed（每 trial 按最新 attempt 记一次），0 修订。
	if bundle.Counts.Attempts != 2 || bundle.Counts.Failed != 1 ||
		bundle.Counts.Inconclusive != 0 || bundle.Counts.EnvironmentFailed != 0 ||
		bundle.Counts.Uncovered != 0 || bundle.Counts.Amendments != 0 {
		t.Fatalf("counts = %+v", bundle.Counts)
	}
	if bundle.Counts.SourceRef != TrialCountsRef(protoHash) {
		t.Fatalf("counts.source_ref = %s", bundle.Counts.SourceRef)
	}
	// 身份类与报告类逐条 present 且坐标正确。
	identity := classOf(t, bundle, evidence.ClassStrategyIdentity)
	if identity.Status != evidence.StatusPresent || identity.Hash != defA {
		t.Fatalf("strategy_identity = %+v", identity)
	}
	diff := classOf(t, bundle, evidence.ClassBatchEventDiff)
	if diff.Status != evidence.StatusPresent || diff.Ref != "analytics://diff/r1" || diff.Hash != hashD {
		t.Fatalf("batch_event_diff = %+v", diff)
	}
}

func TestBundleContentHashMatchesManualCanonical(t *testing.T) {
	f := newFixture(t)
	f.saveProtocol(t)
	f.appendTrial(t, "t-1", 1, "run-1", defA, research.StatusFailed)
	f.completeLedger(t, "run-1")

	req, deps := buildReq(defA, "momentum-alpha")
	deps.Research, deps.Evidence = f.store, f.evidence
	bundle, err := Build(context.Background(), deps, req)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}

	// golden：手工拼 canonical 字节（字段序 definition_hash, protocol_ref, counts, items；
	// items 按类名升序；每条 class,status,ref,hash,reason）。期望值不调用被测函数生成。
	protoRef := ProtocolRef("m2-bundle", "v1", protoHash)
	counts := `{"source_ref":"` + TrialCountsRef(protoHash) + `","attempts":1,"failed":1,` +
		`"inconclusive":0,"environment_failed":0,"uncovered":0,"amendments":0}`
	items := `[` + strings.Join([]string{
		`{"class":"batch_event_diff","status":"present","ref":"analytics://diff/r1","hash":"` + hashD + `","reason":""}`,
		`{"class":"investment_validation","status":"present","ref":"analytics://review/inv-1","hash":"` + hashI + `","reason":""}`,
		`{"class":"oos_conclusion","status":"present","ref":"core://wfa/r1","hash":"` + hashO + `","reason":""}`,
		`{"class":"shadow_comparison","status":"present","ref":"analytics://shadow/r1","hash":"` + hashR + `","reason":""}`,
		`{"class":"strategy_identity","status":"present","ref":"strategy://momentum-alpha@` + defA + `","hash":"` + defA + `","reason":""}`,
		`{"class":"technical_validation","status":"present","ref":"analytics://review/tech-1","hash":"` + hashT + `","reason":""}`,
		`{"class":"trial_counts","status":"present","ref":"` + TrialCountsRef(protoHash) + `","hash":"` + protoHash + `","reason":""}`,
	}, `,`) + `]`
	body := canonical.Object([]canonical.Field{
		{Key: "definition_hash", Value: mustJSONString(t, defA)},
		{Key: "protocol_ref", Value: mustJSONString(t, protoRef)},
		{Key: "counts", Value: counts},
		{Key: "items", Value: items},
	})
	want := canonical.Hash("tellurion.evidence.bundle_content/v1", []byte(body))
	if bundle.ContentHash != want {
		t.Fatalf("content_hash = %s, want 手工 canonical %s", bundle.ContentHash, want)
	}

	// evidence_id golden：domain + {"definition_hash","protocol_ref"}，前 32 位。
	idBody := canonical.Object([]canonical.Field{
		{Key: "definition_hash", Value: mustJSONString(t, defA)},
		{Key: "protocol_ref", Value: mustJSONString(t, protoRef)},
	})
	wantID := canonical.Hash("tellurion.evidence.bundle_id/v1", []byte(idBody))[:32]
	if bundle.EvidenceID != wantID {
		t.Fatalf("evidence_id = %s, want %s", bundle.EvidenceID, wantID)
	}
}

func mustJSONString(t *testing.T, s string) string {
	t.Helper()
	out, err := canonical.String(s)
	if err != nil {
		t.Fatalf("canonical.String(%q): %v", s, err)
	}
	return out
}

func TestBundleNonProtocolRunIsUnavailable(t *testing.T) {
	f := newFixture(t)
	f.saveProtocol(t)
	f.appendTrial(t, "t-1", 1, "run-1", defA, research.StatusFailed) // 账本里只有 defA

	req, deps := buildReq(defB, "momentum-alpha") // 查的是 defB
	deps.Research, deps.Evidence = f.store, f.evidence
	bundle, err := Build(context.Background(), deps, req)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if bundle.Coverage != evidence.CoverageUnavailable {
		t.Fatalf("coverage = %s, want unavailable（非协议 run）", bundle.Coverage)
	}
	for _, item := range bundle.Items {
		if item.Status != evidence.StatusUnavailable || !strings.Contains(item.Reason, reasonNotProtocolRun) {
			t.Fatalf("class %s = %s/%s，want unavailable + not_protocol_run", item.Class, item.Status, item.Reason)
		}
	}
	wantUnresolved := []string{
		"batch_event_diff", "investment_validation", "oos_conclusion",
		"shadow_comparison", "strategy_identity", "technical_validation", "trial_counts",
	}
	if len(bundle.Unresolved) != len(wantUnresolved) {
		t.Fatalf("unresolved = %v", bundle.Unresolved)
	}
}

func TestBundleAbsentVsUnavailable(t *testing.T) {
	f := newFixture(t)
	f.saveProtocol(t)
	f.appendTrial(t, "t-1", 1, "run-1", defA, research.StatusFailed) // 可读、没行
	f.appendTrial(t, "t-2", 1, "run-2", defA, research.StatusFailed) // 账本读失败
	// run-1 上放一条**绑了别人定义**的 diff 报告：行存在但结论不可读 ⇒ unavailable。
	f.saveRow(t, "run-1", queue.EvidenceKindBatchEventDiff,
		`{"report_ref":"analytics://diff/foreign","report_hash":"`+hashD+`",`+
			`"conclusion":"consistent","completed":true,"definition_hash":"`+defB+`"}`)

	req, deps := buildReq(defA, "momentum-alpha")
	deps.Research, deps.Evidence = f.store, failingEvidence{EvidenceStore: f.evidence, failRun: "run-2"}
	bundle, err := Build(context.Background(), deps, req)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	// foreign diff：行存在但 definition_hash 不属于本版 ⇒ unavailable（不降级 absent）。
	if item := classOf(t, bundle, evidence.ClassBatchEventDiff); item.Status != evidence.StatusUnavailable {
		t.Fatalf("foreign diff = %s/%s，want unavailable", item.Status, item.Reason)
	}
	// 其余账本类：run-1 可读但没行、run-2 读不到 ⇒ absent（部分可读 + 无该类）。
	for _, class := range []evidence.Class{
		evidence.ClassShadowComparison, evidence.ClassOOSConclusion,
		evidence.ClassInvestmentValidation, evidence.ClassTechnicalValidation,
	} {
		if item := classOf(t, bundle, class); item.Status != evidence.StatusAbsent {
			t.Fatalf("class %s = %s/%s，want absent（部分可读且无该类）", class, item.Status, item.Reason)
		}
	}
	// 全部 run 读不到 ⇒ unavailable。
	f2 := newFixture(t)
	f2.saveProtocol(t)
	f2.appendTrial(t, "t-1", 1, "run-1", defA, research.StatusFailed)
	_, deps2 := buildReq(defA, "momentum-alpha")
	deps2.Research, deps2.Evidence = f2.store, failingEvidence{EvidenceStore: f2.evidence, failRun: "run-1"}
	bundle2, err := Build(context.Background(), deps2, Request{
		DefinitionHash: defA, StrategyRef: "momentum-alpha",
		ProtocolID: "m2-bundle", ProtocolVersion: "v1",
	})
	if err != nil {
		t.Fatalf("Build(2): %v", err)
	}
	if bundle2.Coverage != evidence.CoverageUnavailable {
		t.Fatalf("coverage = %s，账本全不可读时应为 unavailable", bundle2.Coverage)
	}
}

func TestBundleDefinitionReaderUnwired(t *testing.T) {
	f := newFixture(t)
	f.saveProtocol(t)
	f.appendTrial(t, "t-1", 1, "run-1", defA, research.StatusFailed)
	f.completeLedger(t, "run-1")

	deps := Deps{Research: f.store, Evidence: f.evidence, Definitions: nil} // 未装配
	bundle, err := Build(context.Background(), deps, Request{
		DefinitionHash: defA, StrategyRef: "momentum-alpha",
		ProtocolID: "m2-bundle", ProtocolVersion: "v1",
	})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	item := classOf(t, bundle, evidence.ClassStrategyIdentity)
	if item.Status != evidence.StatusUnavailable || !strings.Contains(item.Reason, reasonDefinitionReaderUnwired) {
		t.Fatalf("strategy_identity = %s/%s，want unavailable + definition_reader_unwired", item.Status, item.Reason)
	}
}

// fakeChildren 是父作业→子 run 读面的假实现（设计 v3-0-m0 §4.1 的回退定位）。
type fakeChildren struct{ kids map[string][]*queue.RunRecord }

func (f fakeChildren) ListChildren(ctx context.Context, parentID string) ([]*queue.RunRecord, error) {
	return f.kids[parentID], nil
}

// TestBundleResolvesEvidenceFromParentChildren：trial.run_id 为空时，用 parent_job_id
// 定位子 run 上的证据——这是「修通 replay trial 的 run_id 链接」的判据（V3A-09 ③）：
// 空 run_id 不再让五类证据一律 unavailable。
func TestBundleResolvesEvidenceFromParentChildren(t *testing.T) {
	f := newFixture(t)
	f.saveProtocol(t)
	// replay 行：run_id 空，只有 parent_job_id（真实 replay 的形态）。
	if _, err := f.store.AppendTrial(context.Background(), research.Trial{
		ProtocolHash: protoHash, ProtocolID: "m2-bundle", ProtocolVersion: "v1",
		TrialID: "t-parent", Attempt: 1, ParentJobID: "parent-1",
		DefinitionHash: defA, Status: research.TrialStatusSubmitted, CreatedAt: mustTime(t),
	}); err != nil {
		t.Fatalf("append trial: %v", err)
	}
	// 证据挂在样本外子 run 上（真实链路：replay 的 WFA 子腿）。
	f.saveRow(t, "run-oos", queue.EvidenceKindOOS, oosJSON("run-oos"))
	children := fakeChildren{kids: map[string][]*queue.RunRecord{
		"parent-1": {{ID: "run-train"}, {ID: "run-oos"}},
	}}

	req, deps := buildReq(defA, "momentum-alpha")
	deps.Research, deps.Evidence, deps.Children = f.store, f.evidence, children
	bundle, err := Build(context.Background(), deps, req)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	oos := classOf(t, bundle, evidence.ClassOOSConclusion)
	if oos.Status != evidence.StatusPresent {
		t.Fatalf("oos_conclusion = %+v, want present（子 run 证据应被聚合，而不是 unavailable）", oos)
	}
}

// TestBundleEmptyRunIDWithoutChildrenIsUnavailable：没有 run_id、父作业也定位不到子 run
// ⇒ unavailable（不是 absent）——「读不到」不得被读成「没有证据」。
func TestBundleEmptyRunIDWithoutChildrenIsUnavailable(t *testing.T) {
	f := newFixture(t)
	f.saveProtocol(t)
	if _, err := f.store.AppendTrial(context.Background(), research.Trial{
		ProtocolHash: protoHash, ProtocolID: "m2-bundle", ProtocolVersion: "v1",
		TrialID: "t-parent", Attempt: 1, ParentJobID: "parent-empty",
		DefinitionHash: defA, Status: research.TrialStatusSubmitted, CreatedAt: mustTime(t),
	}); err != nil {
		t.Fatalf("append trial: %v", err)
	}
	children := fakeChildren{kids: map[string][]*queue.RunRecord{}}
	req, deps := buildReq(defA, "momentum-alpha")
	deps.Research, deps.Evidence, deps.Children = f.store, f.evidence, children
	bundle, err := Build(context.Background(), deps, req)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	oos := classOf(t, bundle, evidence.ClassOOSConclusion)
	if oos.Status != evidence.StatusUnavailable {
		t.Fatalf("oos_conclusion = %+v, want unavailable（父作业无子 run 不得判 absent）", oos)
	}
}

func TestBundleProtocolNotFoundAndInvalidInput(t *testing.T) {
	f := newFixture(t)
	deps := Deps{Research: f.store, Evidence: queue.NewMemoryEvidence(nil), Definitions: fixedReader{def: defA}}
	_, err := Build(context.Background(), deps, Request{
		DefinitionHash: defA, StrategyRef: "s",
		ProtocolID: "nope", ProtocolVersion: "v1",
	})
	if !errors.Is(err, ErrProtocolNotFound) {
		t.Fatalf("err = %v, want ErrProtocolNotFound", err)
	}
	_, err = Build(context.Background(), deps, Request{
		DefinitionHash: "not-hex", StrategyRef: "s",
		ProtocolID: "p", ProtocolVersion: "v1",
	})
	if !errors.Is(err, research.ErrDefinitionHashInvalid) {
		t.Fatalf("err = %v, want ErrDefinitionHashInvalid", err)
	}
	_, err = Build(context.Background(), deps, Request{
		DefinitionHash: defA, StrategyRef: "",
		ProtocolID: "p", ProtocolVersion: "v1",
	})
	if !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("err = %v, want ErrInvalidRequest", err)
	}
}
