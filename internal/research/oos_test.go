package research

// C3 判据（OOS 证据**生产者**）：
//   - 载荷的每一项都来自既有坐标：折边界取父记录上的 core 窗锁、逐窗四指标取 core
//     报告、`overall_pass` 取 core 聚合回执、`candidate_version_hash` 取 run_artifacts；
//   - 读不到就是读不到：某折没跑完 / 指标缺键 / 成交数缺键 ⇒ 不写证据、不按 0 兜底；
//   - 三态纪律：依赖故障（core 不可达 / 账本读失败）与「还没产出」严格分开；
//   - 幂等：同载荷重放不追加第二行。

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/ruoxizhnya/tellurion-contracts/evidence"
	ctrrun "github.com/ruoxizhnya/tellurion-contracts/run"

	"tellurion-orchestration/internal/queue"
)

const oosParentID = "parent-wfa-1"

func f64Ptr(v float64) *float64 { return &v }

// fakeCore 是 CoreSource 的桩：逐 run 的结果 + 聚合回执（回执带原字节）。
type fakeCore struct {
	results    map[string]*CoreRunResult
	errs       map[string]error
	report     *CoreMetricsReport
	metricsErr error
	windows    []CoreWindowMetrics
	calls      []string
}

func (f *fakeCore) RunResult(_ context.Context, runID string) (*CoreRunResult, error) {
	f.calls = append(f.calls, runID)
	if err, ok := f.errs[runID]; ok {
		return nil, err
	}
	rec, ok := f.results[runID]
	if !ok {
		return nil, ErrRunNotFound
	}
	return rec, nil
}

func (f *fakeCore) WindowMetrics(_ context.Context, windows []CoreWindowMetrics) (*CoreMetricsReport, error) {
	f.windows = append([]CoreWindowMetrics(nil), windows...)
	if f.metricsErr != nil {
		return nil, f.metricsErr
	}
	return f.report, nil
}

// errEvidence 让账本读失败（依赖故障腿），写路径仍委托给真实实现。
type errEvidence struct {
	queue.EvidenceStore
	err error
}

func (e errEvidence) ListEvidence(context.Context, string) ([]*queue.EvidenceRecord, error) {
	return nil, e.err
}

func oosLock() ctrrun.OOSLock {
	return ctrrun.OOSLock{
		Params: ctrrun.WindowParams{TrainDays: 90, TestDays: 90, StepDays: 90, MinTrainDays: 45},
		Gap:    ctrrun.PurgeEmbargoSpec{PurgeDays: 2, EmbargoDays: 2},
		Folds: []ctrrun.LockedFold{
			{Fold: 1, TrainStart: "2025-01-02", TrainEnd: "2025-05-19", TestStart: "2025-05-26", TestEnd: "2025-09-29"},
			{Fold: 2, TrainStart: "2025-05-22", TrainEnd: "2025-09-23", TestStart: "2025-09-30", TestEnd: "2026-02-12"},
			{Fold: 3, TrainStart: "2025-09-26", TrainEnd: "2026-02-06", TestStart: "2026-02-13", TestEnd: "2026-07-03"},
		},
		Digest: strings.Repeat("d", 64),
	}
}

type oosFixture struct {
	runs    *queue.Memory
	parents *queue.MemoryParents
	evid    *queue.MemoryEvidence
	arts    *queue.MemoryArtifacts
	core    *fakeCore
	col     *OOSCollector
}

func enqueueChild(t *testing.T, runs *queue.Memory, id, start, end string) {
	t.Helper()
	body, err := json.Marshal(map[string]string{
		"start_date": start, "end_date": end, "strategy": "momentum",
	})
	if err != nil {
		t.Fatalf("encode child %s: %v", id, err)
	}
	if _, _, err := runs.Enqueue(t.Context(), &queue.RunRecord{
		ID: id, IdempotencyKey: id, ParentJobID: oosParentID, RequestJSON: body,
	}); err != nil {
		t.Fatalf("enqueue child %s: %v", id, err)
	}
}

func saveArtifact(t *testing.T, arts *queue.MemoryArtifacts, runID, versionHash string) {
	t.Helper()
	if _, err := arts.SaveArtifact(t.Context(), &queue.ArtifactRecord{
		RunID: runID, StrategyRef: "momentum@v1", DatasetSnapshotHash: strings.Repeat("a", 64),
		VersionHash: versionHash, RunSpecHash: strings.Repeat("b", 64), ParamsHash: strings.Repeat("c", 64),
		Kernel: "go", EngineVersion: "0.1.0", FillTiming: "next_open",
	}); err != nil {
		t.Fatalf("save artifact %s: %v", runID, err)
	}
}

// newOOSFixture 搭一份「父作业已锁 + 三折六条子 run 已完成 + 样本外 run 有 version_hash」的现场。
func newOOSFixture(t *testing.T) *oosFixture {
	t.Helper()
	ctx := t.Context()
	runs := queue.NewMemory()
	parents := queue.NewMemoryParents()
	evid := queue.NewMemoryEvidence(runs)
	arts := queue.NewMemoryArtifacts(runs)

	lock := oosLock()
	raw, err := json.Marshal(lock)
	if err != nil {
		t.Fatalf("encode lock: %v", err)
	}
	if _, _, err := parents.EnqueueParent(ctx, &queue.ParentRecord{
		ID: oosParentID, IdempotencyKey: "wf-key", Kind: queue.ParentWalkForward,
		PlanCanonical: `{"kind":"walkforward","folds":3}`, Total: len(lock.Folds) * 2,
		TestWindowLock: raw, OOSStatus: queue.ParentOOSLocked, OOSValid: true,
	}); err != nil {
		t.Fatalf("enqueue parent: %v", err)
	}

	core := &fakeCore{results: map[string]*CoreRunResult{}, errs: map[string]error{}}
	for _, fold := range lock.Folds {
		trainID := fmt.Sprintf("run-train-%d", fold.Fold)
		testID := fmt.Sprintf("run-test-%d", fold.Fold)
		enqueueChild(t, runs, trainID, fold.TrainStart, fold.TrainEnd)
		enqueueChild(t, runs, testID, fold.TestStart, fold.TestEnd)
		core.results[trainID] = &CoreRunResult{
			RunID: trainID, Status: "completed",
			SharpeRatio: f64Ptr(0.5), TotalReturn: f64Ptr(0.02), MaxDrawdown: f64Ptr(-0.05), TotalTrades: intPtr(3),
		}
		core.results[testID] = &CoreRunResult{
			RunID: testID, Status: "completed",
			SharpeRatio: f64Ptr(-1.2), TotalReturn: f64Ptr(-0.04), MaxDrawdown: f64Ptr(-0.11), TotalTrades: intPtr(2),
		}
		// 只有**样本外**子 run 挂 version_hash：证据主体必须落在样本外那一侧。
		saveArtifact(t, arts, testID, strings.Repeat("e", 64))
	}
	core.report = &CoreMetricsReport{
		Body:    []byte(`{"windows":3,"pass_rate":0,"avg_test_sharpe":-1.3683,"overall_pass":false}`),
		Windows: 3, PassRate: 0, AvgTestSharpe: -1.3683, OverallPass: false,
	}

	col, err := NewOOSCollector(parents, runs, core, evid, arts)
	if err != nil {
		t.Fatalf("NewOOSCollector: %v", err)
	}
	return &oosFixture{runs: runs, parents: parents, evid: evid, arts: arts, core: core, col: col}
}

func TestOOSCollectTakesEveryFieldFromExistingCoordinates(t *testing.T) {
	f := newOOSFixture(t)
	saved, created, err := f.col.Collect(t.Context(), oosParentID)
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if !created || saved == nil || saved.Kind != queue.EvidenceKindOOS {
		t.Fatalf("saved = %+v created=%t", saved, created)
	}
	// 主体：第一条带 version_hash 的**样本外**子 run。
	if saved.RunID != "run-test-1" {
		t.Fatalf("subject run = %s, want run-test-1", saved.RunID)
	}

	var payload evidence.OOSPayload
	if err := json.Unmarshal(saved.Payload, &payload); err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	wantReportHash := sha256.Sum256(f.core.report.Body)
	if payload.ReportHash != hex.EncodeToString(wantReportHash[:]) {
		t.Fatalf("report_hash = %s, want sha256(core report bytes)", payload.ReportHash)
	}
	if payload.ReportRef != "core://walkforward/metrics/"+oosParentID {
		t.Fatalf("report_ref = %s", payload.ReportRef)
	}
	if payload.CandidateRunID != "run-test-1" || payload.CandidateVersionHash != strings.Repeat("e", 64) {
		t.Fatalf("candidate = %s/%s", payload.CandidateRunID, payload.CandidateVersionHash)
	}
	if payload.Basis != evidence.BasisOutOfSample || !payload.Completed || payload.Passed {
		t.Fatalf("basis/completed/passed = %s/%t/%t", payload.Basis, payload.Completed, payload.Passed)
	}
	// 窗口参数与隔离带一律取**锁档**（purge2+embargo2 ⇒ gap 4），不从请求体反推。
	if payload.Windows != 3 || payload.IsolationGapDays != 4 ||
		payload.TrainDays != 90 || payload.TestDays != 90 || payload.StepDays != 90 {
		t.Fatalf("window params = %+v", payload)
	}

	// 喂给 core 聚合端点的逐窗四指标必须来自逐子 run 的报告（不重算、不填 0）。
	if len(f.core.windows) != 3 {
		t.Fatalf("windows sent to core = %d", len(f.core.windows))
	}
	for i, w := range f.core.windows {
		if w.TrainSharpe == nil || *w.TrainSharpe != 0.5 {
			t.Fatalf("fold %d train_sharpe = %v", i+1, w.TrainSharpe)
		}
		if w.TestSharpe == nil || *w.TestSharpe != -1.2 {
			t.Fatalf("fold %d test_sharpe = %v", i+1, w.TestSharpe)
		}
	}

	// 幂等：同载荷重放不追加第二行。
	again, createdAgain, err := f.col.Collect(t.Context(), oosParentID)
	if err != nil {
		t.Fatalf("second Collect: %v", err)
	}
	if createdAgain || string(again.Payload) != string(saved.Payload) {
		t.Fatalf("second collect created=%t payload-equal=%t", createdAgain, string(again.Payload) == string(saved.Payload))
	}
	rows, err := f.evid.ListEvidence(t.Context(), "run-test-1")
	if err != nil {
		t.Fatalf("list evidence: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("evidence rows = %d, want 1", len(rows))
	}
}

func TestOOSCollectRejectsUnvalidatedLock(t *testing.T) {
	f := newOOSFixture(t)
	// 复判没通过：锁在、但签发方说它不能当样本外证据。
	if _, _, err := f.parents.EnqueueParent(t.Context(), &queue.ParentRecord{
		ID: "parent-unvalidated", IdempotencyKey: "wf-key-2", Kind: queue.ParentWalkForward,
		PlanCanonical: `{"kind":"walkforward","folds":3,"variant":"unvalidated"}`, Total: 6,
		TestWindowLock: mustLockBytes(t), OOSStatus: queue.ParentOOSLocked, OOSValid: false,
	}); err != nil {
		t.Fatalf("enqueue parent: %v", err)
	}
	if _, _, err := f.col.Collect(t.Context(), "parent-unvalidated"); !errors.Is(err, ErrWindowLockIncomplete) {
		t.Fatalf("oos_valid=false = %v, want ErrWindowLockIncomplete", err)
	}

	// 没有锁（unlocked）：更不能产出样本外证据。
	if _, _, err := f.parents.EnqueueParent(t.Context(), &queue.ParentRecord{
		ID: "parent-unlocked", IdempotencyKey: "wf-key-3", Kind: queue.ParentWalkForward,
		PlanCanonical: `{"kind":"walkforward","folds":3,"variant":"unlocked"}`, Total: 6,
		OOSStatus: queue.ParentOOSUnlocked,
	}); err != nil {
		t.Fatalf("enqueue parent: %v", err)
	}
	if _, _, err := f.col.Collect(t.Context(), "parent-unlocked"); !errors.Is(err, ErrWindowLockIncomplete) {
		t.Fatalf("unlocked = %v, want ErrWindowLockIncomplete", err)
	}
}

func mustLockBytes(t *testing.T) []byte {
	t.Helper()
	raw, err := json.Marshal(oosLock())
	if err != nil {
		t.Fatalf("encode lock: %v", err)
	}
	return raw
}

func TestOOSCollectRejectsFoldWithoutChild(t *testing.T) {
	f := newOOSFixture(t)
	lock := oosLock()
	lock.Folds = append(lock.Folds, ctrrun.LockedFold{
		Fold: 4, TrainStart: "2026-02-13", TrainEnd: "2026-07-03", TestStart: "2026-07-10", TestEnd: "2026-11-13",
	})
	raw, err := json.Marshal(lock)
	if err != nil {
		t.Fatalf("encode lock: %v", err)
	}
	if _, _, err := f.parents.EnqueueParent(t.Context(), &queue.ParentRecord{
		ID: "parent-4folds", IdempotencyKey: "wf-key-4", Kind: queue.ParentWalkForward,
		PlanCanonical: `{"kind":"walkforward","folds":4}`, Total: 8,
		TestWindowLock: raw, OOSStatus: queue.ParentOOSLocked, OOSValid: true,
	}); err != nil {
		t.Fatalf("enqueue parent: %v", err)
	}
	if _, _, err := f.col.Collect(t.Context(), "parent-4folds"); !errors.Is(err, ErrReplayNotReady) {
		t.Fatalf("missing child = %v, want ErrReplayNotReady", err)
	}
}

func TestOOSCollectRejectsMissingMetric(t *testing.T) {
	f := newOOSFixture(t)
	// core 的数值字段带 omitempty：缺键 = 读不到，绝不按 0 兜底。
	f.core.results["run-test-2"].TotalReturn = nil
	if _, _, err := f.col.Collect(t.Context(), oosParentID); !errors.Is(err, ErrCoreRejected) {
		t.Fatalf("missing test_return = %v, want ErrCoreRejected", err)
	}
}

func TestOOSCollectRejectsChildNotCompleted(t *testing.T) {
	f := newOOSFixture(t)
	f.core.results["run-test-3"].Status = "running"
	if _, _, err := f.col.Collect(t.Context(), oosParentID); !errors.Is(err, ErrReplayNotReady) {
		t.Fatalf("running child = %v, want ErrReplayNotReady", err)
	}
	f.core.results["run-test-3"].Status = "completed"
	f.core.errs["run-test-3"] = ErrRunNotReady
	if _, _, err := f.col.Collect(t.Context(), oosParentID); !errors.Is(err, ErrReplayNotReady) {
		t.Fatalf("core 409 = %v, want ErrReplayNotReady", err)
	}
	f.core.errs["run-test-3"] = ErrCoreUnavailable
	if _, _, err := f.col.Collect(t.Context(), oosParentID); !errors.Is(err, ErrCoreUnavailable) {
		t.Fatalf("core down = %v, want ErrCoreUnavailable", err)
	}
}

func TestOOSCollectRequiresOutOfSampleVersionHash(t *testing.T) {
	f := newOOSFixture(t)
	// 把 version_hash 换成只有训练段 run 有：样本外侧一条都没有 ⇒ 拒绝入账。
	f.arts = queue.NewMemoryArtifacts(f.runs)
	saveArtifact(t, f.arts, "run-train-1", strings.Repeat("f", 64))
	col, err := NewOOSCollector(f.parents, f.runs, f.core, f.evid, f.arts)
	if err != nil {
		t.Fatalf("NewOOSCollector: %v", err)
	}
	if _, _, err := col.Collect(t.Context(), oosParentID); !errors.Is(err, ErrVersionHashUnavailable) {
		t.Fatalf("no oos version_hash = %v, want ErrVersionHashUnavailable", err)
	}
}

func TestTradeCountThreeStates(t *testing.T) {
	f := newOOSFixture(t)
	// 正常：三折样本外成交数合计 2+2+2。
	n, err := f.col.TradeCount(t.Context(), oosParentID)
	if err != nil || n == nil || *n != 6 {
		t.Fatalf("trade count = %v, %v", n, err)
	}
	// 某折还没跑完 ⇒ 读不到（nil, nil）⇒ 结论 inconclusive，不是「零成交」。
	f.core.errs["run-test-2"] = ErrRunNotReady
	if n, err := f.col.TradeCount(t.Context(), oosParentID); err != nil || n != nil {
		t.Fatalf("not ready = %v, %v; want (nil, nil)", n, err)
	}
	delete(f.core.errs, "run-test-2")
	// total_trades 缺键（core omitempty）⇒ 同样读不到，不按 0 兜底。
	f.core.results["run-test-2"].TotalTrades = nil
	if n, err := f.col.TradeCount(t.Context(), oosParentID); err != nil || n != nil {
		t.Fatalf("missing total_trades = %v, %v; want (nil, nil)", n, err)
	}
	// 明确的零成交是**读到 0**，与读不到不同。
	f.core.results["run-test-2"].TotalTrades = intPtr(0)
	if n, err := f.col.TradeCount(t.Context(), oosParentID); err != nil || n == nil || *n != 4 {
		t.Fatalf("zero trades = %v, %v; want (4, nil)", n, err)
	}
	// 依赖故障必须上抛（结论 environment_failed）。
	f.core.errs["run-test-2"] = ErrCoreUnavailable
	if _, err := f.col.TradeCount(t.Context(), oosParentID); !errors.Is(err, ErrCoreUnavailable) {
		t.Fatalf("core down = %v, want ErrCoreUnavailable", err)
	}
}

func TestLocateOOSRunAbsentThenPresent(t *testing.T) {
	f := newOOSFixture(t)
	got, err := f.col.LocateOOSRun(t.Context(), oosParentID)
	if err != nil || got != "" {
		t.Fatalf("before collect = %q, %v; want empty", got, err)
	}
	if _, _, err := f.col.Collect(t.Context(), oosParentID); err != nil {
		t.Fatalf("Collect: %v", err)
	}
	got, err = f.col.LocateOOSRun(t.Context(), oosParentID)
	if err != nil || got != "run-test-1" {
		t.Fatalf("after collect = %q, %v; want run-test-1", got, err)
	}
	// 空父作业 id ⇒ 空串（不猜）。
	if got, err := f.col.LocateOOSRun(t.Context(), "  "); err != nil || got != "" {
		t.Fatalf("empty parent = %q, %v", got, err)
	}
}

func TestLocateOOSRunLedgerFailureIsDependencyError(t *testing.T) {
	f := newOOSFixture(t)
	boom := errors.New("dial tcp: connection refused")
	col, err := NewOOSCollector(f.parents, f.runs, f.core, errEvidence{EvidenceStore: f.evid, err: boom}, f.arts)
	if err != nil {
		t.Fatalf("NewOOSCollector: %v", err)
	}
	if _, err := col.LocateOOSRun(t.Context(), oosParentID); !errors.Is(err, boom) {
		t.Fatalf("ledger down = %v, want the underlying error", err)
	}
}

func TestTradeCountLockIncompleteIsNotDependencyFailure(t *testing.T) {
	f := newOOSFixture(t)
	if _, _, err := f.parents.EnqueueParent(t.Context(), &queue.ParentRecord{
		ID: "parent-unvalidated", IdempotencyKey: "wf-key-2", Kind: queue.ParentWalkForward,
		PlanCanonical: `{"kind":"walkforward","folds":3,"variant":"unvalidated"}`, Total: 6,
		TestWindowLock: mustLockBytes(t), OOSStatus: queue.ParentOOSLocked, OOSValid: false,
	}); err != nil {
		t.Fatalf("enqueue parent: %v", err)
	}
	// 锁没复判通过 ⇒ 结论侧本来就要判 inconclusive/window_lock_incomplete；
	// 这里必须返回「读不到」而不是 error，否则会把状态问题误报成环境故障。
	n, err := f.col.TradeCount(t.Context(), "parent-unvalidated")
	if err != nil || n != nil {
		t.Fatalf("unvalidated lock = %v, %v; want (nil, nil)", n, err)
	}
	// 完全没有锁的父作业同理。
	if _, _, err := f.parents.EnqueueParent(t.Context(), &queue.ParentRecord{
		ID: "parent-unlocked", IdempotencyKey: "wf-key-3", Kind: queue.ParentWalkForward,
		PlanCanonical: `{"kind":"walkforward","folds":3,"variant":"unlocked"}`, Total: 6,
		OOSStatus: queue.ParentOOSUnlocked,
	}); err != nil {
		t.Fatalf("enqueue parent: %v", err)
	}
	if n, err := f.col.TradeCount(t.Context(), "parent-unlocked"); err != nil || n != nil {
		t.Fatalf("unlocked = %v, %v; want (nil, nil)", n, err)
	}
	// 折与子 run 对不上号 ⇒ 同样「读不到」（还没产出），不是环境故障。
	if n, err := f.col.TradeCount(t.Context(), "parent-nope"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown parent = %v, %v; want ErrNotFound", n, err)
	}
}

func TestNewOOSCollectorRefusesMissingDependency(t *testing.T) {
	f := newOOSFixture(t)
	cases := map[string]func() (*OOSCollector, error){
		"parents":   func() (*OOSCollector, error) { return NewOOSCollector(nil, f.runs, f.core, f.evid, f.arts) },
		"children":  func() (*OOSCollector, error) { return NewOOSCollector(f.parents, nil, f.core, f.evid, f.arts) },
		"core":      func() (*OOSCollector, error) { return NewOOSCollector(f.parents, f.runs, nil, f.evid, f.arts) },
		"evidence":  func() (*OOSCollector, error) { return NewOOSCollector(f.parents, f.runs, f.core, nil, f.arts) },
		"artifacts": func() (*OOSCollector, error) { return NewOOSCollector(f.parents, f.runs, f.core, f.evid, nil) },
	}
	for name, build := range cases {
		if _, err := build(); !errors.Is(err, ErrOOSProducerUnavailable) {
			t.Fatalf("%s missing = %v, want ErrOOSProducerUnavailable", name, err)
		}
	}
}

func TestOOSCollectUnknownParent(t *testing.T) {
	f := newOOSFixture(t)
	if _, _, err := f.col.Collect(t.Context(), "parent-nope"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown parent = %v, want ErrNotFound", err)
	}
	if _, _, err := f.col.Collect(t.Context(), " "); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("empty parent = %v, want ErrInvalidInput", err)
	}
}
