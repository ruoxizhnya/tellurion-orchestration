package monitor_test

// V3 M3b T10 的行为判据：target 校验、core 失败不落证据、重复 Report 幂等、
// `coverage=unavailable` 照实入账、调度同窗口重复 tick 不重复、调度失败可见。

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	cdualrun "github.com/ruoxizhnya/tellurion-contracts/dualrun"
	cfp "github.com/ruoxizhnya/tellurion-contracts/forwardpaper"
	cmonitor "github.com/ruoxizhnya/tellurion-contracts/monitor"

	"tellurion-orchestration/internal/monitor"
	"tellurion-orchestration/internal/queue"
)

const (
	testDefinition = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	testPeriodFrom = "2026-12-01"
	testPeriodTo   = "2026-12-05"
)

// testClock 是固定时钟（禁止用 time.Sleep 同步并发）。
func testClock() time.Time { return time.Date(2026, 12, 5, 9, 30, 0, 0, time.UTC) }

func testTolerance(t *testing.T) cdualrun.Tolerance {
	t.Helper()
	tolerance := cdualrun.Tolerance{
		ToleranceID: "tol-monitor-v1",
		Version:     cdualrun.ToleranceVersion,
		Items: []cdualrun.ToleranceItem{
			{Dimension: cdualrun.DimensionExposure, Metric: "position_count", AbsTolerance: 1, RelTolerance: 0.1, MinSamples: 5},
			{Dimension: cdualrun.DimensionFills, Metric: "fill_count", AbsTolerance: 1, RelTolerance: 0.1, MinSamples: 5},
			{Dimension: cdualrun.DimensionReturns, Metric: "equity_ratio", AbsTolerance: 0.01, RelTolerance: 0.05, MinSamples: 5},
			{Dimension: cdualrun.DimensionRisk, Metric: "max_drawdown", AbsTolerance: 0.01, RelTolerance: 0.05, MinSamples: 5},
			{Dimension: cdualrun.DimensionStability, Metric: "data_gap_days", AbsTolerance: 1, RelTolerance: 0.1, MinSamples: 5},
		},
	}
	hash, err := tolerance.ComputeContentHash()
	if err != nil {
		t.Fatalf("tolerance hash: %v", err)
	}
	tolerance.ContentHash = hash
	if err := tolerance.Validate(); err != nil {
		t.Fatalf("tolerance fixture invalid: %v", err)
	}
	return tolerance
}

func testSpec(t *testing.T) cfp.Spec {
	t.Helper()
	spec := cfp.Spec{
		PaperID:        "paper-monitor-1",
		DefinitionHash: testDefinition,
		ProtocolRef:    "research://protocols/momentum/v1",
		AccountID:      "acct-paper-1",
		UniverseRef:    "universe://csi300",
		StartDate:      "2026-11-01",
		EndDate:        "2026-12-31",
		CalendarRef:    "calendar://cn-a",
		CostModelRef:   "cost://default",
		RiskPolicyRef:  "risk://default",
		BaselineRef:    "core://runs/baseline-1",
		StopConditions: []cfp.StopCondition{{Kind: cfp.StopMaxDrawdown, Threshold: 0.2}},
		RegisteredBy:   "carol.director",
		RegisteredAt:   "2026-11-01T00:00:00Z",
	}
	hash, err := spec.ComputeSpecHash()
	if err != nil {
		t.Fatalf("spec hash: %v", err)
	}
	spec.SpecHash = hash
	if err := spec.Validate(); err != nil {
		t.Fatalf("spec fixture invalid: %v", err)
	}
	return spec
}

// snapshotBytes 构造一份 core 会回的合法快照。
//
// unavailable 给出「哪一维不可用」→ 该维 status=unavailable + reason，顶层
// coverage 必须是 unavailable；否则五维 absent（reason 必填）→ coverage incomplete。
func snapshotBytes(t *testing.T, definition, start, end string, unavailable []string) []byte {
	t.Helper()
	reasons := make(map[string]bool, len(unavailable))
	for _, name := range unavailable {
		reasons[name] = true
	}
	names := []string{"exposure", "fills", "returns", "risk", "stability"}
	dimensions := make([]cmonitor.Dimension, 0, len(names))
	for _, name := range names {
		dimension := cmonitor.Dimension{Name: name, Metrics: []cmonitor.MetricPair{}}
		if reasons[name] {
			dimension.Status = cmonitor.DimensionUnavailable
			dimension.Reason = "quant.paper_equity 里没有该 paper 的权益状态"
		} else {
			dimension.Status = cmonitor.DimensionAbsent
			dimension.Reason = "本期两侧都没有该维的取值"
		}
		dimensions = append(dimensions, dimension)
	}
	coverage := cmonitor.CoverageIncomplete
	if len(unavailable) > 0 {
		coverage = cmonitor.CoverageUnavailable
	}
	snapshot := cmonitor.ActualVsExpected{
		DefinitionHash: definition,
		PeriodStart:    start,
		PeriodEnd:      end,
		Dimensions:     dimensions,
		Coverage:       coverage,
		Unresolved:     []string{},
	}
	id, err := snapshot.ComputeSnapshotID()
	if err != nil {
		t.Fatalf("snapshot id: %v", err)
	}
	snapshot.SnapshotID = id
	contentHash, err := snapshot.ComputeContentHash()
	if err != nil {
		t.Fatalf("snapshot content hash: %v", err)
	}
	snapshot.ContentHash = contentHash
	if err := snapshot.Validate(); err != nil {
		t.Fatalf("snapshot fixture invalid: %v", err)
	}
	raw, err := json.Marshal(snapshot)
	if err != nil {
		t.Fatalf("encode snapshot: %v", err)
	}
	return raw
}

// fakeReporter 记录调用次数并回放固定响应 / 错误。
type fakeReporter struct {
	calls int
	body  []byte
	err   error
}

func (f *fakeReporter) Report(context.Context, monitor.Target) ([]byte, error) {
	f.calls++
	if f.err != nil {
		return nil, f.err
	}
	return f.body, nil
}

// echoReporter 按**本次 target 的周期**回一份合法快照（调度用例要知道调度器真的把
// 窗口算对了，而不是回放一份写死的周期）。
type echoReporter struct {
	t     *testing.T
	calls int
}

func (e *echoReporter) Report(_ context.Context, target monitor.Target) ([]byte, error) {
	e.calls++
	return snapshotBytes(e.t, target.Spec.DefinitionHash, target.PeriodStart, target.PeriodEnd, nil), nil
}

func testTarget(t *testing.T) monitor.Target {
	t.Helper()
	return monitor.Target{
		Spec:        testSpec(t),
		Tolerance:   testTolerance(t),
		PeriodStart: testPeriodFrom,
		PeriodEnd:   testPeriodTo,
	}
}

func newService(t *testing.T) (*monitor.Service, *monitor.MemoryEvidence, *fakeReporter) {
	t.Helper()
	evidence := monitor.NewMemoryEvidence(monitor.MemoryOptions{Now: testClock})
	reporter := &fakeReporter{body: snapshotBytes(t, testDefinition, testPeriodFrom, testPeriodTo, nil)}
	return monitor.New(monitor.Deps{Reporter: reporter, Evidence: evidence}), evidence, reporter
}

func TestReportRecordsEvidenceOncePerPeriod(t *testing.T) {
	service, evidence, reporter := newService(t)
	ctx := context.Background()

	first, err := service.Report(ctx, testTarget(t))
	if err != nil {
		t.Fatalf("first Report: %v", err)
	}
	if !first.Created || first.EvidenceID == "" {
		t.Fatalf("first Report = %+v, want created with an evidence id", first)
	}
	if first.Snapshot == nil {
		t.Fatal("first Report must carry the freshly computed snapshot")
	}
	if first.Evidence.SnapshotID != first.Snapshot.SnapshotID || first.Evidence.ContentHash != first.Snapshot.ContentHash {
		t.Fatalf("evidence summary %+v does not point back at the snapshot %+v", first.Evidence, first.Snapshot)
	}
	if first.Evidence.Coverage != string(cmonitor.CoverageIncomplete) {
		t.Fatalf("coverage = %q, want incomplete", first.Evidence.Coverage)
	}
	if len(first.Evidence.Dimensions) != 5 {
		t.Fatalf("dimensions = %d, want 5", len(first.Evidence.Dimensions))
	}

	second, err := service.Report(ctx, testTarget(t))
	if err != nil {
		t.Fatalf("repeat Report: %v", err)
	}
	if second.Created {
		t.Fatal("repeat Report must not create a second evidence row")
	}
	if second.EvidenceID != first.EvidenceID {
		t.Fatalf("repeat evidence id = %q, want %q", second.EvidenceID, first.EvidenceID)
	}
	if second.Snapshot != nil {
		t.Fatal("repeat Report must not pretend it recomputed the snapshot (no full copy is stored)")
	}
	if reporter.calls != 1 {
		t.Fatalf("core called %d times, want 1 (idempotent replays must not hit core)", reporter.calls)
	}
	if evidence.Len() != 1 {
		t.Fatalf("ledger rows = %d, want 1", evidence.Len())
	}
}

func TestReportCoreUnavailableWritesNoEvidence(t *testing.T) {
	evidence := monitor.NewMemoryEvidence(monitor.MemoryOptions{Now: testClock})
	reporter := &fakeReporter{err: monitor.ErrReporterUnavailable}
	service := monitor.New(monitor.Deps{Reporter: reporter, Evidence: evidence})

	_, err := service.Report(context.Background(), testTarget(t))
	if !errors.Is(err, monitor.ErrReporterUnavailable) {
		t.Fatalf("err = %v, want ErrReporterUnavailable (core 5xx / transport failure must stay visible)", err)
	}
	if evidence.Len() != 0 {
		t.Fatalf("ledger rows = %d, want 0（读不到不得写一条「看起来成功」的证据）", evidence.Len())
	}
}

func TestReportRecordsUnavailableCoverageAsIs(t *testing.T) {
	evidence := monitor.NewMemoryEvidence(monitor.MemoryOptions{Now: testClock})
	reporter := &fakeReporter{body: snapshotBytes(t, testDefinition, testPeriodFrom, testPeriodTo, []string{"returns"})}
	service := monitor.New(monitor.Deps{Reporter: reporter, Evidence: evidence})

	result, err := service.Report(context.Background(), testTarget(t))
	if err != nil {
		t.Fatalf("Report with coverage=unavailable: %v", err)
	}
	if !result.Created {
		t.Fatal("a legal unavailable snapshot must still be recorded (照实入账)")
	}
	if result.Evidence.Coverage != string(cmonitor.CoverageUnavailable) {
		t.Fatalf("coverage = %q, want unavailable（不得折成 absent / complete）", result.Evidence.Coverage)
	}
	if !strings.Contains(result.Evidence.Reason, "returns") {
		t.Fatalf("reason = %q, want it to name the unavailable dimension", result.Evidence.Reason)
	}
}

func TestReportRejectsSnapshotForAnotherTarget(t *testing.T) {
	evidence := monitor.NewMemoryEvidence(monitor.MemoryOptions{Now: testClock})
	reporter := &fakeReporter{body: snapshotBytes(t, strings.Repeat("b", 64), testPeriodFrom, testPeriodTo, nil)}
	service := monitor.New(monitor.Deps{Reporter: reporter, Evidence: evidence})

	_, err := service.Report(context.Background(), testTarget(t))
	if !errors.Is(err, monitor.ErrSnapshotMismatch) {
		t.Fatalf("err = %v, want ErrSnapshotMismatch（core 回了另一份定义的快照）", err)
	}
	if evidence.Len() != 0 {
		t.Fatalf("ledger rows = %d, want 0", evidence.Len())
	}
}

func TestReportValidatesTargetBeforeCallingCore(t *testing.T) {
	service, evidence, reporter := newService(t)
	target := testTarget(t)
	target.PeriodEnd = "2026-11-01" // 早于 period_start

	if _, err := service.Report(context.Background(), target); !errors.Is(err, monitor.ErrInvalidRequest) {
		t.Fatalf("err = %v, want ErrInvalidRequest", err)
	}
	if reporter.calls != 0 {
		t.Fatalf("core called %d times, want 0（形状不对的请求不得出网）", reporter.calls)
	}
	if evidence.Len() != 0 {
		t.Fatalf("ledger rows = %d, want 0", evidence.Len())
	}
}

func TestReportWithoutReporterFailsClosed(t *testing.T) {
	evidence := monitor.NewMemoryEvidence(monitor.MemoryOptions{Now: testClock})
	service := monitor.New(monitor.Deps{Evidence: evidence})
	if _, err := service.Report(context.Background(), testTarget(t)); !errors.Is(err, monitor.ErrReporterUnwired) {
		t.Fatalf("err = %v, want ErrReporterUnwired（没配 core 地址时不许伪造一份证据）", err)
	}
	if evidence.Len() != 0 {
		t.Fatalf("ledger rows = %d, want 0", evidence.Len())
	}
}

func TestLookupReadsBackByPeriod(t *testing.T) {
	service, _, _ := newService(t)
	ctx := context.Background()
	first, err := service.Report(ctx, testTarget(t))
	if err != nil {
		t.Fatalf("Report: %v", err)
	}
	read, err := service.Lookup(ctx, testDefinition, testPeriodFrom, testPeriodTo)
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	if read.EvidenceID != first.EvidenceID {
		t.Fatalf("lookup evidence id = %q, want %q", read.EvidenceID, first.EvidenceID)
	}
	if _, err := service.Lookup(ctx, testDefinition, "2026-12-06", "2026-12-07"); !errors.Is(err, monitor.ErrSnapshotNotFound) {
		t.Fatalf("err = %v, want ErrSnapshotNotFound", err)
	}
}

func testSchedule(t *testing.T, window monitor.MonitorWindow) monitor.MonitorSchedule {
	t.Helper()
	spec := testSpec(t)
	return monitor.MonitorSchedule{
		Name:            "daily-monitor",
		DefinitionHash:  spec.DefinitionHash,
		PaperID:         spec.PaperID,
		Spec:            spec,
		Tolerance:       testTolerance(t),
		Window:          window,
		IntervalSeconds: 3600,
		Enabled:         true,
	}
}

func TestSchedulerRepeatedTickIsIdempotent(t *testing.T) {
	evidence := monitor.NewMemoryEvidence(monitor.MemoryOptions{Now: testClock})
	reporter := &echoReporter{t: t}
	service := monitor.New(monitor.Deps{Reporter: reporter, Evidence: evidence})
	scheduler, err := monitor.NewScheduler(service, []monitor.MonitorSchedule{
		testSchedule(t, monitor.MonitorWindow{Mode: monitor.WindowDaily}),
	}, monitor.SchedulerOptions{Now: testClock})
	if err != nil {
		t.Fatalf("NewScheduler: %v", err)
	}

	created, err := scheduler.Tick(context.Background())
	if err != nil {
		t.Fatalf("first Tick: %v", err)
	}
	if created != 1 {
		t.Fatalf("first Tick created = %d, want 1", created)
	}
	created, err = scheduler.Tick(context.Background())
	if err != nil {
		t.Fatalf("second Tick: %v", err)
	}
	if created != 0 {
		t.Fatalf("second Tick created = %d, want 0（同窗口重复 tick 不得重复入账）", created)
	}
	if evidence.Len() != 1 {
		t.Fatalf("ledger rows = %d, want 1", evidence.Len())
	}
	if reporter.calls != 1 {
		t.Fatalf("core called %d times, want 1", reporter.calls)
	}
}

func TestSchedulerSurfacesPerScheduleFailures(t *testing.T) {
	evidence := monitor.NewMemoryEvidence(monitor.MemoryOptions{Now: testClock})
	reporter := &fakeReporter{err: monitor.ErrReporterUnavailable}
	service := monitor.New(monitor.Deps{Reporter: reporter, Evidence: evidence})

	reported := make(chan error, 2)
	scheduler, err := monitor.NewScheduler(service, []monitor.MonitorSchedule{
		testSchedule(t, monitor.MonitorWindow{Mode: monitor.WindowExplicit, Start: "2026-12-01", End: "2026-12-05"}),
	}, monitor.SchedulerOptions{
		Now: testClock,
		OnError: func(_ string, cause error) {
			reported <- cause
		},
	})
	if err != nil {
		t.Fatalf("NewScheduler: %v", err)
	}

	created, err := scheduler.Tick(context.Background())
	if err == nil {
		t.Fatal("Tick must return the failure（调度失败不得静默）")
	}
	if !errors.Is(err, monitor.ErrReporterUnavailable) {
		t.Fatalf("Tick err = %v, want it to wrap ErrReporterUnavailable", err)
	}
	if created != 0 {
		t.Fatalf("created = %d, want 0", created)
	}
	select {
	case cause := <-reported:
		if !errors.Is(cause, monitor.ErrReporterUnavailable) {
			t.Fatalf("reported cause = %v, want ErrReporterUnavailable", cause)
		}
	default:
		t.Fatal("OnError was never called（失败必须被上报到出口）")
	}
	if evidence.Len() != 0 {
		t.Fatalf("ledger rows = %d, want 0", evidence.Len())
	}
}

func TestSchedulerSkipsDisabledSchedules(t *testing.T) {
	service, evidence, reporter := newService(t)
	schedule := testSchedule(t, monitor.MonitorWindow{Mode: monitor.WindowDaily})
	schedule.Enabled = false
	scheduler, err := monitor.NewScheduler(service, []monitor.MonitorSchedule{schedule}, monitor.SchedulerOptions{Now: testClock})
	if err != nil {
		t.Fatalf("NewScheduler: %v", err)
	}
	created, err := scheduler.Tick(context.Background())
	if err != nil {
		t.Fatalf("Tick: %v", err)
	}
	if created != 0 || reporter.calls != 0 || evidence.Len() != 0 {
		t.Fatalf("disabled schedule still ran: created=%d core_calls=%d rows=%d", created, reporter.calls, evidence.Len())
	}
}

func TestScheduleValidationRejectsIdentityDrift(t *testing.T) {
	schedule := testSchedule(t, monitor.MonitorWindow{Mode: monitor.WindowDaily})
	schedule.DefinitionHash = strings.Repeat("c", 64)
	if err := schedule.Validate(); !errors.Is(err, monitor.ErrInvalidRequest) {
		t.Fatalf("err = %v, want ErrInvalidRequest（definition_hash 与 spec 不一致必须启动即拒）", err)
	}
	if _, err := monitor.NewScheduler(monitor.New(monitor.Deps{}), []monitor.MonitorSchedule{schedule}, monitor.SchedulerOptions{}); err == nil {
		t.Fatal("NewScheduler must refuse an inconsistent schedule")
	}
}

func TestEvidencePayloadPassesLedgerValidation(t *testing.T) {
	// 落账走的是 queue.PrepareEvidence：这里直接断言写进去的载荷能被账本接受，
	// 而不是「memory store 恰好看得懂」。
	service, _, _ := newService(t)
	result, err := service.Report(context.Background(), testTarget(t))
	if err != nil {
		t.Fatalf("Report: %v", err)
	}
	payload, err := json.Marshal(result.Evidence)
	if err != nil {
		t.Fatalf("encode payload: %v", err)
	}
	record := queue.EvidenceRecord{
		Kind:        queue.EvidenceKindActualVsExpected,
		SubjectKind: queue.SubjectKindDefinition,
		SubjectID:   testDefinition,
		Payload:     payload,
	}
	if err := queue.PrepareEvidence(&record); err != nil {
		t.Fatalf("PrepareEvidence: %v", err)
	}
}
