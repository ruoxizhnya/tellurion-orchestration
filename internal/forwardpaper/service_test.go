package forwardpaper

// V3 M2 T7 · ForwardPaper 控制面服务层的判据用例（2026-12-07）。
//
// 覆盖验收单：register 幂等 / 冲突、未注册 Start 404、runner 未装配 Start 503、
// RunDay 幂等、停止条件触发即停且只一次、stopped 后 RunDay 409、Abort 缺 reason
// 400、晋级读口（active / latest）。

import (
	"context"
	"errors"
	"strings"
	"testing"

	cfp "github.com/ruoxizhnya/tellurion-contracts/forwardpaper"
)

const testDef = "1111111111111111111111111111111111111111111111111111111111111111"

// validSpec 组装一份最小合法预注册（spec_hash 由调用方经 RegisterSpec 复算补上）。
func validSpec(paperID string) Spec {
	return Spec{
		PaperID:        paperID,
		DefinitionHash: testDef,
		ProtocolRef:    "research://protocol/m2-t7/v1@" + strings.Repeat("3", 64),
		AccountID:      "paper-acct-t7",
		UniverseRef:    "universe://csi300/pit-v1",
		StartDate:      "2026-12-08",
		EndDate:        "2027-03-31",
		CalendarRef:    "calendar://csi/ashare-v1",
		CostModelRef:   "fees://ashare/default-v1",
		RiskPolicyRef:  "risk://policy/default-v1",
		BaselineRef:    "strategy://baseline/equal-weight-v1",
		StopConditions: []cfp.StopCondition{
			{Kind: cfp.StopMaxDrawdown, Threshold: 0.2},
			{Kind: cfp.StopDataGapDays, Threshold: 5},
		},
		RegisteredBy: "carol.ops",
		RegisteredAt: "2026-12-07T09:00:00Z",
	}
}

// stubRunner 是 Runner 的桩：回报固定行 / 错误，并计数调用次数（幂等判据：
// 同日重复 RunDay 不得二次打 runner）。
type stubRunner struct {
	rec   RunRecord
	err   error
	calls int
}

func (r *stubRunner) RunDay(_ context.Context, _ Spec, day string) (RunRecord, error) {
	r.calls++
	if r.err != nil {
		return RunRecord{}, r.err
	}
	out := r.rec
	if out.PaperID == "" {
		out.PaperID = "from-runner"
	}
	if out.TradingDay == "" {
		out.TradingDay = day
	}
	return out, nil
}

func newSvc(runner Runner) (*Service, *MemoryStore) {
	st := NewMemoryStore()
	return New(Deps{Store: st, Runner: runner}), st
}

func mustRegister(t *testing.T, s *Service, paperID string) Spec {
	t.Helper()
	spec, created, err := s.RegisterSpec(context.Background(), validSpec(paperID))
	if err != nil || !created {
		t.Fatalf("register %s: created=%v err=%v", paperID, created, err)
	}
	return spec
}

func TestRegisterSpecIdempotentAndConflicts(t *testing.T) {
	s, st := newSvc(nil)
	first, created, err := s.RegisterSpec(context.Background(), validSpec("fp-1"))
	if err != nil || !created {
		t.Fatalf("first register: created=%v err=%v", created, err)
	}
	if first.SpecHash == "" {
		t.Fatalf("spec_hash 必须由服务端复算补上")
	}

	// 同 paper_id 同载荷（含 registered_at）⇒ 幂等命中 created=false。
	if _, created, err := s.RegisterSpec(context.Background(), validSpec("fp-1")); err != nil || created {
		t.Fatalf("replay: created=%v err=%v", created, err)
	}

	// 同 paper_id 不同载荷 ⇒ 409 paper_id_conflict。
	drifted := validSpec("fp-1")
	drifted.RegisteredBy = "someone.else"
	if _, _, err := s.RegisterSpec(context.Background(), drifted); !errors.Is(err, ErrPaperIDConflict) {
		t.Fatalf("同 id 换载荷应 paper_id_conflict，得到 %v", err)
	}

	// 同指纹不同 id ⇒ 409 spec_hash_conflict。paper_id 进 hash，所以经服务层
	// 两个不同 id 永远算不出同一指纹——这条冲突只能由**绕过服务层的直写**撞出
	// （别的调用方 / 运维脚本）。守卫在 store 层，这里直写一次钉住它。
	forged := validSpec("fp-2")
	forged.SpecHash = first.SpecHash
	if _, err := st.SaveSpec(context.Background(), forged); !errors.Is(err, ErrSpecHashConflict) {
		t.Fatalf("同指纹换 id 应 spec_hash_conflict，得到 %v", err)
	}

	// 调用方自报错误的 spec_hash ⇒ 400（服务端复算优先，不复写自报值）。
	badHash := validSpec("fp-3")
	badHash.SpecHash = strings.Repeat("0", 64)
	if _, _, err := s.RegisterSpec(context.Background(), badHash); err == nil || !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("自报错误指纹应 400 invalid_params，得到 %v", err)
	}

	// 无停止条件 ⇒ 400（契约 Validate）。
	noStop := validSpec("fp-4")
	noStop.StopConditions = nil
	if _, _, err := s.RegisterSpec(context.Background(), noStop); err == nil || !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("无停止条件应 400，得到 %v", err)
	}
}

func TestStartFailsClosedAndTransitions(t *testing.T) {
	// runner 未装配 ⇒ 503（先于业务状态判定，fail-closed）。
	sUnwired, _ := newSvc(nil)
	_, err := sUnwired.Start(context.Background(), "no-such", "alice")
	if !errors.Is(err, ErrRunnerUnwired) {
		t.Fatalf("runner 未装配 Start 应 ErrRunnerUnwired，得到 %v", err)
	}

	runner := &stubRunner{}
	s, st := newSvc(runner)

	// 未注册 ⇒ 404 paper_not_found。
	if _, err := s.Start(context.Background(), "no-such", "alice"); !errors.Is(err, ErrPaperNotFound) {
		t.Fatalf("未注册 Start 应 ErrPaperNotFound，得到 %v", err)
	}
	// 缺 actor ⇒ 400。
	mustRegister(t, s, "fp-1")
	if _, err := s.Start(context.Background(), "fp-1", "  "); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("缺 actor 应 400，得到 %v", err)
	}
	// 正常启动。
	if state, err := s.Start(context.Background(), "fp-1", "alice"); err != nil || state != cfp.StateRunning {
		t.Fatalf("start: state=%s err=%v", state, err)
	}
	// 重复 start ⇒ 409 invalid_transition。
	if _, err := s.Start(context.Background(), "fp-1", "alice"); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("重复 start 应 invalid_transition，得到 %v", err)
	}
	if row, _ := st.GetSpec(context.Background(), "fp-1"); row.State != cfp.StateRunning {
		t.Fatalf("state = %s, want running", row.State)
	}
}

func TestRunDayIdempotent(t *testing.T) {
	runner := &stubRunner{rec: RunRecord{RunRecord: cfp.RunRecord{
		State: cfp.StateRunning, Filled: 2,
	}, Metrics: map[string]float64{"max_drawdown": 0.01}}}
	s, st := newSvc(runner)
	mustRegister(t, s, "fp-1")
	if _, err := s.Start(context.Background(), "fp-1", "alice"); err != nil {
		t.Fatalf("start: %v", err)
	}

	first, created, err := s.RunDay(context.Background(), "fp-1", "2026-12-08")
	if err != nil || !created {
		t.Fatalf("first run-day: created=%v err=%v", created, err)
	}
	if first.Filled != 2 {
		t.Fatalf("filled = %d, want 2", first.Filled)
	}
	// 同日重复 ⇒ 幂等读回既有行，且**不**二次打 runner。
	second, created, err := s.RunDay(context.Background(), "fp-1", "2026-12-08")
	if err != nil || created {
		t.Fatalf("replay: created=%v err=%v", created, err)
	}
	if second.Filled != first.Filled || runner.calls != 1 {
		t.Fatalf("幂等重放不得重跑：calls=%d row=%+v", runner.calls, second)
	}
	rows, err := st.ListRuns(context.Background(), "fp-1")
	if err != nil || len(rows) != 1 {
		t.Fatalf("同日不得追加第二行：rows=%d err=%v", len(rows), err)
	}
	// 日期形状不合法 ⇒ 400。
	if _, _, err := s.RunDay(context.Background(), "fp-1", "20261208"); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("坏日期应 400，得到 %v", err)
	}
}

func TestStopConditionTriggersOnce(t *testing.T) {
	runner := &stubRunner{rec: RunRecord{RunRecord: cfp.RunRecord{
		State: cfp.StateRunning,
	}, Metrics: map[string]float64{
		"max_drawdown": 0.25, // 阈值 0.2 ⇒ 触发
		// data_gap_days 缺测 ⇒ 如实不触发
	}}}
	s, st := newSvc(runner)
	mustRegister(t, s, "fp-1")
	if _, err := s.Start(context.Background(), "fp-1", "alice"); err != nil {
		t.Fatalf("start: %v", err)
	}

	rec, created, err := s.RunDay(context.Background(), "fp-1", "2026-12-08")
	if err != nil || !created {
		t.Fatalf("run-day: created=%v err=%v", created, err)
	}
	if rec.State != cfp.StateStopped || rec.ErrorCode != "stop_condition" {
		t.Fatalf("停止条件应触发：state=%s code=%s", rec.State, rec.ErrorCode)
	}
	for _, want := range []string{"max_drawdown", "0.2", "0.25", "缺测"} {
		if !strings.Contains(rec.ErrorMessage, want) {
			t.Fatalf("判词必须点名 %q：%s", want, rec.ErrorMessage)
		}
	}
	row, _ := st.GetSpec(context.Background(), "fp-1")
	if row.State != cfp.StateStopped || !strings.Contains(row.Reason, "max_drawdown") {
		t.Fatalf("paper 应 stopped 且判词留痕：state=%s reason=%s", row.State, row.Reason)
	}

	// stopped 后再 RunDay ⇒ 409（停止只触发一次）。
	_, _, err = s.RunDay(context.Background(), "fp-1", "2026-12-09")
	if !errors.Is(err, ErrNotRunning) {
		t.Fatalf("stopped 后 RunDay 应 forward_paper_not_running，得到 %v", err)
	}
	if runner.calls != 1 {
		t.Fatalf("停止后不得再打 runner：calls=%d", runner.calls)
	}

	// stopped → completed（人工确认）。
	if state, err := s.Complete(context.Background(), "fp-1", "carol"); err != nil || state != cfp.StateCompleted {
		t.Fatalf("complete: state=%s err=%v", state, err)
	}
}

func TestStopConditionWithoutMetricKeepsRunning(t *testing.T) {
	runner := &stubRunner{rec: RunRecord{RunRecord: cfp.RunRecord{State: cfp.StateRunning},
		Metrics: map[string]float64{"max_drawdown": 0.05}}}
	s, st := newSvc(runner)
	mustRegister(t, s, "fp-1")
	if _, err := s.Start(context.Background(), "fp-1", "alice"); err != nil {
		t.Fatalf("start: %v", err)
	}
	if _, created, err := s.RunDay(context.Background(), "fp-1", "2026-12-08"); err != nil || !created {
		t.Fatalf("run-day: %v", err)
	}
	row, _ := st.GetSpec(context.Background(), "fp-1")
	if row.State != cfp.StateRunning {
		t.Fatalf("未超阈值的实测值不得触发停止：state=%s", row.State)
	}
}

func TestCompleteAndAbortPaths(t *testing.T) {
	runner := &stubRunner{}
	s, st := newSvc(runner)
	mustRegister(t, s, "fp-1")

	// registered 直接 complete ⇒ 409（从未开跑）。
	if _, err := s.Complete(context.Background(), "fp-1", "alice"); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("registered complete 应 invalid_transition，得到 %v", err)
	}
	// abort 缺 reason ⇒ 400 abort_reason_missing。
	if _, err := s.Abort(context.Background(), "fp-1", "alice", "  "); !errors.Is(err, ErrAbortReasonMissing) {
		t.Fatalf("缺 reason 应 abort_reason_missing，得到 %v", err)
	}
	// running → completed。
	if _, err := s.Start(context.Background(), "fp-1", "alice"); err != nil {
		t.Fatalf("start: %v", err)
	}
	if _, err := s.Complete(context.Background(), "fp-1", "alice"); err != nil {
		t.Fatalf("running complete: %v", err)
	}
	// completed 不可中止、不可再完成。
	if _, err := s.Abort(context.Background(), "fp-1", "alice", "想反悔"); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("completed abort 应 invalid_transition，得到 %v", err)
	}

	// aborted 不可 complete。
	mustRegister(t, s, "fp-2")
	if _, err := s.Start(context.Background(), "fp-2", "alice"); err != nil {
		t.Fatalf("start: %v", err)
	}
	if state, err := s.Abort(context.Background(), "fp-2", "alice", "策略定义发现缺陷"); err != nil || state != cfp.StateAborted {
		t.Fatalf("abort: state=%s err=%v", state, err)
	}
	if row, _ := st.GetSpec(context.Background(), "fp-2"); !strings.Contains(row.Reason, "策略定义发现缺陷") {
		t.Fatalf("中止原因必须留痕：%q", row.Reason)
	}
	if _, err := s.Complete(context.Background(), "fp-2", "alice"); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("aborted complete 应 invalid_transition，得到 %v", err)
	}
	// stopped → aborted 也合法（停止后人工判死）。
	mustRegister(t, s, "fp-3")
	if _, err := s.Start(context.Background(), "fp-3", "alice"); err != nil {
		t.Fatalf("start: %v", err)
	}
	if err := st.SetState(context.Background(), "fp-3", cfp.StateRunning, cfp.StateStopped, "stop_condition"); err != nil {
		t.Fatalf("seed stop: %v", err)
	}
	if state, err := s.Abort(context.Background(), "fp-3", "alice", "复核后判死"); err != nil || state != cfp.StateAborted {
		t.Fatalf("stopped abort: state=%s err=%v", state, err)
	}
}

func TestForwardPaperAdmission(t *testing.T) {
	runner := &stubRunner{}
	s, _ := newSvc(runner)

	foreign := strings.Repeat("2", 64)
	mustRegister(t, s, "fp-1")
	active, latest, err := s.ForwardPaperAdmission(context.Background(), testDef)
	if err != nil || !active || latest != cfp.StateRegistered {
		t.Fatalf("registered 应 active：active=%v latest=%s err=%v", active, latest, err)
	}
	if _, latest, _ = s.ForwardPaperAdmission(context.Background(), foreign); latest != "" {
		t.Fatalf("无 spec 的定义 latest 应为空，得到 %s", latest)
	}

	// running 依旧 active；最新 spec（registered_at 更晚）决定 latest。
	later := validSpec("fp-2")
	later.RegisteredAt = "2026-12-07T10:00:00Z"
	if _, _, err := s.RegisterSpec(context.Background(), later); err != nil {
		t.Fatalf("register fp-2: %v", err)
	}
	if _, err := s.Start(context.Background(), "fp-2", "alice"); err != nil {
		t.Fatalf("start: %v", err)
	}
	active, latest, err = s.ForwardPaperAdmission(context.Background(), testDef)
	if err != nil || !active || latest != cfp.StateRunning {
		t.Fatalf("running 应 active 且 latest=running：active=%v latest=%s err=%v", active, latest, err)
	}

	// 完成后：fp-1 仍 registered（active 依旧），但最新 spec（fp-2，registered_at
	// 更晚）的态决定 latest = completed。
	if _, err := s.Complete(context.Background(), "fp-2", "carol"); err != nil {
		t.Fatalf("complete: %v", err)
	}
	active, latest, err = s.ForwardPaperAdmission(context.Background(), testDef)
	if err != nil || !active || latest != cfp.StateCompleted {
		t.Fatalf("completed 应 latest=completed（fp-1 registered 维持 active）：active=%v latest=%s err=%v", active, latest, err)
	}
}

func TestRunnerUnwiredRunDayFailsClosed(t *testing.T) {
	// spec 已注册、runner 缺席：RunDay 也 fail-closed（不跑一个没人执行的日子）。
	s, _ := newSvc(nil)
	mustRegister(t, s, "fp-1")
	if _, _, err := s.RunDay(context.Background(), "fp-1", "2026-12-08"); !errors.Is(err, ErrRunnerUnwired) {
		t.Fatalf("runner 未装配 RunDay 应 ErrRunnerUnwired，得到 %v", err)
	}
}
