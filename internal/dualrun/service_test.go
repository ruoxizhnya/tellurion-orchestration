package dualrun_test

// 双跑控制面的服务层用例（V3 M3a T2）。
//
// 每条用例只验一件事：状态机 / 同日幂等 / 候选失败隔离 / 读面隔离 / 切换准入。
// 全部跑在 MemoryStore 上；同口径的 PG 腿在 internal/pgstore/dualrun_test.go。

import (
	"context"
	"errors"
	"strings"
	"testing"

	cdr "github.com/ruoxizhnya/tellurion-contracts/dualrun"

	"tellurion-orchestration/internal/dualrun"
)

// baseSpec 组装一份最小合法预注册（窗口 = 单日 2026-12-08，便于「窗口末端已到」）。
func baseSpec(t *testing.T, dualRunID string) dualrun.Spec {
	t.Helper()
	spec := dualrun.Spec{
		DualRunID:               dualRunID,
		CandidateDefinitionHash: strings.Repeat("a", 64),
		CandidatePaperID:        "fp-candidate-1",
		AuthorityDefinitionHash: strings.Repeat("b", 64),
		AuthorityFreezeID:       strings.Repeat("c", 32),
		WindowStart:             "2026-12-08",
		WindowEnd:               "2026-12-08",
		CalendarRef:             "calendar://csi/ashare-v1",
		UniverseRef:             "universe://csi300/pit-v1",
		CostModelRef:            "fees://ashare/default-v1",
		RiskPolicyRef:           "risk://policy/default-v1",
		BaselineRef:             "strategy://baseline/equal-weight-v1",
		ToleranceRef:            "tolerance://dual_run_tolerance/v1@" + strings.Repeat("d", 64),
		ShadowSpecHash:          strings.Repeat("e", 64),
		RegisteredBy:            "carol.ops",
		RegisteredAt:            "2026-12-07T09:00:00Z",
	}
	hash, err := spec.ComputeSpecHash()
	if err != nil {
		t.Fatalf("compute spec hash: %v", err)
	}
	spec.SpecHash = hash
	return spec
}

// chainOK 是一条当日正常的链。
func chainOK(chainID, runID string, fill int) dualrun.ChainDay {
	equity := 1.0
	return dualrun.ChainDay{
		ChainID:     chainID,
		RunID:       runID,
		DecisionIDs: []string{"decision-" + runID},
		Equity:      &equity,
		FillCount:   fill,
		Status:      dualrun.ChainStatusOK,
	}
}

// chainBroken 是一条当日不可用的链（equity 必须为 null）。
func chainBroken(chainID, status, reason string) dualrun.ChainDay {
	return dualrun.ChainDay{ChainID: chainID, Status: dualrun.ChainStatus(status), Reason: reason}
}

// dayOf 组装一行日账。
func dayOf(t *testing.T, dualRunID, tradingDay string, candidate, authority dualrun.ChainDay, diff dualrun.DiffConclusion) dualrun.DailyRecord {
	t.Helper()
	rec := dualrun.DailyRecord{
		DualRunID:  dualRunID,
		TradingDay: tradingDay,
		Candidate:  candidate,
		Authority:  authority,
		Diff:       diff,
	}
	if err := rec.Validate(); err != nil {
		t.Fatalf("日账行不合法：%v", err)
	}
	return rec
}

// consistentDay 是两链都正常、结论一致的一天。
func consistentDay(t *testing.T, dualRunID, tradingDay string) dualrun.DailyRecord {
	t.Helper()
	return dayOf(t, dualRunID, tradingDay,
		chainOK("candidate", "cand-run-"+tradingDay, 3),
		chainOK("authority", "auth-run-"+tradingDay, 2),
		dualrun.DiffConclusion{Conclusion: dualrun.ConclusionConsistent},
	)
}

// runningService 返回一个已 start 的双跑控制面。
func runningService(t *testing.T, spec dualrun.Spec) (*dualrun.Service, dualrun.Store) {
	t.Helper()
	store := dualrun.NewMemoryStore()
	svc := dualrun.New(store)
	ctx := context.Background()
	if _, created, err := svc.RegisterSpec(ctx, spec); err != nil || !created {
		t.Fatalf("RegisterSpec: created=%v err=%v", created, err)
	}
	if _, err := svc.Start(ctx, spec.DualRunID, "alice"); err != nil {
		t.Fatalf("Start: %v", err)
	}
	return svc, store
}

// TestRegisterRejectsMissingFreezeAndTolerance 是注册校验的负例：缺冻结点、缺容差
// 引用都必须在**契约层**被拒（不是「默认允许」，也不是服务端补一个空串）。
func TestRegisterRejectsMissingFreezeAndTolerance(t *testing.T) {
	spec := baseSpec(t, strings.Repeat("1", 32))

	noFreeze := spec
	noFreeze.AuthorityFreezeID = ""
	if err := noFreeze.Validate(); err == nil || !strings.Contains(err.Error(), "authority_freeze_id") {
		t.Fatalf("缺 authority_freeze_id 应被拒且点名，得到 %v", err)
	}

	noTolerance := spec
	noTolerance.ToleranceRef = ""
	if err := noTolerance.Validate(); err == nil || !strings.Contains(err.Error(), "tolerance_ref") {
		t.Fatalf("缺 tolerance_ref 应被拒且点名，得到 %v", err)
	}

	// 服务层同样拒：形状判据只有一份实现，但服务不信任调用方已校验过。
	svc := dualrun.New(dualrun.NewMemoryStore())
	if _, _, err := svc.RegisterSpec(context.Background(), noFreeze); !errors.Is(err, dualrun.ErrInvalidRequest) {
		t.Fatalf("服务层应回 ErrInvalidRequest，得到 %v", err)
	}

	// 自报 hash 与复算值不一致 ⇒ 拒（指纹由内容派生）。
	forged := spec
	forged.SpecHash = strings.Repeat("f", 64)
	if _, _, err := svc.RegisterSpec(context.Background(), forged); !errors.Is(err, dualrun.ErrInvalidRequest) {
		t.Fatalf("hash 不自洽应回 ErrInvalidRequest，得到 %v", err)
	}
}

// TestRecordDaySameDayIsIdempotent：同 (dual_run_id, trading_day) 重复上报读回既有行，
// 不新增行、不重判状态。
func TestRecordDaySameDayIsIdempotent(t *testing.T) {
	spec := baseSpec(t, strings.Repeat("2", 32))
	svc, store := runningService(t, spec)
	ctx := context.Background()
	rec := consistentDay(t, spec.DualRunID, "2026-12-08")

	first, created, err := svc.RecordDay(ctx, rec)
	if err != nil || !created {
		t.Fatalf("首行：created=%v err=%v", created, err)
	}
	second, created, err := svc.RecordDay(ctx, rec)
	if err != nil || created {
		t.Fatalf("重放：created=%v err=%v", created, err)
	}
	if first.Hash != second.Hash || first.Record.TradingDay != second.Record.TradingDay {
		t.Fatalf("重放必须读回同一行：%+v vs %+v", first, second)
	}
	days, err := store.ListDays(ctx, spec.DualRunID)
	if err != nil || len(days) != 1 {
		t.Fatalf("同日不得追加：rows=%d err=%v", len(days), err)
	}
	// 重放不得重判状态：状态仍是 running（不是因为「又跑了一天」被推进）。
	row, err := store.GetSpec(ctx, spec.DualRunID)
	if err != nil || row.State != dualrun.StateRunning {
		t.Fatalf("state=%s err=%v，want running", row.State, err)
	}
}

// TestCandidateFailureDoesNotAffectAuthority：候选链当日失败只把本轮双跑停在
// stopped(candidate_failed)，旧链的日账与读面一个字都不动。
func TestCandidateFailureDoesNotAffectAuthority(t *testing.T) {
	spec := baseSpec(t, strings.Repeat("3", 32))
	spec.WindowStart = "2026-12-08"
	spec.WindowEnd = "2026-12-09"
	hash, err := spec.ComputeSpecHash()
	if err != nil {
		t.Fatalf("compute spec hash: %v", err)
	}
	spec.SpecHash = hash
	svc, store := runningService(t, spec)
	ctx := context.Background()

	if _, created, err := svc.RecordDay(ctx, consistentDay(t, spec.DualRunID, "2026-12-08")); err != nil || !created {
		t.Fatalf("day 1: created=%v err=%v", created, err)
	}
	failed := dayOf(t, spec.DualRunID, "2026-12-09",
		chainBroken("candidate", string(dualrun.ChainStatusFailed), "candidate runner 超时"),
		chainOK("authority", "auth-run-2026-12-09", 4),
		dualrun.DiffConclusion{Conclusion: dualrun.ConclusionUnavailable, Reason: "候选链当日失败"},
	)
	if _, created, err := svc.RecordDay(ctx, failed); err != nil || !created {
		t.Fatalf("day 2: created=%v err=%v", created, err)
	}

	row, err := store.GetSpec(ctx, spec.DualRunID)
	if err != nil {
		t.Fatalf("GetSpec: %v", err)
	}
	if row.State != dualrun.StateStopped || !strings.HasPrefix(row.Reason, dualrun.ReasonCandidateFailed) {
		t.Fatalf("候选链失败应 stopped(%s)，得到 state=%s reason=%q", dualrun.ReasonCandidateFailed, row.State, row.Reason)
	}
	if !strings.Contains(row.Reason, "2026-12-09") {
		t.Fatalf("停止判词要点名是哪一天：%q", row.Reason)
	}

	// 旧链可读、不被删改：两行都在，权威链读面仍是旧链的数据。
	days, err := store.ListDays(ctx, spec.DualRunID)
	if err != nil || len(days) != 2 {
		t.Fatalf("日账不得因候选失败被删：rows=%d err=%v", len(days), err)
	}
	authority, err := svc.Chain(ctx, spec.DualRunID, dualrun.RoleAuthority)
	if err != nil {
		t.Fatalf("Chain(authority): %v", err)
	}
	if len(authority.Days) != 2 {
		t.Fatalf("权威链读面应有 2 天，得到 %d", len(authority.Days))
	}
	for _, day := range authority.Days {
		if day.Authority != dualrun.RoleAuthority {
			t.Fatalf("权威读面出现非 authority 行：%+v", day)
		}
		if !strings.HasPrefix(day.Chain.RunID, "auth-run-") {
			t.Fatalf("权威读面混入了别的链：%+v", day.Chain)
		}
	}
	if last := authority.Days[1]; last.Chain.Status != dualrun.ChainStatusOK || last.Chain.RunID != "auth-run-2026-12-09" {
		t.Fatalf("旧链当日事实不得被候选失败改写：%+v", last.Chain)
	}

	// stopped 之后不再收日账（停止只发生一次）。
	if _, _, err := svc.RecordDay(ctx, consistentDay(t, spec.DualRunID, "2026-12-08")); !errors.Is(err, dualrun.ErrNotRunning) {
		t.Fatalf("stopped 后再上报应 ErrNotRunning，得到 %v", err)
	}
}

// TestChainReadIsolatesCandidate：默认读面只回权威链；候选链的每一行都带
// authority=candidate（候选数据不得出现在权威读面里）。
func TestChainReadIsolatesCandidate(t *testing.T) {
	spec := baseSpec(t, strings.Repeat("4", 32))
	svc, _ := runningService(t, spec)
	ctx := context.Background()
	if _, _, err := svc.RecordDay(ctx, consistentDay(t, spec.DualRunID, "2026-12-08")); err != nil {
		t.Fatalf("RecordDay: %v", err)
	}

	view, err := svc.StateOf(ctx, spec.DualRunID)
	if err != nil {
		t.Fatalf("StateOf: %v", err)
	}
	if view.Chain.Authority != dualrun.RoleAuthority {
		t.Fatalf("默认读面必须是权威链，得到 %q", view.Chain.Authority)
	}
	for _, day := range view.Chain.Days {
		if day.Authority != dualrun.RoleAuthority || day.Chain.ChainID != "authority" {
			t.Fatalf("权威读面混入候选数据：%+v", day)
		}
	}

	candidate, err := svc.Chain(ctx, spec.DualRunID, dualrun.RoleCandidate)
	if err != nil {
		t.Fatalf("Chain(candidate): %v", err)
	}
	if candidate.Authority != dualrun.RoleCandidate {
		t.Fatalf("候选读面必须标注 candidate，得到 %q", candidate.Authority)
	}
	for _, day := range candidate.Days {
		if day.Authority != dualrun.RoleCandidate || day.Chain.ChainID != "candidate" {
			t.Fatalf("候选读面行必须自带 authority=candidate：%+v", day)
		}
	}

	// 未知角色 ⇒ 400（不是「默认回权威链」的静默降级）。
	if _, err := svc.Chain(ctx, spec.DualRunID, dualrun.ChainRole("both")); !errors.Is(err, dualrun.ErrInvalidRequest) {
		t.Fatalf("未知链角色应 ErrInvalidRequest，得到 %v", err)
	}
}

// TestDualRunCompletionDoesNotSwitch：双跑完成**不写**切换记录（切换是独立裁决，
// 不是双跑自动结果）。
func TestDualRunCompletionDoesNotSwitch(t *testing.T) {
	spec := baseSpec(t, strings.Repeat("5", 32))
	svc, store := runningService(t, spec)
	ctx := context.Background()
	if _, _, err := svc.RecordDay(ctx, consistentDay(t, spec.DualRunID, "2026-12-08")); err != nil {
		t.Fatalf("RecordDay: %v", err)
	}
	state, err := svc.Complete(ctx, spec.DualRunID, "carol")
	if err != nil || state != dualrun.StateCompleted {
		t.Fatalf("Complete: state=%s err=%v", state, err)
	}
	switches, err := store.ListSwitches(ctx, spec.DualRunID)
	if err != nil {
		t.Fatalf("ListSwitches: %v", err)
	}
	if len(switches) != 0 {
		t.Fatalf("双跑完成不得自动写切换记录，得到 %d 条：%+v", len(switches), switches)
	}
	view, err := svc.StateOf(ctx, spec.DualRunID)
	if err != nil || len(view.Switches) != 0 {
		t.Fatalf("读面也不得出现切换记录：len=%d err=%v", len(view.Switches), err)
	}
}

// switchOf 组装一条切换记录（hash 由内容派生）。
func switchOf(t *testing.T, spec dualrun.Spec, approver string) dualrun.AuthoritySwitch {
	t.Helper()
	sw := dualrun.AuthoritySwitch{
		SwitchID:            strings.Repeat("9", 32),
		FromDefinitionHash:  spec.AuthorityDefinitionHash,
		ToDefinitionHash:    spec.CandidateDefinitionHash,
		FromFreezeID:        spec.AuthorityFreezeID,
		DualRunID:           spec.DualRunID,
		DiffRef:             "analytics://reports/dual-run/" + spec.DualRunID,
		DiffHash:            strings.Repeat("7", 64),
		CandidateEvidenceID: strings.Repeat("8", 32),
		Approver:            approver,
		DecidedAt:           "2026-12-08T10:00:00Z",
		RollbackTo:          spec.AuthorityFreezeID,
		Reason:              "四类归因全部接受，差异在声明容差内",
	}
	hash, err := sw.ComputeSwitchHash()
	if err != nil {
		t.Fatalf("compute switch hash: %v", err)
	}
	sw.SwitchHash = hash
	return sw
}

// TestAuthoritySwitchRequiresHumanApproval：agent 身份不得批准；人类批准人 + 已完成的
// 双跑 + 可采纳结论才落账。
func TestAuthoritySwitchRequiresHumanApproval(t *testing.T) {
	spec := baseSpec(t, strings.Repeat("6", 32))
	svc, store := runningService(t, spec)
	ctx := context.Background()
	if _, _, err := svc.RecordDay(ctx, consistentDay(t, spec.DualRunID, "2026-12-08")); err != nil {
		t.Fatalf("RecordDay: %v", err)
	}

	// 未 completed ⇒ 拒绝（跑都没跑完，谈不上切换依据）。
	agent := switchOf(t, spec, "agent:session-1")
	if _, _, err := svc.SubmitSwitch(ctx, agent); !errors.Is(err, dualrun.ErrAgentCannotApprove) {
		t.Fatalf("agent 批准人应 ErrAgentCannotApprove，得到 %v", err)
	}

	if _, err := svc.Complete(ctx, spec.DualRunID, "carol"); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	if _, _, err := svc.SubmitSwitch(ctx, agent); !errors.Is(err, dualrun.ErrAgentCannotApprove) {
		t.Fatalf("agent 批准人应 ErrAgentCannotApprove，得到 %v", err)
	}
	if switches, _ := store.ListSwitches(ctx, spec.DualRunID); len(switches) != 0 {
		t.Fatalf("被拒的切换不得落账：%+v", switches)
	}

	human := switchOf(t, spec, "carol.director")
	saved, created, err := svc.SubmitSwitch(ctx, human)
	if err != nil || !created {
		t.Fatalf("人类批准人应落账：created=%v err=%v", created, err)
	}
	if saved.SwitchHash != human.SwitchHash {
		t.Fatalf("落账的指纹必须与提交的一致：%q vs %q", saved.SwitchHash, human.SwitchHash)
	}
	// 幂等重放：同 switch_id 同指纹 ⇒ created=false。
	if _, created, err := svc.SubmitSwitch(ctx, human); err != nil || created {
		t.Fatalf("重放：created=%v err=%v", created, err)
	}
}

// TestSwitchRejectedStates：切换的准入被逐条守住——未完成、结论不可采纳、身份不符、
// 一轮双跑只产一次裁决。
func TestSwitchRejectedStates(t *testing.T) {
	spec := baseSpec(t, strings.Repeat("7", 32))
	svc, _ := runningService(t, spec)
	ctx := context.Background()
	if _, _, err := svc.RecordDay(ctx, consistentDay(t, spec.DualRunID, "2026-12-08")); err != nil {
		t.Fatalf("RecordDay: %v", err)
	}

	// 双跑还在 running ⇒ 拒。
	if _, _, err := svc.SubmitSwitch(ctx, switchOf(t, spec, "carol.director")); !errors.Is(err, dualrun.ErrDualRunNotCompleted) {
		t.Fatalf("未 completed 应 ErrDualRunNotCompleted，得到 %v", err)
	}

	// 结论不可采纳：候选链 unavailable 的一天 ⇒ 结论 unavailable ⇒ 不得切换。
	unavailable := baseSpec(t, strings.Repeat("a", 32))
	svc2, _ := runningService(t, unavailable)
	rec := dayOf(t, unavailable.DualRunID, "2026-12-08",
		chainBroken("candidate", string(dualrun.ChainStatusUnavailable), "候选链数据缺口"),
		chainOK("authority", "auth-run-x", 1),
		dualrun.DiffConclusion{Conclusion: dualrun.ConclusionUnavailable, Reason: "候选链数据缺口"},
	)
	if _, _, err := svc2.RecordDay(ctx, rec); err != nil {
		t.Fatalf("RecordDay(unavailable): %v", err)
	}
	if _, err := svc2.Complete(ctx, unavailable.DualRunID, "carol"); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	if _, _, err := svc2.SubmitSwitch(ctx, switchOf(t, unavailable, "carol.director")); !errors.Is(err, dualrun.ErrConclusionNotAdmissible) {
		t.Fatalf("unavailable 结论应 ErrConclusionNotAdmissible，得到 %v", err)
	}

	// 身份不符：把 from/to 写成别的定义 ⇒ 拒（from 必须是当前权威）。
	mismatched := switchOf(t, spec, "carol.director")
	mismatched.FromDefinitionHash = strings.Repeat("f", 64)
	mismatched.SwitchHash, _ = mismatched.ComputeSwitchHash()
	if _, err := svc.Complete(ctx, spec.DualRunID, "carol"); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	if _, _, err := svc.SubmitSwitch(ctx, mismatched); !errors.Is(err, dualrun.ErrAuthorityMismatch) {
		t.Fatalf("身份不符应 ErrAuthorityMismatch，得到 %v", err)
	}

	// 第一条人类裁决落账后，第二条必须被拒（一轮双跑只产一次裁决）。
	if _, _, err := svc.SubmitSwitch(ctx, switchOf(t, spec, "carol.director")); err != nil {
		t.Fatalf("首条裁决应落账：%v", err)
	}
	second := switchOf(t, spec, "dave.director")
	second.SwitchID = strings.Repeat("b", 32)
	second.SwitchHash, _ = second.ComputeSwitchHash()
	if _, _, err := svc.SubmitSwitch(ctx, second); !errors.Is(err, dualrun.ErrSwitchAlreadyRecorded) {
		t.Fatalf("第二条裁决应 ErrSwitchAlreadyRecorded，得到 %v", err)
	}
}

// TestDayOutsideWindowAndIncompleteLedger：越窗日行与「窗口没走完就 complete」都拒。
func TestDayOutsideWindowAndIncompleteLedger(t *testing.T) {
	spec := baseSpec(t, strings.Repeat("c", 32))
	spec.WindowStart = "2026-12-08"
	spec.WindowEnd = "2026-12-10"
	hash, err := spec.ComputeSpecHash()
	if err != nil {
		t.Fatalf("compute spec hash: %v", err)
	}
	spec.SpecHash = hash
	svc, _ := runningService(t, spec)
	ctx := context.Background()

	if _, _, err := svc.RecordDay(ctx, consistentDay(t, spec.DualRunID, "2026-12-11")); !errors.Is(err, dualrun.ErrDayOutOfWindow) {
		t.Fatalf("越窗日行应 ErrDayOutOfWindow，得到 %v", err)
	}
	if _, _, err := svc.RecordDay(ctx, consistentDay(t, spec.DualRunID, "2026-12-09")); err != nil {
		t.Fatalf("RecordDay: %v", err)
	}
	// 末端是 12-10，日账只到 12-09 ⇒ 不得 completed。
	if _, err := svc.Complete(ctx, spec.DualRunID, "carol"); !errors.Is(err, dualrun.ErrDayLedgerIncomplete) {
		t.Fatalf("窗口未走完应 ErrDayLedgerIncomplete，得到 %v", err)
	}
}

// TestAbortGuards：reason 必填；终态不可再迁移。
func TestAbortGuards(t *testing.T) {
	spec := baseSpec(t, strings.Repeat("d", 32))
	svc, _ := runningService(t, spec)
	ctx := context.Background()

	if _, err := svc.Abort(ctx, spec.DualRunID, "carol", "  "); !errors.Is(err, dualrun.ErrInvalidRequest) {
		t.Fatalf("缺 reason 应 ErrInvalidRequest，得到 %v", err)
	}
	if state, err := svc.Abort(ctx, spec.DualRunID, "carol", "定义缺陷"); err != nil || state != dualrun.StateAborted {
		t.Fatalf("Abort: state=%s err=%v", state, err)
	}
	if _, err := svc.Abort(ctx, spec.DualRunID, "carol", "再来一次"); !errors.Is(err, dualrun.ErrInvalidTransition) {
		t.Fatalf("重复中止应 ErrInvalidTransition，得到 %v", err)
	}
	if _, err := svc.Complete(ctx, spec.DualRunID, "carol"); !errors.Is(err, dualrun.ErrInvalidTransition) {
		t.Fatalf("aborted 不可 complete，得到 %v", err)
	}
}

// TestSpecConflictOnSameID：同 dual_run_id 换载荷拒（spec 一经 registered 不可改）；
// 同指纹换 id 由 store 侧兜底（服务层的契约校验先拒这种不自洽的载荷，所以那条
// 兜底只能用 store 直接验）。
func TestSpecConflictOnSameID(t *testing.T) {
	spec := baseSpec(t, strings.Repeat("e", 32))
	svc, store := runningService(t, spec)
	ctx := context.Background()

	drifted := baseSpec(t, spec.DualRunID)
	drifted.RegisteredBy = "someone.else"
	drifted.SpecHash, _ = drifted.ComputeSpecHash()
	if _, _, err := svc.RegisterSpec(ctx, drifted); !errors.Is(err, dualrun.ErrSpecConflict) {
		t.Fatalf("同 id 换载荷应 ErrSpecConflict，得到 %v", err)
	}
	// 同指纹换 id：dual_run_id 进 canonical，正常途径造不出这种载荷（契约先拒）；
	// 绕过服务直接写 store，确认「同一份指纹只能有一个身份」的兜底真的在。
	forged := spec
	forged.DualRunID = strings.Repeat("f", 32)
	forged.RegisteredBy = "someone.else"
	forged.RegisteredAt = "2026-12-07T09:30:00Z"
	if _, err := store.SaveSpec(ctx, forged); !errors.Is(err, dualrun.ErrSpecConflict) {
		t.Fatalf("同指纹换 id 应 ErrSpecConflict，得到 %v", err)
	}
}

// 编译期断言：本包对外形状确实是 contracts 的形状（改 contracts 会在这里先红）。
var _ = cdr.Spec{}
