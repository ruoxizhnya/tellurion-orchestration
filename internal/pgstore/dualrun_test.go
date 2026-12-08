package pgstore_test

// 双跑控制面的 PG 腿（V3 M3a T2）：真库往返、幂等、CAS、库侧约束兜底。
// ORCHESTRATION_TEST_DSN 未设则 skip（台账如实记「未执行」，不用假 PASS 顶替）。

import (
	"context"
	"errors"
	"strings"
	"testing"

	"tellurion-orchestration/internal/dualrun"
)

// drTestSpec 组装一份最小合法预注册（窗口 = 单日 2026-12-08）。
func drTestSpec(dualRunID string) dualrun.Spec {
	spec := dualrun.Spec{
		DualRunID:               dualRunID,
		CandidateDefinitionHash: strings.Repeat("a", 64),
		CandidatePaperID:        "fp-candidate-pg",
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
		panic(err)
	}
	spec.SpecHash = hash
	return spec
}

// drTestDay 组装一行两链都正常、结论一致的日账。
func drTestDay(t *testing.T, dualRunID, tradingDay string) dualrun.DailyRecord {
	t.Helper()
	equity := 1.05
	rec := dualrun.DailyRecord{
		DualRunID:  dualRunID,
		TradingDay: tradingDay,
		Candidate: dualrun.ChainDay{
			ChainID: "candidate", RunID: "cand-run-" + tradingDay,
			DecisionIDs: []string{"dec-1", "dec-2"}, Equity: &equity, FillCount: 3,
			Status: dualrun.ChainStatusOK,
		},
		Authority: dualrun.ChainDay{
			ChainID: "authority", RunID: "auth-run-" + tradingDay,
			DecisionIDs: []string{"dec-1"}, Equity: &equity, FillCount: 2,
			Status: dualrun.ChainStatusOK,
		},
		Diff: dualrun.DiffConclusion{Conclusion: dualrun.ConclusionConsistent},
	}
	if err := rec.Validate(); err != nil {
		t.Fatalf("日账行不合法：%v", err)
	}
	return rec
}

// drTestSwitch 组装一条切换记录。
func drTestSwitch(t *testing.T, spec dualrun.Spec, switchID, approver string) dualrun.AuthoritySwitch {
	t.Helper()
	sw := dualrun.AuthoritySwitch{
		SwitchID:            switchID,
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
		Reason:              "四类归因全部接受",
	}
	hash, err := sw.ComputeSwitchHash()
	if err != nil {
		t.Fatalf("compute switch hash: %v", err)
	}
	sw.SwitchHash = hash
	return sw
}

func TestPGDualRunLifecycle(t *testing.T) {
	store := newStore(t)
	ctx := context.Background()
	dr := store.DualRun()

	spec := drTestSpec(strings.Repeat("1", 32))

	// 登记幂等。
	if created, err := dr.SaveSpec(ctx, spec); err != nil || !created {
		t.Fatalf("SaveSpec: created=%v err=%v", created, err)
	}
	if created, err := dr.SaveSpec(ctx, spec); err != nil || created {
		t.Fatalf("replay: created=%v err=%v", created, err)
	}
	// 同 id 换载荷 ⇒ 冲突；同指纹换 id ⇒ 冲突（唯一索引兜底）。
	drifted := drTestSpec(spec.DualRunID)
	drifted.RegisteredBy = "someone.else"
	driftedHash, _ := drifted.ComputeSpecHash()
	drifted.SpecHash = driftedHash
	if _, err := dr.SaveSpec(ctx, drifted); !errors.Is(err, dualrun.ErrSpecConflict) {
		t.Fatalf("同 id 换载荷应 ErrSpecConflict，得到 %v", err)
	}
	forged := drTestSpec(strings.Repeat("2", 32))
	forged.SpecHash = spec.SpecHash
	if _, err := dr.SaveSpec(ctx, forged); !errors.Is(err, dualrun.ErrSpecConflict) {
		t.Fatalf("同指纹换 id 应 ErrSpecConflict，得到 %v", err)
	}

	// spec 往返：列与 JSONB 逐字段同值。
	row, err := dr.GetSpec(ctx, spec.DualRunID)
	if err != nil {
		t.Fatalf("GetSpec: %v", err)
	}
	if row.State != dualrun.StateRegistered || row.Spec.SpecHash != spec.SpecHash ||
		row.Spec.ToleranceRef != spec.ToleranceRef || row.Spec.RegisteredAt != spec.RegisteredAt {
		t.Fatalf("spec 往返失真：%+v", row)
	}

	// CAS 迁移 + 竞争失败。
	if err := dr.SetState(ctx, spec.DualRunID, dualrun.StateRegistered, dualrun.StateRunning, "started by alice"); err != nil {
		t.Fatalf("start: %v", err)
	}
	if err := dr.SetState(ctx, spec.DualRunID, dualrun.StateRegistered, dualrun.StateRunning, "再次 start"); !errors.Is(err, dualrun.ErrInvalidTransition) {
		t.Fatalf("竞争 start 应 ErrInvalidTransition，得到 %v", err)
	}

	// 日行幂等：同日写两次读回同一行，不新增。
	rec := drTestDay(t, spec.DualRunID, "2026-12-08")
	hash, err := rec.ComputeHash()
	if err != nil {
		t.Fatalf("day hash: %v", err)
	}
	first, created, err := dr.SaveDay(ctx, rec, hash)
	if err != nil || !created {
		t.Fatalf("SaveDay: created=%v err=%v", created, err)
	}
	back, created, err := dr.SaveDay(ctx, rec, hash)
	if err != nil || created {
		t.Fatalf("SaveDay replay: created=%v err=%v", created, err)
	}
	if back.Hash != first.Hash || back.Record.TradingDay != "2026-12-08" {
		t.Fatalf("读回失真：%+v", back)
	}
	if back.Record.Candidate.RunID != "cand-run-2026-12-08" ||
		back.Record.Authority.RunID != "auth-run-2026-12-08" ||
		len(back.Record.Candidate.DecisionIDs) != 2 ||
		back.Record.Diff.Conclusion != dualrun.ConclusionConsistent {
		t.Fatalf("两链日行往返失真：candidate=%+v authority=%+v diff=%+v",
			back.Record.Candidate, back.Record.Authority, back.Record.Diff)
	}
	if back.Record.Candidate.Equity == nil || *back.Record.Candidate.Equity != 1.05 {
		t.Fatalf("equity 往返失真：%+v", back.Record.Candidate.Equity)
	}
	days, err := dr.ListDays(ctx, spec.DualRunID)
	if err != nil || len(days) != 1 {
		t.Fatalf("同日不得追加：rows=%d err=%v", len(days), err)
	}

	// 未登记的双跑不得有日账（FK 兜底 ⇒ ErrSpecNotFound）。
	if _, _, err := dr.SaveDay(ctx, drTestDay(t, strings.Repeat("9", 32), "2026-12-08"), strings.Repeat("0", 64)); !errors.Is(err, dualrun.ErrSpecNotFound) {
		t.Fatalf("未知 dual_run_id 应 ErrSpecNotFound，得到 %v", err)
	}

	// 完成 + 切换记录：只追加，重放幂等，同 id 换指纹冲突。
	if err := dr.SetState(ctx, spec.DualRunID, dualrun.StateRunning, dualrun.StateCompleted, "completed by carol"); err != nil {
		t.Fatalf("complete: %v", err)
	}
	sw := drTestSwitch(t, spec, strings.Repeat("5", 32), "carol.director")
	if created, err := dr.SaveSwitch(ctx, sw); err != nil || !created {
		t.Fatalf("SaveSwitch: created=%v err=%v", created, err)
	}
	if created, err := dr.SaveSwitch(ctx, sw); err != nil || created {
		t.Fatalf("switch replay: created=%v err=%v", created, err)
	}
	driftedSwitch := sw
	driftedSwitch.Reason = "改过的理由"
	driftedSwitchHash, _ := driftedSwitch.ComputeSwitchHash()
	driftedSwitch.SwitchHash = driftedSwitchHash
	if _, err := dr.SaveSwitch(ctx, driftedSwitch); !errors.Is(err, dualrun.ErrSwitchConflict) {
		t.Fatalf("同 switch_id 换指纹应 ErrSwitchConflict，得到 %v", err)
	}
	switches, err := dr.ListSwitches(ctx, spec.DualRunID)
	if err != nil || len(switches) != 1 {
		t.Fatalf("ListSwitches: rows=%d err=%v", len(switches), err)
	}
	got := switches[0]
	if got.SwitchID != sw.SwitchID || got.SwitchHash != sw.SwitchHash ||
		got.Approver != "carol.director" || got.DecidedAt != sw.DecidedAt ||
		got.RollbackTo != spec.AuthorityFreezeID {
		t.Fatalf("切换记录往返失真：%+v", got)
	}
}

// TestPGDualRunLibraryConstraints：库侧自己也要拒（Go 侧校验不能代替约束，
// 否则手写库的记录会绕过门禁）。
func TestPGDualRunLibraryConstraints(t *testing.T) {
	store := newStore(t)
	ctx := context.Background()
	dr := store.DualRun()
	pool := store.Pool()
	spec := drTestSpec(strings.Repeat("3", 32))
	if _, err := dr.SaveSpec(ctx, spec); err != nil {
		t.Fatalf("SaveSpec: %v", err)
	}

	insert := func(switchID, fromDef, toDef, rollbackTo, approver string) error {
		_, err := pool.Exec(ctx, `INSERT INTO run.authority_switches
			(switch_id, from_definition_hash, to_definition_hash, from_freeze_id, dual_run_id,
			 diff_ref, diff_hash, candidate_evidence_id, approver, decided_at,
			 rollback_to, reason, switch_hash)
			VALUES ($1,$2,$3,$4,$5,'ref',$6,$7,$8,'2026-12-08T10:00:00Z',$9,'r',$10)`,
			switchID, fromDef, toDef, spec.AuthorityFreezeID, spec.DualRunID,
			strings.Repeat("7", 64), strings.Repeat("8", 32), approver, rollbackTo, strings.Repeat("6", 64))
		return err
	}

	if err := insert(strings.Repeat("4", 32), spec.AuthorityDefinitionHash, spec.CandidateDefinitionHash,
		spec.AuthorityFreezeID, "agent:session-1"); err == nil {
		t.Fatal("库侧必须拒绝 agent 批准人（approver NOT LIKE 'agent:%'）")
	}
	if err := insert(strings.Repeat("4", 32), spec.AuthorityDefinitionHash, spec.CandidateDefinitionHash,
		strings.Repeat("f", 32), "carol.director"); err == nil {
		t.Fatal("库侧必须拒绝回退锚点不等于旧链冻结点（rollback_to = from_freeze_id）")
	}
	if err := insert(strings.Repeat("4", 32), spec.AuthorityDefinitionHash, spec.AuthorityDefinitionHash,
		spec.AuthorityFreezeID, "carol.director"); err == nil {
		t.Fatal("库侧必须拒绝原地切换（from <> to）")
	}
	if err := insert(strings.Repeat("4", 32), spec.AuthorityDefinitionHash, spec.CandidateDefinitionHash,
		spec.AuthorityFreezeID, "carol.director"); err != nil {
		t.Fatalf("合法裁决应可写：%v", err)
	}
	// state 词表也是库侧闭集。
	if _, err := pool.Exec(ctx, `UPDATE run.dual_run_specs SET state = 'promoted' WHERE dual_run_id = $1`,
		spec.DualRunID); err == nil {
		t.Fatal("库侧必须拒绝词表外的 state")
	}
}

// TestPGDualRunMigrateIdempotent：迁移重放幂等，三张表都在。
func TestPGDualRunMigrateIdempotent(t *testing.T) {
	store := newStore(t)
	ctx := context.Background()
	for i := 0; i < 2; i++ {
		if err := store.Migrate(ctx); err != nil {
			t.Fatalf("Migrate #%d: %v", i+1, err)
		}
	}
	pool := store.Pool()
	for _, table := range []string{"dual_run_specs", "dual_run_days", "authority_switches"} {
		var exists bool
		if err := pool.QueryRow(ctx, `SELECT EXISTS (
			SELECT 1 FROM information_schema.tables
			WHERE table_schema = 'run' AND table_name = $1)`, table).Scan(&exists); err != nil {
			t.Fatalf("probe %s: %v", table, err)
		}
		if !exists {
			t.Fatalf("run.%s 缺失", table)
		}
	}
	// 词表里真的有 dual_run_diff（M3a T2）与 actual_vs_expected（M3b T10）。
	var def string
	if err := pool.QueryRow(ctx, `SELECT pg_get_constraintdef(oid) FROM pg_constraint
		WHERE conname = 'run_evidence_kind_vocab' AND conrelid = 'run.run_evidence'::regclass`).Scan(&def); err != nil {
		t.Fatalf("read vocabulary: %v", err)
	}
	for _, kind := range []string{"dual_run_diff", "actual_vs_expected"} {
		if !strings.Contains(def, "'"+kind+"'") {
			t.Fatalf("kind 词表缺 %s：%s", kind, def)
		}
	}
	// M3c 的 kind 仍不得提前写进词表（提前进词表 = 把中间态当最终形态）。
	for _, kind := range []string{"revalidation_trigger"} {
		if strings.Contains(def, "'"+kind+"'") {
			t.Fatalf("M3c 的 kind %q 不得提前写进词表：%s", kind, def)
		}
	}
	// 主体词表含 definition（五维快照的主体是策略定义，不是某条 run）。
	var subjectDef string
	if err := pool.QueryRow(ctx, `SELECT pg_get_constraintdef(oid) FROM pg_constraint
		WHERE conname = 'run_evidence_subject_kind_known' AND conrelid = 'run.run_evidence'::regclass`).Scan(&subjectDef); err != nil {
		t.Fatalf("read subject vocabulary: %v", err)
	}
	if !strings.Contains(subjectDef, "'definition'") {
		t.Fatalf("subject_kind 词表缺 definition：%s", subjectDef)
	}
}
