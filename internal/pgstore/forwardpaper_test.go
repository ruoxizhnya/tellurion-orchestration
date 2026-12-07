package pgstore_test

// ForwardPaper 控制面的 PG 腿（V3 M2 T7）：真库往返、幂等 upsert、约束兜底的
// 冲突判据、CAS 迁移。ORCHESTRATION_TEST_DSN 未设则 skip（台账如实记「未执行」）。

import (
	"context"
	"errors"
	"strings"
	"testing"

	"tellurion-orchestration/internal/forwardpaper"
)

// fpTestSpec 组装一份最小合法预注册。
func fpTestSpec(paperID string) forwardpaper.Spec {
	return forwardpaper.Spec{
		PaperID:        paperID,
		DefinitionHash: strings.Repeat("7", 64),
		ProtocolRef:    "research://protocol/m2-t7/v1@" + strings.Repeat("3", 64),
		AccountID:      "paper-acct-pg",
		UniverseRef:    "universe://csi300/pit-v1",
		StartDate:      "2026-12-08",
		EndDate:        "2027-03-31",
		CalendarRef:    "calendar://csi/ashare-v1",
		CostModelRef:   "fees://ashare/default-v1",
		RiskPolicyRef:  "risk://policy/default-v1",
		BaselineRef:    "strategy://baseline/equal-weight-v1",
		StopConditions: []forwardpaper.StopCondition{
			{Kind: forwardpaper.StopMaxDrawdown, Threshold: 0.2},
			{Kind: forwardpaper.StopDataGapDays, Threshold: 5, Note: "缺口五日"},
		},
		RegisteredBy: "carol.ops",
		RegisteredAt: "2026-12-07T09:00:00Z",
	}
}

func TestPGForwardPaperLifecycle(t *testing.T) {
	store := newStore(t)
	ctx := context.Background()
	fps := store.ForwardPaper()

	// 登记幂等 + 服务端复算。
	spec := fpTestSpec("fp-pg-1")
	hash, err := spec.ComputeSpecHash()
	if err != nil {
		t.Fatalf("compute hash: %v", err)
	}
	spec.SpecHash = hash
	if created, err := fps.SaveSpec(ctx, spec); err != nil || !created {
		t.Fatalf("SaveSpec: created=%v err=%v", created, err)
	}
	if created, err := fps.SaveSpec(ctx, spec); err != nil || created {
		t.Fatalf("replay: created=%v err=%v", created, err)
	}

	// 同 paper_id 换载荷 ⇒ paper_id_conflict；同指纹换 id ⇒ spec_hash_conflict。
	drifted := fpTestSpec("fp-pg-1")
	drifted.RegisteredBy = "someone.else"
	driftedHash, _ := drifted.ComputeSpecHash()
	drifted.SpecHash = driftedHash
	if _, err := fps.SaveSpec(ctx, drifted); !errors.Is(err, forwardpaper.ErrPaperIDConflict) {
		t.Fatalf("同 id 换载荷应 paper_id_conflict，得到 %v", err)
	}
	forged := fpTestSpec("fp-pg-2")
	forged.SpecHash = hash
	if _, err := fps.SaveSpec(ctx, forged); !errors.Is(err, forwardpaper.ErrSpecHashConflict) {
		t.Fatalf("同指纹换 id 应 spec_hash_conflict，得到 %v", err)
	}

	// CAS 迁移 + 竞争失败。
	if err := fps.SetState(ctx, "fp-pg-1", forwardpaper.StateRegistered, forwardpaper.StateRunning, "started by alice"); err != nil {
		t.Fatalf("start: %v", err)
	}
	if err := fps.SetState(ctx, "fp-pg-1", forwardpaper.StateRegistered, forwardpaper.StateRunning, "再次 start"); !errors.Is(err, forwardpaper.ErrInvalidTransition) {
		t.Fatalf("竞争 start 应 invalid_transition，得到 %v", err)
	}

	// 日行幂等 upsert：同日写两次读回同一行（不覆盖、不追加）。
	var rec forwardpaper.RunRecord
	rec.PaperID = "fp-pg-1"
	rec.TradingDay = "2026-12-08"
	rec.State = forwardpaper.StateRunning
	rec.RunID = "core-run-1"
	rec.DecisionID = "d1"
	rec.Filled = 3
	rec.Metrics = map[string]float64{"max_drawdown": 0.03, "data_gap_days": 0}
	if _, created, err := fps.SaveRun(ctx, rec); err != nil || !created {
		t.Fatalf("SaveRun: created=%v err=%v", created, err)
	}
	back, created, err := fps.SaveRun(ctx, rec)
	if err != nil || created {
		t.Fatalf("SaveRun replay: created=%v err=%v", created, err)
	}
	if back.Filled != 3 || back.RunID != "core-run-1" || back.Metrics["max_drawdown"] != 0.03 {
		t.Fatalf("读回失真：%+v", back)
	}
	rows, err := fps.ListRuns(ctx, "fp-pg-1")
	if err != nil || len(rows) != 1 {
		t.Fatalf("同日不得追加：rows=%d err=%v", len(rows), err)
	}

	// ListSpecsByDefinition（晋级门禁读口）+ 状态读回。
	srows, err := fps.ListSpecsByDefinition(ctx, strings.Repeat("7", 64))
	if err != nil || len(srows) != 1 {
		t.Fatalf("ListSpecsByDefinition: rows=%d err=%v", len(srows), err)
	}
	if srows[0].State != forwardpaper.StateRunning || srows[0].Reason != "started by alice" {
		t.Fatalf("状态读回失真：state=%s reason=%q", srows[0].State, srows[0].Reason)
	}
	if srows[0].Spec.StopConditions[1].Note != "缺口五日" {
		t.Fatalf("stop_conditions 往返失真：%+v", srows[0].Spec.StopConditions)
	}
}
