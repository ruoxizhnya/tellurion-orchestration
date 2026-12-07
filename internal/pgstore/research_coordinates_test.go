package pgstore_test

// 旧读面 registration 判定的真库腿：`TrialsByCoordinates` 的坐标查询。
//
// 钉住三条：父作业轴 / run 轴都能命中；未知坐标回空（不是错误）；空切片不做全表扫。

import (
	"context"
	"strings"
	"testing"
	"time"

	"tellurion-orchestration/internal/research"
)

func TestPGResearchTrialsByCoordinates(t *testing.T) {
	ctx := context.Background()
	rs := newStore(t).Research()

	appendTrial := func(trialID string, runID, parentJobID string) {
		t.Helper()
		if _, err := rs.AppendTrial(ctx, research.Trial{
			ProtocolHash:    strings.Repeat("a", 64),
			ProtocolID:      "pg-protocol-coord",
			ProtocolVersion: research.V1,
			TrialID:         trialID,
			Attempt:         1,
			ParentJobID:     parentJobID,
			RunID:           runID,
			Status:          research.TrialStatusSubmitted,
			CreatedAt:       time.Now().UTC(),
		}); err != nil {
			t.Fatalf("append %s: %v", trialID, err)
		}
	}
	appendTrial("t-parent", "", "parent-coord")
	appendTrial("t-run", "run-coord", "")
	appendTrial("t-other", "", "parent-other")

	got, err := rs.TrialsByCoordinates(ctx, []string{"run-coord"}, []string{"parent-coord"})
	if err != nil {
		t.Fatalf("TrialsByCoordinates: %v", err)
	}
	ids := make(map[string]bool, len(got))
	for _, row := range got {
		ids[row.TrialID] = true
	}
	if len(got) != 2 || !ids["t-parent"] || !ids["t-run"] {
		t.Fatalf("rows = %+v, want t-parent + t-run", got)
	}
	if ids["t-other"] {
		t.Fatalf("不相关坐标被命中：%+v", got)
	}

	// 未知坐标 ⇒ 空（不是错误）：旧读面据此把对象判成 legacy。
	empty, err := rs.TrialsByCoordinates(ctx, []string{"nope-run"}, []string{"nope-parent"})
	if err != nil || len(empty) != 0 {
		t.Fatalf("unknown coordinates = %+v / %v, want empty / nil", empty, err)
	}

	// 空切片 ⇒ 空（`= ANY('{}')` 恒假，不做全表扫）。
	none, err := rs.TrialsByCoordinates(ctx, nil, nil)
	if err != nil || len(none) != 0 {
		t.Fatalf("empty coordinates = %+v / %v, want empty / nil", none, err)
	}
}
