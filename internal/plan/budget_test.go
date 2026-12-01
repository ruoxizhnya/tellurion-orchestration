package plan_test

// I-V24.P6 的判据：预算硬闸 + 结果复用（E-V24-2 的 orch 腿）。
//
// 三条必须钉住的事（对应 docs/TASKS.md 的 `ORCH-V2-P1D-GRID-BUDGET`）：
//   - 超预算**整单不排**（返回零计划，不是「排完再报」）；
//   - 复用只减 `Required`，不改计划身份（plan_hash 与有无缓存无关）；
//   - 冲突与口径差异都要出现在判决里（冲突不复用，差异只提示）。

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"tellurion-orchestration/internal/plan"
	"tellurion-orchestration/internal/queue"
)

// fakeReuse 是按下发的 lookups 回答的复用门；未登记的请求身份一律「没跑过」。
type fakeReuse struct {
	lookups map[string]queue.ReuseLookup
	err     error
}

func (f *fakeReuse) FindReuse(_ context.Context, identity queue.EvaluationIdentity) (queue.ReuseLookup, error) {
	if f.err != nil {
		return queue.ReuseLookup{}, f.err
	}
	return f.lookups[identity.RequestHash], nil
}

func gridRequest() plan.BatchRequest {
	return plan.BatchRequest{
		BaseRunSpec: json.RawMessage(batchBase),
		Grid: map[string][]json.RawMessage{
			"lookback": {json.RawMessage(`10`), json.RawMessage(`20`)},
		},
	}
}

func gridCaliber() plan.EvaluationCaliber {
	return plan.EvaluationCaliber{DatasetSnapshotHash: "ds-1", EngineVersion: "engine-1"}
}

// childHashes 返回网格展开后每条子 run 的请求身份（与 PlanGrid 用的同一个函数）。
func childHashes(t *testing.T, req plan.BatchRequest) []string {
	t.Helper()
	pp, err := plan.BuildBatchPlan(req)
	if err != nil {
		t.Fatalf("BuildBatchPlan: %v", err)
	}
	out := make([]string, 0, len(pp.Children))
	for _, child := range pp.Children {
		hash, err := queue.RequestHash(child.Request)
		if err != nil {
			t.Fatalf("RequestHash: %v", err)
		}
		out = append(out, hash)
	}
	return out
}

func evidenceFor(identity queue.EvaluationIdentity, source string) queue.ReuseEvidence {
	return queue.ReuseEvidence{
		Identity:   identity,
		RunID:      source,
		ResultURI:  "s3://results/" + source,
		ResultHash: "artifact-hash-" + source,
	}
}

func TestPlateauBudget(t *testing.T) {
	t.Run("超预算整单不排", func(t *testing.T) {
		req := gridRequest()
		grid, err := plan.PlanGrid(context.Background(), plan.GridPlanRequest{
			Batch:  req,
			Budget: plan.SearchBudget{MaxEvaluations: 1},
		}, nil)
		if !errors.Is(err, plan.ErrBudgetExceeded) {
			t.Fatalf("PlanGrid error = %v, want ErrBudgetExceeded", err)
		}
		if grid.Plan.Units != 0 || len(grid.Plan.Children) != 0 {
			t.Fatalf("rejected plan must carry no children, got units=%d children=%d", grid.Plan.Units, len(grid.Plan.Children))
		}
		var exceeded *plan.BudgetExceededError
		if !errors.As(err, &exceeded) {
			t.Fatalf("error %T is not *plan.BudgetExceededError", err)
		}
		if exceeded.Report.Required != 2 || exceeded.Report.Budget != 1 || exceeded.Report.Planned != 2 {
			t.Fatalf("report = %+v, want planned=2 required=2 budget=1", exceeded.Report)
		}
	})

	t.Run("未声明预算拒绝", func(t *testing.T) {
		_, err := plan.PlanGrid(context.Background(), plan.GridPlanRequest{Batch: gridRequest()}, nil)
		if !errors.Is(err, plan.ErrInvalidRequest) {
			t.Fatalf("PlanGrid error = %v, want ErrInvalidRequest", err)
		}
	})

	t.Run("命中既有结论把 required 压到预算内", func(t *testing.T) {
		req := gridRequest()
		hashes := childHashes(t, req)
		index := &fakeReuse{lookups: map[string]queue.ReuseLookup{
			hashes[0]: {Evidence: ptrEvidence(evidenceFor(gridCaliber().IdentityOf(hashes[0]), "run-old"))},
		}}
		grid, err := plan.PlanGrid(context.Background(), plan.GridPlanRequest{
			Batch:   req,
			Budget:  plan.SearchBudget{MaxEvaluations: 1},
			Caliber: gridCaliber(),
		}, index)
		if err != nil {
			t.Fatalf("PlanGrid: %v", err)
		}
		if grid.Report.Reused != 1 || grid.Report.Required != 1 {
			t.Fatalf("report = %+v, want reused=1 required=1", grid.Report)
		}
		if len(grid.Reused) != 1 || grid.Reused[0].Evidence.RunID != "run-old" {
			t.Fatalf("reused = %+v, want one run-old entry", grid.Reused)
		}
		// 计划仍然完整：命中不删子 run（否则同一请求重放的 plan_hash 会漂）。
		if grid.Plan.Units != 2 || len(grid.Plan.Children) != 2 {
			t.Fatalf("plan must stay whole, got units=%d children=%d", grid.Plan.Units, len(grid.Plan.Children))
		}
	})

	t.Run("计划身份不随命中变化", func(t *testing.T) {
		req := gridRequest()
		hashes := childHashes(t, req)
		cold, err := plan.PlanGrid(context.Background(), plan.GridPlanRequest{
			Batch: req, Budget: plan.SearchBudget{MaxEvaluations: 2}, Caliber: gridCaliber(),
		}, &fakeReuse{})
		if err != nil {
			t.Fatalf("cold PlanGrid: %v", err)
		}
		warm, err := plan.PlanGrid(context.Background(), plan.GridPlanRequest{
			Batch: req, Budget: plan.SearchBudget{MaxEvaluations: 2}, Caliber: gridCaliber(),
		}, &fakeReuse{lookups: map[string]queue.ReuseLookup{
			hashes[1]: {Evidence: ptrEvidence(evidenceFor(gridCaliber().IdentityOf(hashes[1]), "run-warm"))},
		}})
		if err != nil {
			t.Fatalf("warm PlanGrid: %v", err)
		}
		coldHash, err := cold.Plan.Hash()
		if err != nil {
			t.Fatalf("cold hash: %v", err)
		}
		warmHash, err := warm.Plan.Hash()
		if err != nil {
			t.Fatalf("warm hash: %v", err)
		}
		if coldHash != warmHash {
			t.Fatalf("plan hash drifts with cache state: cold=%s warm=%s", coldHash, warmHash)
		}
		if warm.Report.Reused != 1 {
			t.Fatalf("warm report = %+v, want reused=1", warm.Report)
		}
	})

	t.Run("同身份多指纹不复用但留判决", func(t *testing.T) {
		req := gridRequest()
		hashes := childHashes(t, req)
		identity := gridCaliber().IdentityOf(hashes[0])
		conflict := queue.ReuseConflict{Identity: identity, Sources: []queue.ReuseSource{
			{RunID: "run-a", ResultHash: "hash-a"},
			{RunID: "run-b", ResultHash: "hash-b"},
		}}
		grid, err := plan.PlanGrid(context.Background(), plan.GridPlanRequest{
			Batch:   req,
			Budget:  plan.SearchBudget{MaxEvaluations: 2},
			Caliber: gridCaliber(),
		}, &fakeReuse{lookups: map[string]queue.ReuseLookup{hashes[0]: {Conflict: &conflict}}})
		if err != nil {
			t.Fatalf("PlanGrid: %v", err)
		}
		if grid.Report.Reused != 0 || grid.Report.Conflicted != 1 || grid.Report.Required != 2 {
			t.Fatalf("report = %+v, want reused=0 conflicted=1 required=2", grid.Report)
		}
		if len(grid.Conflicts) != 1 || len(grid.Conflicts[0].Conflict.Sources) != 2 {
			t.Fatalf("conflicts = %+v, want one record with both sources", grid.Conflicts)
		}
	})

	t.Run("口径差异进判决", func(t *testing.T) {
		req := gridRequest()
		hashes := childHashes(t, req)
		mismatch := queue.CaliberMismatch{
			RunID:                 "run-other-data",
			DeclaredDatasetHash:   "ds-1",
			ActualDatasetHash:     "ds-0",
			DeclaredEngineVersion: "engine-1",
			ActualEngineVersion:   "engine-1",
		}
		grid, err := plan.PlanGrid(context.Background(), plan.GridPlanRequest{
			Batch:   req,
			Budget:  plan.SearchBudget{MaxEvaluations: 2},
			Caliber: gridCaliber(),
		}, &fakeReuse{lookups: map[string]queue.ReuseLookup{hashes[0]: {Mismatches: []queue.CaliberMismatch{mismatch}}}})
		if err != nil {
			t.Fatalf("PlanGrid: %v", err)
		}
		if len(grid.Report.Mismatches) != 1 || grid.Report.Mismatches[0].ActualDatasetHash != "ds-0" {
			t.Fatalf("mismatches = %+v, want the ds-0 difference", grid.Report.Mismatches)
		}
		if grid.Report.Reused != 0 {
			t.Fatalf("caliber mismatch must not be reused, report = %+v", grid.Report)
		}
	})

	t.Run("索引回错身份必须响亮", func(t *testing.T) {
		req := gridRequest()
		hashes := childHashes(t, req)
		wrong := gridCaliber().IdentityOf(hashes[0])
		wrong.DatasetSnapshotHash = "ds-other"
		index := &fakeReuse{lookups: map[string]queue.ReuseLookup{
			hashes[0]: {Evidence: ptrEvidence(evidenceFor(wrong, "run-x"))},
		}}
		_, err := plan.PlanGrid(context.Background(), plan.GridPlanRequest{
			Batch:   req,
			Budget:  plan.SearchBudget{MaxEvaluations: 2},
			Caliber: gridCaliber(),
		}, index)
		if err == nil || !errors.Is(err, queue.ErrInvalidInput) {
			t.Fatalf("PlanGrid error = %v, want queue.ErrInvalidInput for identity mismatch", err)
		}
	})
}

func ptrEvidence(e queue.ReuseEvidence) *queue.ReuseEvidence { return &e }
