package parents_test

// I-V24.P6 的服务腿：预算硬闸与结果复用在提交路径上的真实效果。
//
// 判据只有三条，且都必须看得见：
//   - 超预算**不落父行、不落子 run**（拒绝发生在入队之前）；
//   - 命中既有结论的子 run 入队后立刻按结论收尾，并留 `kind=reuse` 证据；
//   - 同一请求重放拿回同一个父记录（复用不改计划身份）。

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"tellurion-orchestration/internal/parents"
	"tellurion-orchestration/internal/plan"
	"tellurion-orchestration/internal/queue"
)

const gridBase = `{
	"strategy": "momentum",
	"stock_pool": ["600000.SH"],
	"start_date": "2024-01-02",
	"end_date": "2024-12-31",
	"initial_capital": 1000000,
	"kernel": "go",
	"fill_timing": "next_open",
	"seed": 42,
	"strategy_params": {"lookback": 20}
}`

func gridBatch() plan.BatchRequest {
	return plan.BatchRequest{
		BaseRunSpec: json.RawMessage(gridBase),
		Grid: map[string][]json.RawMessage{
			"strategy_params.lookback": {json.RawMessage(`10`), json.RawMessage(`20`)},
		},
	}
}

func gridFixture(t *testing.T) (*queue.Memory, *queue.MemoryArtifacts, *queue.MemoryEvidence, *queue.MemoryParents, *parents.Service) {
	t.Helper()
	runs := queue.NewMemory()
	arts := queue.NewMemoryArtifacts(runs)
	evidence := queue.NewMemoryEvidence(runs)
	store := queue.NewMemoryParents()
	svc := parents.New(store, runs, parents.Options{
		Reuse:    queue.NewMemoryReuseIndex(runs, arts),
		Evidence: evidence,
	})
	return runs, arts, evidence, store, svc
}

// seedPriorEvaluation 造一条「同一次求值已经跑过」的历史结论。
func seedPriorEvaluation(t *testing.T, runs *queue.Memory, arts *queue.MemoryArtifacts, request json.RawMessage, dataset, engine, artifactHash string) *queue.RunRecord {
	t.Helper()
	ctx := context.Background()
	job, created, err := runs.Enqueue(ctx, &queue.RunRecord{
		IdempotencyKey: "prior-" + artifactHash,
		RequestJSON:    request,
	})
	if err != nil || !created {
		t.Fatalf("enqueue prior: created=%v err=%v", created, err)
	}
	if _, err := runs.Claim(ctx, "w-0", time.Minute); err != nil {
		t.Fatalf("claim prior: %v", err)
	}
	if err := runs.Complete(ctx, job.ID, "w-0", string(queue.ResultCompleted), "s3://results/prior"); err != nil {
		t.Fatalf("complete prior: %v", err)
	}
	if _, err := arts.SaveArtifact(ctx, &queue.ArtifactRecord{
		RunID:               job.ID,
		StrategyRef:         "momentum",
		DatasetSnapshotHash: dataset,
		RiskRulesHash:       "risk-1",
		ArtifactURI:         "s3://results/prior",
		ArtifactHash:        artifactHash,
		RunSpecHash:         job.RequestHash,
		ParamsHash:          "params-1",
		Kernel:              "go",
		EngineVersion:       engine,
		FillTiming:          "next_open",
	}); err != nil {
		t.Fatalf("save prior artifact: %v", err)
	}
	return job
}

func TestSubmitGridBudgetAndReuse(t *testing.T) {
	ctx := context.Background()
	caliber := plan.EvaluationCaliber{DatasetSnapshotHash: "ds-1", EngineVersion: "engine-1"}

	t.Run("超预算不落父行也不落子 run", func(t *testing.T) {
		runs, _, _, store, svc := gridFixture(t)
		_, report, created, err := svc.SubmitGrid(ctx, "grid-over-budget", plan.GridPlanRequest{
			Batch: gridBatch(), Budget: plan.SearchBudget{MaxEvaluations: 1}, Caliber: caliber,
		})
		if !errors.Is(err, plan.ErrBudgetExceeded) {
			t.Fatalf("SubmitGrid error = %v, want ErrBudgetExceeded", err)
		}
		if created {
			t.Fatal("rejected submission must not create a parent")
		}
		if report.Required != 2 || report.Budget != 1 {
			t.Fatalf("report = %+v, want required=2 budget=1", report)
		}
		if _, err := store.GetParent(ctx, "grid-over-budget"); !errors.Is(err, queue.ErrParentNotFound) {
			t.Fatalf("GetParent error = %v, want ErrParentNotFound（拒绝必须是整单的）", err)
		}
		jobs, err := runs.List(ctx, queue.ListFilter{Status: queue.RunPending, Limit: 10})
		if err != nil {
			t.Fatalf("list: %v", err)
		}
		if len(jobs) != 0 {
			t.Fatalf("pending jobs = %d, want 0（拒绝发生在入队之前）", len(jobs))
		}
	})

	t.Run("命中既有结论的子 run 直接收尾并留证", func(t *testing.T) {
		runs, arts, evidence, _, svc := gridFixture(t)
		pp, err := plan.BuildBatchPlan(gridBatch())
		if err != nil {
			t.Fatalf("BuildBatchPlan: %v", err)
		}
		prior := seedPriorEvaluation(t, runs, arts, pp.Children[0].Request, "ds-1", "engine-1", "sha256:prior")

		parent, report, created, err := svc.SubmitGrid(ctx, "grid-hit", plan.GridPlanRequest{
			Batch: gridBatch(), Budget: plan.SearchBudget{MaxEvaluations: 2}, Caliber: caliber,
		})
		if err != nil {
			t.Fatalf("SubmitGrid: %v", err)
		}
		if !created {
			t.Fatal("first submission must create the parent")
		}
		if report.Reused != 1 || report.Required != 1 || report.Planned != 2 {
			t.Fatalf("report = %+v, want planned=2 reused=1 required=1", report)
		}

		// 命中那条子 run 必须已 completed 且指向既有结果；另一条仍在 pending。
		children, err := runs.ListChildren(ctx, parent.ID)
		if err != nil {
			t.Fatalf("ListChildren: %v", err)
		}
		if len(children) != 2 {
			t.Fatalf("children = %d, want 2", len(children))
		}
		var cached *queue.RunRecord
		for _, child := range children {
			if child.Status == queue.RunCompleted {
				cached = child
			}
		}
		if cached == nil {
			t.Fatalf("no child was completed from cache: %+v", children)
		}
		if cached.ResultURI != "s3://results/prior" || cached.Attempts != 0 || cached.WorkerID != "" {
			t.Fatalf("cached child = %+v, want reused uri and no execution trace", cached)
		}

		// 命中要留证：kind=reuse，来源指向那条历史 run。
		rows, err := evidence.ListEvidence(ctx, cached.ID)
		if err != nil {
			t.Fatalf("ListEvidence: %v", err)
		}
		var reuseRows []*queue.EvidenceRecord
		for _, row := range rows {
			if row.Kind == queue.EvidenceKindReuse {
				reuseRows = append(reuseRows, row)
			}
		}
		if len(reuseRows) != 1 {
			t.Fatalf("reuse evidence rows = %d, want 1", len(reuseRows))
		}
		var payload struct {
			SourceRunID string `json:"source_run_id"`
			ResultHash  string `json:"result_hash"`
			Identity    struct {
				RequestHash string `json:"request_hash"`
			} `json:"identity"`
		}
		if err := json.Unmarshal(reuseRows[0].Payload, &payload); err != nil {
			t.Fatalf("decode reuse evidence: %v", err)
		}
		if payload.SourceRunID != prior.ID || payload.ResultHash != "sha256:prior" {
			t.Fatalf("reuse evidence = %+v, want source %s / sha256:prior", payload, prior.ID)
		}
		if payload.Identity.RequestHash != cached.RequestHash {
			t.Fatalf("reuse evidence identity = %q, want child request hash %q", payload.Identity.RequestHash, cached.RequestHash)
		}

		// 父汇总要跟着动：复用的那一格已经 completed，另一格还 pending。
		summary, err := svc.SyncSummary(ctx, parent.ID)
		if err != nil {
			t.Fatalf("SyncSummary: %v", err)
		}
		if summary.Completed != 1 || summary.Total != 2 || summary.Total-summary.Completed-summary.Invalid-summary.Failed != 1 {
			t.Fatalf("summary = %+v, want completed=1 total=2 pending=1", summary)
		}
	})

	t.Run("同一请求重放拿回同一父记录且不重复留证", func(t *testing.T) {
		runs, arts, evidence, _, svc := gridFixture(t)
		pp, err := plan.BuildBatchPlan(gridBatch())
		if err != nil {
			t.Fatalf("BuildBatchPlan: %v", err)
		}
		seedPriorEvaluation(t, runs, arts, pp.Children[0].Request, "ds-1", "engine-1", "sha256:prior")

		first, _, _, err := svc.SubmitGrid(ctx, "grid-replay", plan.GridPlanRequest{
			Batch: gridBatch(), Budget: plan.SearchBudget{MaxEvaluations: 2}, Caliber: caliber,
		})
		if err != nil {
			t.Fatalf("first SubmitGrid: %v", err)
		}
		second, _, created, err := svc.SubmitGrid(ctx, "grid-replay", plan.GridPlanRequest{
			Batch: gridBatch(), Budget: plan.SearchBudget{MaxEvaluations: 2}, Caliber: caliber,
		})
		if err != nil {
			t.Fatalf("replay SubmitGrid: %v", err)
		}
		if created {
			t.Fatal("replay must not create a second parent")
		}
		if second.ID != first.ID || second.PlanHash != first.PlanHash {
			t.Fatalf("replay parent = %s/%s, want %s/%s", second.ID, second.PlanHash, first.ID, first.PlanHash)
		}
		children, err := runs.ListChildren(ctx, first.ID)
		if err != nil {
			t.Fatalf("ListChildren: %v", err)
		}
		if len(children) != 2 {
			t.Fatalf("children = %d, want 2（重放不许重复展开）", len(children))
		}
		for _, child := range children {
			rows, err := evidence.ListEvidence(ctx, child.ID)
			if err != nil {
				t.Fatalf("ListEvidence: %v", err)
			}
			count := 0
			for _, row := range rows {
				if row.Kind == queue.EvidenceKindReuse {
					count++
				}
			}
			if count > 1 {
				t.Fatalf("child %s has %d reuse evidence rows, want at most 1", child.ID, count)
			}
		}
	})

	t.Run("同身份多指纹不复用但留证", func(t *testing.T) {
		runs, _, evidence, _, _ := gridFixture(t)
		pp, err := plan.BuildBatchPlan(gridBatch())
		if err != nil {
			t.Fatalf("BuildBatchPlan: %v", err)
		}
		hash, err := queue.RequestHash(pp.Children[0].Request)
		if err != nil {
			t.Fatalf("RequestHash: %v", err)
		}
		conflict := &stubReuse{targetHash: hash, conflict: queue.ReuseConflict{
			Identity: caliber.IdentityOf(hash),
			Sources: []queue.ReuseSource{
				{RunID: "run-a", ResultHash: "hash-a"},
				{RunID: "run-b", ResultHash: "hash-b"},
			},
		}}
		svc := parents.New(queue.NewMemoryParents(), runs, parents.Options{Reuse: conflict, Evidence: evidence})

		parent, report, _, err := svc.SubmitGrid(ctx, "grid-conflict", plan.GridPlanRequest{
			Batch: gridBatch(), Budget: plan.SearchBudget{MaxEvaluations: 2}, Caliber: caliber,
		})
		if err != nil {
			t.Fatalf("SubmitGrid: %v", err)
		}
		if report.Conflicted != 1 || report.Reused != 0 || report.Required != 2 {
			t.Fatalf("report = %+v, want conflicted=1 reused=0 required=2", report)
		}
		children, err := runs.ListChildren(ctx, parent.ID)
		if err != nil {
			t.Fatalf("ListChildren: %v", err)
		}
		var conflicted int
		for _, child := range children {
			rows, err := evidence.ListEvidence(ctx, child.ID)
			if err != nil {
				t.Fatalf("ListEvidence: %v", err)
			}
			for _, row := range rows {
				if row.Kind != queue.EvidenceKindReuseConflict {
					continue
				}
				conflicted++
				var payload struct {
					Sources []struct {
						RunID      string `json:"source_run_id"`
						ResultHash string `json:"result_hash"`
					} `json:"sources"`
				}
				if err := json.Unmarshal(row.Payload, &payload); err != nil {
					t.Fatalf("decode conflict evidence: %v", err)
				}
				if len(payload.Sources) != 2 {
					t.Fatalf("conflict sources = %+v, want both hashes kept", payload.Sources)
				}
			}
			if child.Status != queue.RunPending {
				t.Fatalf("conflicted child %s is %s, want pending（冲突必须重算不是复用）", child.ID, child.Status)
			}
		}
		if conflicted != 1 {
			t.Fatalf("conflict evidence rows = %d, want 1", conflicted)
		}

		// 重放：计划身份不变，冲突证据按「同 kind 同载荷」跳过，不重复留痕。
		if _, _, created, err := svc.SubmitGrid(ctx, "grid-conflict", plan.GridPlanRequest{
			Batch: gridBatch(), Budget: plan.SearchBudget{MaxEvaluations: 2}, Caliber: caliber,
		}); err != nil || created {
			t.Fatalf("replay: created=%v err=%v, want idempotent replay", created, err)
		}
		var after int
		for _, child := range children {
			rows, err := evidence.ListEvidence(ctx, child.ID)
			if err != nil {
				t.Fatalf("ListEvidence: %v", err)
			}
			for _, row := range rows {
				if row.Kind == queue.EvidenceKindReuseConflict {
					after++
				}
			}
		}
		if after != 1 {
			t.Fatalf("conflict evidence rows after replay = %d, want 1", after)
		}
	})

	t.Run("队列不支持缓存收尾就整单不动", func(t *testing.T) {
		runs, arts, evidence, _, _ := gridFixture(t)
		pp, err := plan.BuildBatchPlan(gridBatch())
		if err != nil {
			t.Fatalf("BuildBatchPlan: %v", err)
		}
		seedPriorEvaluation(t, runs, arts, pp.Children[0].Request, "ds-1", "engine-1", "sha256:prior")
		// 只暴露冻结的 10 方法（没有 CompleteFromCache）：命中一旦出现就必须在入队前拒绝。
		svc := parents.New(queue.NewMemoryParents(), plainQueue{runs}, parents.Options{
			Reuse:    queue.NewMemoryReuseIndex(runs, arts),
			Evidence: evidence,
		})
		if _, _, _, err := svc.SubmitGrid(ctx, "grid-no-completer", plan.GridPlanRequest{
			Batch: gridBatch(), Budget: plan.SearchBudget{MaxEvaluations: 2}, Caliber: caliber,
		}); err == nil {
			t.Fatal("SubmitGrid must fail closed when the queue cannot complete cached runs")
		}
		pending, err := runs.List(ctx, queue.ListFilter{Status: queue.RunPending, Limit: 10})
		if err != nil {
			t.Fatalf("list: %v", err)
		}
		if len(pending) != 0 {
			t.Fatalf("pending jobs = %d, want 0（能力缺失要在入队前拒绝）", len(pending))
		}
	})

	t.Run("未声明预算不落任何行", func(t *testing.T) {
		runs, _, _, _, svc := gridFixture(t)
		_, report, created, err := svc.SubmitGrid(ctx, "grid-no-budget", plan.GridPlanRequest{
			Batch: gridBatch(), Caliber: caliber,
		})
		if !errors.Is(err, plan.ErrInvalidRequest) {
			t.Fatalf("SubmitGrid error = %v, want ErrInvalidRequest", err)
		}
		if created || report.Planned != 0 || report.Required != 0 || report.Budget != 0 {
			t.Fatalf("created=%v report=%+v, want no side effects", created, report)
		}
		pending, err := runs.List(ctx, queue.ListFilter{Status: queue.RunPending, Limit: 10})
		if err != nil {
			t.Fatalf("list: %v", err)
		}
		if len(pending) != 0 {
			t.Fatalf("pending jobs = %d, want 0", len(pending))
		}
	})

	t.Run("证据门读失败要响亮", func(t *testing.T) {
		runs, arts, evidence, _, _ := gridFixture(t)
		pp, err := plan.BuildBatchPlan(gridBatch())
		if err != nil {
			t.Fatalf("BuildBatchPlan: %v", err)
		}
		seedPriorEvaluation(t, runs, arts, pp.Children[0].Request, "ds-1", "engine-1", "sha256:prior")
		svc := parents.New(queue.NewMemoryParents(), runs, parents.Options{
			Reuse:    queue.NewMemoryReuseIndex(runs, arts),
			Evidence: failingEvidence{EvidenceStore: evidence},
		})
		if _, _, _, err := svc.SubmitGrid(ctx, "grid-evidence-boom", plan.GridPlanRequest{
			Batch: gridBatch(), Budget: plan.SearchBudget{MaxEvaluations: 2}, Caliber: caliber,
		}); err == nil {
			t.Fatal("SubmitGrid must surface evidence failures（命中不能只收尾不留证）")
		}
	})

	t.Run("缓存收尾失败要响亮", func(t *testing.T) {
		runs, arts, evidence, _, _ := gridFixture(t)
		pp, err := plan.BuildBatchPlan(gridBatch())
		if err != nil {
			t.Fatalf("BuildBatchPlan: %v", err)
		}
		seedPriorEvaluation(t, runs, arts, pp.Children[0].Request, "ds-1", "engine-1", "sha256:prior")
		svc := parents.New(queue.NewMemoryParents(), brokenCompleter{JobQueue: runs, CacheCompleter: runs}, parents.Options{
			Reuse:    queue.NewMemoryReuseIndex(runs, arts),
			Evidence: evidence,
		})
		if _, _, _, err := svc.SubmitGrid(ctx, "grid-completion-boom", plan.GridPlanRequest{
			Batch: gridBatch(), Budget: plan.SearchBudget{MaxEvaluations: 2}, Caliber: caliber,
		}); err == nil {
			t.Fatal("SubmitGrid must surface cache-completion failures")
		}
	})

	t.Run("证据写失败要响亮", func(t *testing.T) {
		runs, arts, evidence, _, _ := gridFixture(t)
		pp, err := plan.BuildBatchPlan(gridBatch())
		if err != nil {
			t.Fatalf("BuildBatchPlan: %v", err)
		}
		seedPriorEvaluation(t, runs, arts, pp.Children[0].Request, "ds-1", "engine-1", "sha256:prior")
		svc := parents.New(queue.NewMemoryParents(), runs, parents.Options{
			Reuse:    queue.NewMemoryReuseIndex(runs, arts),
			Evidence: failingSaveEvidence{EvidenceStore: evidence},
		})
		if _, _, _, err := svc.SubmitGrid(ctx, "grid-save-boom", plan.GridPlanRequest{
			Batch: gridBatch(), Budget: plan.SearchBudget{MaxEvaluations: 2}, Caliber: caliber,
		}); err == nil {
			t.Fatal("SubmitGrid must surface evidence write failures")
		}
	})

	t.Run("父表写入与汇总失败都要响亮", func(t *testing.T) {
		runs, _, evidence, _, _ := gridFixture(t)
		svc := parents.New(brokenParentStore{ParentStore: queue.NewMemoryParents()}, runs, parents.Options{Evidence: evidence})
		if _, _, _, err := svc.SubmitGrid(ctx, "grid-store-boom", plan.GridPlanRequest{
			Batch: gridBatch(), Budget: plan.SearchBudget{MaxEvaluations: 2}, Caliber: caliber,
		}); err == nil {
			t.Fatal("SubmitGrid must surface parent store failures")
		}
	})
}

// plainQueue 只实现冻结的 JobQueue，不带任何可选能力（探「能力缺失时 fail-closed」）。
type plainQueue struct{ queue.JobQueue }

// failingEvidence 让证据读面失败（探「命中不能只收尾不留证」）。
type failingEvidence struct{ queue.EvidenceStore }

func (f failingEvidence) ListEvidence(context.Context, string) ([]*queue.EvidenceRecord, error) {
	return nil, errors.New("evidence store unavailable")
}

// brokenCompleter 让缓存收尾失败（探「收不了尾不许静默」）。
type brokenCompleter struct {
	queue.JobQueue
	queue.CacheCompleter
}

func (brokenCompleter) CompleteFromCache(context.Context, string, queue.ReuseEvidence) (bool, error) {
	return false, errors.New("complete from cache unavailable")
}

// failingSaveEvidence 让证据写面失败（探「收尾了但留不下证」）。
type failingSaveEvidence struct{ queue.EvidenceStore }

func (f failingSaveEvidence) SaveEvidence(context.Context, *queue.EvidenceRecord) (*queue.EvidenceRecord, error) {
	return nil, errors.New("evidence store read-only")
}

// brokenParentStore 让父表写入失败（探「父行落不下来就别往下走」）。
type brokenParentStore struct{ queue.ParentStore }

func (b brokenParentStore) EnqueueParent(context.Context, *queue.ParentRecord) (*queue.ParentRecord, bool, error) {
	return nil, false, errors.New("parent store unavailable")
}

// stubReuse 是按下发判决回答的复用门（只对目标请求身份给结论）。
type stubReuse struct {
	targetHash string
	conflict   queue.ReuseConflict
}

func (s *stubReuse) FindReuse(_ context.Context, identity queue.EvaluationIdentity) (queue.ReuseLookup, error) {
	lookup := queue.ReuseLookup{}
	if len(s.conflict.Sources) > 0 && identity.RequestHash == s.targetHash {
		lookup.Conflict = &s.conflict
	}
	return lookup, nil
}
