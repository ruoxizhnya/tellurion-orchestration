package pgstore_test

// 结果复用的 PG 腿（I-V24.P6）：`run_artifacts` × `backtest_jobs` 联表查既有结论，
// 以及「缓存命中收尾」。与 internal/queue/reuse_test.go 同一批语义：
//   - 只认已落定结论、只认有指针与指纹的留痕；
//   - 同身份多指纹 ⇒ ErrReuseConflict 且**全部**来源带回去；
//   - 同请求不同口径 ⇒ 差异提示（不复用）；
//   - 收尾只接受从未被领取的 pending 行，重放同载荷幂等。
//
// 无库即 skip（CI 无库时的预期状态）；收工结论必须带真库输出。

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"tellurion-orchestration/internal/pgstore"
	"tellurion-orchestration/internal/queue"
)

// pgCompletedRun 造一条「已跑完 + 有留痕」的历史 run，返回 run 行。
//
// request 显式给：同一批用例既要造「同请求身份」的多条结论，也要造「同请求、
// 不同口径」的对照，两者不能靠同一个常量隐式决定。
func pgCompletedRun(t *testing.T, ctx context.Context, store *pgstore.Store, key, request, artifactHash, dataset, engine string) *queue.RunRecord {
	t.Helper()
	job, _, err := store.Queue(nil, pgstore.Options{}).Enqueue(ctx, &queue.RunRecord{
		IdempotencyKey: key,
		RequestJSON:    json.RawMessage(request),
	})
	if err != nil {
		t.Fatalf("enqueue %s: %v", key, err)
	}
	if _, err := store.Queue(nil, pgstore.Options{}).Claim(ctx, "w-reuse", time.Minute); err != nil {
		t.Fatalf("claim %s: %v", key, err)
	}
	if err := store.Queue(nil, pgstore.Options{}).Complete(ctx, job.ID, "w-reuse", string(queue.ResultCompleted), "s3://results/"+key); err != nil {
		t.Fatalf("complete %s: %v", key, err)
	}
	if _, err := store.Artifacts().SaveArtifact(ctx, &queue.ArtifactRecord{
		RunID:               job.ID,
		StrategyRef:         "momentum",
		DatasetSnapshotHash: dataset,
		RiskRulesHash:       "risk-1",
		ArtifactURI:         "s3://results/" + key,
		ArtifactHash:        artifactHash,
		RunSpecHash:         job.RequestHash,
		ParamsHash:          "params-1",
		Kernel:              "go",
		EngineVersion:       engine,
		FillTiming:          "next_open",
	}); err != nil {
		t.Fatalf("save artifact %s: %v", key, err)
	}
	return job
}

func TestPGReuseIndex(t *testing.T) {
	store := newStore(t)
	ctx := t.Context()
	index := store.ReuseIndex()

	first := pgCompletedRun(t, ctx, store, "reuse-a", `{"kernel":"go","strategy":"momentum"}`, "sha256:aaa", "ds-1", "engine-1")
	identity := queue.EvaluationIdentity{
		RequestHash:         first.RequestHash,
		DatasetSnapshotHash: "ds-1",
		EngineVersion:       "engine-1",
	}

	t.Run("同身份同指纹可复用", func(t *testing.T) {
		lookup, err := index.FindReuse(ctx, identity)
		if err != nil {
			t.Fatalf("FindReuse: %v", err)
		}
		if lookup.Evidence == nil || lookup.Evidence.RunID != first.ID || lookup.Evidence.ResultHash != "sha256:aaa" {
			t.Fatalf("lookup = %+v, want evidence for %s", lookup, first.ID)
		}
	})

	t.Run("同身份多指纹判冲突并带全部来源", func(t *testing.T) {
		second := pgCompletedRun(t, ctx, store, "reuse-b", `{"kernel":"go","strategy":"momentum"}`, "sha256:bbb", "ds-1", "engine-1")
		lookup, err := index.FindReuse(ctx, identity)
		if err != nil {
			t.Fatalf("FindReuse: %v", err)
		}
		if lookup.Evidence != nil {
			t.Fatalf("evidence = %+v, want nil on conflict", lookup.Evidence)
		}
		if lookup.Conflict == nil || len(lookup.Conflict.Sources) != 2 {
			t.Fatalf("conflict = %+v, want both sources", lookup.Conflict)
		}
		got := map[string]string{}
		for _, src := range lookup.Conflict.Sources {
			got[src.RunID] = src.ResultHash
		}
		if got[first.ID] != "sha256:aaa" || got[second.ID] != "sha256:bbb" {
			t.Fatalf("conflict sources = %+v, want both hashes kept", lookup.Conflict.Sources)
		}
	})

	t.Run("同请求不同口径只回报差异", func(t *testing.T) {
		off := pgCompletedRun(t, ctx, store, "reuse-c", `{"kernel":"go","strategy":"meanrev"}`, "sha256:ccc", "ds-0", "engine-0")
		// 同请求身份（off 自己）在声明口径 ds-1/engine-1 下没有结论 ⇒ 只有差异提示。
		lookup, err := index.FindReuse(ctx, queue.EvaluationIdentity{
			RequestHash: off.RequestHash, DatasetSnapshotHash: "ds-1", EngineVersion: "engine-1",
		})
		if err != nil {
			t.Fatalf("FindReuse: %v", err)
		}
		if lookup.Evidence != nil || lookup.Conflict != nil {
			t.Fatalf("lookup = %+v, want neither evidence nor conflict", lookup)
		}
		if len(lookup.Mismatches) != 1 || lookup.Mismatches[0].ActualDatasetHash != "ds-0" {
			t.Fatalf("mismatches = %+v, want the ds-0 difference", lookup.Mismatches)
		}
	})

	t.Run("身份不完整拒绝", func(t *testing.T) {
		if _, err := index.FindReuse(ctx, queue.EvaluationIdentity{RequestHash: first.RequestHash}); !errors.Is(err, queue.ErrInvalidInput) {
			t.Fatalf("error = %v, want ErrInvalidInput", err)
		}
	})
}

func TestPGCompleteFromCache(t *testing.T) {
	store := newStore(t)
	ctx := t.Context()
	src := pgCompletedRun(t, ctx, store, "cache-src", `{"kernel":"go","strategy":"momentum"}`, "sha256:aaa", "ds-1", "engine-1")

	job, _, err := store.Queue(nil, pgstore.Options{}).Enqueue(ctx, &queue.RunRecord{
		IdempotencyKey: "cache-dst",
		RequestJSON:    json.RawMessage(`{"kernel":"go","strategy":"momentum"}`),
	})
	if err != nil {
		t.Fatalf("enqueue dst: %v", err)
	}
	reuse := queue.ReuseEvidence{
		Identity:   queue.EvaluationIdentity{RequestHash: job.RequestHash, DatasetSnapshotHash: "ds-1", EngineVersion: "engine-1"},
		RunID:      src.ID,
		ResultURI:  "s3://results/cache-src",
		ResultHash: "sha256:aaa",
	}
	applied, err := store.Queue(nil, pgstore.Options{}).CompleteFromCache(ctx, job.ID, reuse)
	if err != nil || !applied {
		t.Fatalf("CompleteFromCache: applied=%v err=%v", applied, err)
	}
	row, err := store.Queue(nil, pgstore.Options{}).Get(ctx, job.ID)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if row.Status != queue.RunCompleted || row.ResultStatus != queue.ResultCompleted || row.ResultURI != reuse.ResultURI {
		t.Fatalf("row = %+v, want completed with reused uri", row)
	}
	if row.Attempts != 0 || row.WorkerID != "" || !row.StartedAt.IsZero() {
		t.Fatalf("cached row looks executed: attempts=%d worker=%q started=%v", row.Attempts, row.WorkerID, row.StartedAt)
	}

	// 重放同载荷：幂等空操作。
	applied, err = store.Queue(nil, pgstore.Options{}).CompleteFromCache(ctx, job.ID, reuse)
	if err != nil || applied {
		t.Fatalf("replay: applied=%v err=%v, want false/nil", applied, err)
	}

	// 换载荷：不许把两次结论并成一次。
	other := reuse
	other.ResultURI = "s3://results/other"
	if _, err := store.Queue(nil, pgstore.Options{}).CompleteFromCache(ctx, job.ID, other); !errors.Is(err, queue.ErrInvalidTransition) {
		t.Fatalf("different payload error = %v, want ErrInvalidTransition", err)
	}

	// 已被领取的行：拒绝（缓存命中不能覆盖一次在飞的执行）。
	claimed, _, err := store.Queue(nil, pgstore.Options{}).Enqueue(ctx, &queue.RunRecord{
		IdempotencyKey: "cache-claimed",
		RequestJSON:    json.RawMessage(`{"kernel":"go","strategy":"momentum"}`),
	})
	if err != nil {
		t.Fatalf("enqueue claimed: %v", err)
	}
	if _, err := store.Queue(nil, pgstore.Options{}).Claim(ctx, "w-claim", time.Minute); err != nil {
		t.Fatalf("claim: %v", err)
	}
	if _, err := store.Queue(nil, pgstore.Options{}).CompleteFromCache(ctx, claimed.ID, reuse); !errors.Is(err, queue.ErrInvalidTransition) {
		t.Fatalf("claimed row error = %v, want ErrInvalidTransition", err)
	}
}

// TestPGEvidence_AcceptsReuseKinds 顺带钉住 DDL 的 kind 词表（迁移只前滚，
// 词表在 CREATE TABLE 里还留着旧三项——靠追加的约束替换生效）。
func TestPGEvidence_AcceptsReuseKinds(t *testing.T) {
	store := newStore(t)
	ctx := t.Context()
	runID := pgEvidenceRun(t, ctx, store, "k-reuse-kinds")

	payloads := []struct {
		kind    queue.EvidenceKind
		payload json.RawMessage
	}{
		{queue.EvidenceKindReuse, json.RawMessage(`{"identity":{"request_hash":"h","dataset_snapshot_hash":"d","engine_version":"e"},"source_run_id":"src","result_hash":"sha256:aaa"}`)},
		{queue.EvidenceKindReuseConflict, json.RawMessage(`{"identity":{"request_hash":"h","dataset_snapshot_hash":"d","engine_version":"e"},"sources":[{"source_run_id":"a","result_hash":"sha256:aaa"},{"source_run_id":"b","result_hash":"sha256:bbb"}]}`)},
	}
	for _, p := range payloads {
		if _, err := store.Evidence().SaveEvidence(ctx, &queue.EvidenceRecord{Kind: p.kind, RunID: runID, Payload: p.payload}); err != nil {
			t.Fatalf("save %s: %v", p.kind, err)
		}
	}
	rows, err := store.Evidence().ListEvidence(ctx, runID)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(rows) != len(payloads) {
		t.Fatalf("rows = %d, want %d", len(rows), len(payloads))
	}
}
