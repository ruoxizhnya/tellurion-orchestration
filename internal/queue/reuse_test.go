package queue

// I-V24.P6 的队列腿：结果复用查询（MemoryReuseIndex）、缓存命中收尾
// （CacheCompleter）与三类新证据（reuse / reuse_conflict / shadow）的入参校验。
//
// PG 腿跑同一批语义（internal/pgstore 的真库用例），这里钉的是「内存实现不许
// 比 PG 松」——尤其两条：同身份多指纹必须判冲突、缓存收尾只接受从未被领取的行。

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"
)

func seedCompletedRun(t *testing.T, m *Memory, arts *MemoryArtifacts, key, artifactHash, dataset, engine string) *RunRecord {
	t.Helper()
	ctx := context.Background()
	job, created, err := m.Enqueue(ctx, &RunRecord{
		IdempotencyKey: key,
		RequestJSON:    json.RawMessage(`{"strategy":"momentum","seed":42}`),
	})
	if err != nil || !created {
		t.Fatalf("enqueue %s: created=%v err=%v", key, created, err)
	}
	if _, err := m.Claim(ctx, "w-1", time.Minute); err != nil {
		t.Fatalf("claim %s: %v", key, err)
	}
	if err := m.Complete(ctx, job.ID, "w-1", string(ResultCompleted), "s3://results/"+key); err != nil {
		t.Fatalf("complete %s: %v", key, err)
	}
	if _, err := arts.SaveArtifact(ctx, &ArtifactRecord{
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
	row, err := m.Get(ctx, job.ID)
	if err != nil {
		t.Fatalf("get %s: %v", key, err)
	}
	return row
}

func TestReuseIndexMemory(t *testing.T) {
	ctx := context.Background()

	t.Run("同身份同指纹可复用", func(t *testing.T) {
		m := NewMemory()
		arts := NewMemoryArtifacts(m)
		row := seedCompletedRun(t, m, arts, "hit-1", "sha256:aaa", "ds-1", "engine-1")

		lookup, err := NewMemoryReuseIndex(m, arts).FindReuse(ctx, EvaluationIdentity{
			RequestHash: row.RequestHash, DatasetSnapshotHash: "ds-1", EngineVersion: "engine-1",
		})
		if err != nil {
			t.Fatalf("FindReuse: %v", err)
		}
		if lookup.Evidence == nil {
			t.Fatalf("lookup = %+v, want evidence", lookup)
		}
		if lookup.Evidence.RunID != row.ID || lookup.Evidence.ResultHash != "sha256:aaa" {
			t.Fatalf("evidence = %+v, want run %s / sha256:aaa", lookup.Evidence, row.ID)
		}
		if lookup.Evidence.ResultURI != "s3://results/hit-1" {
			t.Fatalf("evidence uri = %q", lookup.Evidence.ResultURI)
		}
	})

	t.Run("同身份多指纹判冲突并带全部来源", func(t *testing.T) {
		m := NewMemory()
		arts := NewMemoryArtifacts(m)
		first := seedCompletedRun(t, m, arts, "conflict-1", "sha256:aaa", "ds-1", "engine-1")
		second := seedCompletedRun(t, m, arts, "conflict-2", "sha256:bbb", "ds-1", "engine-1")

		lookup, err := NewMemoryReuseIndex(m, arts).FindReuse(ctx, EvaluationIdentity{
			RequestHash: first.RequestHash, DatasetSnapshotHash: "ds-1", EngineVersion: "engine-1",
		})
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
		for _, s := range lookup.Conflict.Sources {
			got[s.RunID] = s.ResultHash
		}
		if got[first.ID] != "sha256:aaa" || got[second.ID] != "sha256:bbb" {
			t.Fatalf("conflict sources = %+v, want both hashes kept", lookup.Conflict.Sources)
		}
	})

	t.Run("同请求不同口径只回报差异", func(t *testing.T) {
		m := NewMemory()
		arts := NewMemoryArtifacts(m)
		row := seedCompletedRun(t, m, arts, "caliber-1", "sha256:aaa", "ds-0", "engine-0")

		lookup, err := NewMemoryReuseIndex(m, arts).FindReuse(ctx, EvaluationIdentity{
			RequestHash: row.RequestHash, DatasetSnapshotHash: "ds-1", EngineVersion: "engine-1",
		})
		if err != nil {
			t.Fatalf("FindReuse: %v", err)
		}
		if lookup.Evidence != nil || lookup.Conflict != nil {
			t.Fatalf("lookup = %+v, want neither evidence nor conflict", lookup)
		}
		if len(lookup.Mismatches) != 1 {
			t.Fatalf("mismatches = %+v, want one", lookup.Mismatches)
		}
		got := lookup.Mismatches[0]
		if got.ActualDatasetHash != "ds-0" || got.DeclaredDatasetHash != "ds-1" || got.ActualEngineVersion != "engine-0" {
			t.Fatalf("mismatch = %+v, want declared ds-1/engine-1 vs actual ds-0/engine-0", got)
		}
	})

	t.Run("未落定结论与缺指纹都不可复用", func(t *testing.T) {
		m := NewMemory()
		arts := NewMemoryArtifacts(m)
		// 已落定但留痕缺指纹：无从证明同值，按 miss 处理（留痕本身不可覆盖，
		// 只能在第一次写的时候就没有指纹）。
		noHash, _, err := m.Enqueue(ctx, &RunRecord{
			IdempotencyKey: "no-hash-1",
			RequestJSON:    json.RawMessage(`{"strategy":"momentum","seed":42}`),
		})
		if err != nil {
			t.Fatalf("enqueue no-hash: %v", err)
		}
		if _, err := m.Claim(ctx, "w-1", time.Minute); err != nil {
			t.Fatalf("claim no-hash: %v", err)
		}
		if err := m.Complete(ctx, noHash.ID, "w-1", string(ResultCompleted), "s3://results/no-hash-1"); err != nil {
			t.Fatalf("complete no-hash: %v", err)
		}
		if _, err := arts.SaveArtifact(ctx, &ArtifactRecord{
			RunID: noHash.ID, StrategyRef: "momentum", DatasetSnapshotHash: "ds-1",
			RiskRulesHash: "risk-1", RunSpecHash: noHash.RequestHash, ParamsHash: "params-1",
			Kernel: "go", EngineVersion: "engine-1", FillTiming: "next_open",
		}); err != nil {
			t.Fatalf("save artifact without hash: %v", err)
		}
		lookup, err := NewMemoryReuseIndex(m, arts).FindReuse(ctx, EvaluationIdentity{
			RequestHash: noHash.RequestHash, DatasetSnapshotHash: "ds-1", EngineVersion: "engine-1",
		})
		if err != nil {
			t.Fatalf("FindReuse: %v", err)
		}
		if lookup.Evidence != nil || lookup.Conflict != nil {
			t.Fatalf("lookup = %+v, want miss for artifact without fingerprint", lookup)
		}

		// 有指纹但没落定（还在 pending）：同样不可复用。
		pending, _, err := m.Enqueue(ctx, &RunRecord{
			IdempotencyKey: "pending-reuse-1",
			RequestJSON:    json.RawMessage(`{"strategy":"momentum","seed":42}`),
		})
		if err != nil {
			t.Fatalf("enqueue pending: %v", err)
		}
		if _, err := arts.SaveArtifact(ctx, &ArtifactRecord{
			RunID: pending.ID, StrategyRef: "momentum", DatasetSnapshotHash: "ds-1",
			RiskRulesHash: "risk-1", ArtifactURI: "s3://results/pending", ArtifactHash: "sha256:ccc",
			RunSpecHash: pending.RequestHash, ParamsHash: "params-1", Kernel: "go",
			EngineVersion: "engine-1", FillTiming: "next_open",
		}); err != nil {
			t.Fatalf("save pending artifact: %v", err)
		}
		lookup, err = NewMemoryReuseIndex(m, arts).FindReuse(ctx, EvaluationIdentity{
			RequestHash: pending.RequestHash, DatasetSnapshotHash: "ds-1", EngineVersion: "engine-1",
		})
		if err != nil {
			t.Fatalf("FindReuse pending: %v", err)
		}
		if lookup.Evidence != nil {
			t.Fatalf("lookup = %+v, want miss for pending run", lookup)
		}
	})

	t.Run("身份不完整拒绝", func(t *testing.T) {
		m := NewMemory()
		arts := NewMemoryArtifacts(m)
		_, err := NewMemoryReuseIndex(m, arts).FindReuse(ctx, EvaluationIdentity{RequestHash: "h"})
		if !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("FindReuse error = %v, want ErrInvalidInput", err)
		}
	})
}

func TestCompleteFromCache(t *testing.T) {
	ctx := context.Background()

	t.Run("只收从未被领取的行", func(t *testing.T) {
		m := NewMemory()
		art := seedCompletedRun(t, m, NewMemoryArtifacts(m), "src-1", "sha256:aaa", "ds-1", "engine-1")
		job, _, err := m.Enqueue(ctx, &RunRecord{
			IdempotencyKey: "pending-1",
			RequestJSON:    json.RawMessage(`{"strategy":"momentum","seed":42}`),
		})
		if err != nil {
			t.Fatalf("enqueue: %v", err)
		}
		reuse := ReuseEvidence{
			Identity:   EvaluationIdentity{RequestHash: art.RequestHash, DatasetSnapshotHash: "ds-1", EngineVersion: "engine-1"},
			RunID:      art.ID,
			ResultURI:  "s3://results/src-1",
			ResultHash: "sha256:aaa",
		}
		applied, err := m.CompleteFromCache(ctx, job.ID, reuse)
		if err != nil || !applied {
			t.Fatalf("CompleteFromCache: applied=%v err=%v", applied, err)
		}
		row, err := m.Get(ctx, job.ID)
		if err != nil {
			t.Fatalf("get: %v", err)
		}
		if row.Status != RunCompleted || row.ResultStatus != ResultCompleted || row.ResultURI != reuse.ResultURI {
			t.Fatalf("row = %+v, want completed with reused uri", row)
		}
		// 从未被领取的证据仍在：attempts=0 / 无 owner / 无 started_at。
		if row.Attempts != 0 || row.WorkerID != "" || !row.StartedAt.IsZero() {
			t.Fatalf("cached row looks executed: attempts=%d worker=%q started=%v", row.Attempts, row.WorkerID, row.StartedAt)
		}

		// 重放同载荷：幂等空操作，不再算一次迁移。
		applied, err = m.CompleteFromCache(ctx, job.ID, reuse)
		if err != nil || applied {
			t.Fatalf("replay: applied=%v err=%v, want false/nil", applied, err)
		}
		// 换载荷：不许把两次结论并成一次。
		other := reuse
		other.ResultURI = "s3://results/other"
		if _, err := m.CompleteFromCache(ctx, job.ID, other); !errors.Is(err, ErrInvalidTransition) {
			t.Fatalf("different payload error = %v, want ErrInvalidTransition", err)
		}
	})

	t.Run("已被领取的行拒绝", func(t *testing.T) {
		m := NewMemory()
		job, _, err := m.Enqueue(ctx, &RunRecord{
			IdempotencyKey: "claimed-1",
			RequestJSON:    json.RawMessage(`{"strategy":"momentum","seed":7}`),
		})
		if err != nil {
			t.Fatalf("enqueue: %v", err)
		}
		if _, err := m.Claim(ctx, "w-1", time.Minute); err != nil {
			t.Fatalf("claim: %v", err)
		}
		reuse := ReuseEvidence{
			Identity:   EvaluationIdentity{RequestHash: "h", DatasetSnapshotHash: "d", EngineVersion: "e"},
			RunID:      "other-run",
			ResultURI:  "s3://results/x",
			ResultHash: "sha256:aaa",
		}
		if _, err := m.CompleteFromCache(ctx, job.ID, reuse); !errors.Is(err, ErrInvalidTransition) {
			t.Fatalf("error = %v, want ErrInvalidTransition for claimed row", err)
		}
	})

	t.Run("复用自己拒绝", func(t *testing.T) {
		m := NewMemory()
		job, _, err := m.Enqueue(ctx, &RunRecord{
			IdempotencyKey: "self-1",
			RequestJSON:    json.RawMessage(`{"strategy":"momentum","seed":8}`),
		})
		if err != nil {
			t.Fatalf("enqueue: %v", err)
		}
		reuse := ReuseEvidence{
			Identity:   EvaluationIdentity{RequestHash: "h", DatasetSnapshotHash: "d", EngineVersion: "e"},
			RunID:      job.ID,
			ResultURI:  "s3://results/x",
			ResultHash: "sha256:aaa",
		}
		if _, err := m.CompleteFromCache(ctx, job.ID, reuse); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("error = %v, want ErrInvalidInput for self reuse", err)
		}
	})
}

func TestReuseEvidenceKinds(t *testing.T) {
	ctx := context.Background()
	m := NewMemory()
	evidence := NewMemoryEvidence(m)
	run, _, err := m.Enqueue(ctx, &RunRecord{
		IdempotencyKey: "evidence-run",
		RequestJSON:    json.RawMessage(`{"strategy":"momentum"}`),
	})
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	t.Run("reuse 合法", func(t *testing.T) {
		payload := json.RawMessage(`{
			"identity":{"request_hash":"h","dataset_snapshot_hash":"d","engine_version":"e"},
			"source_run_id":"src","result_hash":"sha256:aaa"}`)
		if _, err := evidence.SaveEvidence(ctx, &EvidenceRecord{Kind: EvidenceKindReuse, RunID: run.ID, Payload: payload}); err != nil {
			t.Fatalf("SaveEvidence: %v", err)
		}
	})

	t.Run("reuse 自指或缺口径拒绝", func(t *testing.T) {
		selfRef := json.RawMessage(`{
			"identity":{"request_hash":"h","dataset_snapshot_hash":"d","engine_version":"e"},
			"source_run_id":"` + run.ID + `","result_hash":"sha256:aaa"}`)
		if _, err := evidence.SaveEvidence(ctx, &EvidenceRecord{Kind: EvidenceKindReuse, RunID: run.ID, Payload: selfRef}); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("self reference error = %v, want ErrInvalidInput", err)
		}
		partial := json.RawMessage(`{
			"identity":{"request_hash":"h","dataset_snapshot_hash":"","engine_version":"e"},
			"source_run_id":"src","result_hash":"sha256:aaa"}`)
		if _, err := evidence.SaveEvidence(ctx, &EvidenceRecord{Kind: EvidenceKindReuse, RunID: run.ID, Payload: partial}); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("partial identity error = %v, want ErrInvalidInput", err)
		}
	})

	t.Run("reuse_conflict 必须两条不同指纹", func(t *testing.T) {
		single := json.RawMessage(`{
			"identity":{"request_hash":"h","dataset_snapshot_hash":"d","engine_version":"e"},
			"sources":[{"source_run_id":"a","result_hash":"sha256:aaa"}]}`)
		if _, err := evidence.SaveEvidence(ctx, &EvidenceRecord{Kind: EvidenceKindReuseConflict, RunID: run.ID, Payload: single}); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("single source error = %v, want ErrInvalidInput", err)
		}
		sameHash := json.RawMessage(`{
			"identity":{"request_hash":"h","dataset_snapshot_hash":"d","engine_version":"e"},
			"sources":[{"source_run_id":"a","result_hash":"sha256:aaa"},{"source_run_id":"b","result_hash":"sha256:aaa"}]}`)
		if _, err := evidence.SaveEvidence(ctx, &EvidenceRecord{Kind: EvidenceKindReuseConflict, RunID: run.ID, Payload: sameHash}); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("same hash error = %v, want ErrInvalidInput", err)
		}
		both := json.RawMessage(`{
			"identity":{"request_hash":"h","dataset_snapshot_hash":"d","engine_version":"e"},
			"sources":[{"source_run_id":"a","result_hash":"sha256:aaa"},{"source_run_id":"b","result_hash":"sha256:bbb"}]}`)
		if _, err := evidence.SaveEvidence(ctx, &EvidenceRecord{Kind: EvidenceKindReuseConflict, RunID: run.ID, Payload: both}); err != nil {
			t.Fatalf("SaveEvidence conflict: %v", err)
		}
	})
}
