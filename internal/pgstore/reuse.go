package pgstore

// 结果复用（I-V24.P6）的 PostgreSQL 腿：`queue.ReuseIndex` 与
// `queue.CacheCompleter` 的实现。
//
// 与 internal/queue/reuse_memory.go 逐条同口径，四条最要紧的：
//   - 只认**已落定结论**（`status='completed'` 且 `result_status='completed'`）；
//   - 留痕缺指针或指纹 ⇒ 不可复用（无从证明同值）；
//   - 同身份多条指纹不一致 ⇒ `ErrReuseConflict`，且把**全部**来源带回去落证；
//   - 同请求不同口径的既有结论 ⇒ 作为差异提示回报（声明可能写错）。
//
// 「claim 语义」与内存实现一致：`CompleteFromCache` 只接受从未被领取的 pending 行。

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"tellurion-orchestration/internal/queue"
)

// 编译期断言：两个能力都必须提供，否则「缓存命中」只剩文档里的一句话。
var (
	_ queue.CacheCompleter = (*Queue)(nil)
	_ queue.ReuseIndex     = (*ReuseIndex)(nil)
)

// ReuseIndex 是 queue.ReuseIndex 的 PG 实现（run_artifacts × backtest_jobs 联表）。
type ReuseIndex struct{ pool *pgxpool.Pool }

// ReuseIndex 返回 queue.ReuseIndex 的 PG 实现。
func (s *Store) ReuseIndex() *ReuseIndex { return &ReuseIndex{pool: s.pool} }

// exactReuseSQL 取「同身份、已落定」的全部结论。
//
// 不带 LIMIT：冲突留证要**全部**来源（只留前两条等于把「差在哪」又藏起来）。
// 这是等值点查（request_hash + 口径两列），同身份的历史 run 通常是个位数。
var exactReuseSQL = `
	SELECT a.run_id, a.artifact_uri, a.artifact_hash, j.completed_at
	FROM run.run_artifacts a
	JOIN run.backtest_jobs j ON j.id = a.run_id
	WHERE j.request_hash = $1
	  AND a.dataset_snapshot_hash = $2
	  AND a.engine_version = $3
	  AND j.status = 'completed'
	  AND j.result_status = 'completed'
	  AND a.artifact_uri IS NOT NULL AND btrim(a.artifact_uri) <> ''
	  AND a.artifact_hash IS NOT NULL AND btrim(a.artifact_hash) <> ''
	ORDER BY j.completed_at ASC NULLS LAST, a.run_id ASC`

// offCaliberReuseSQL 取「同请求身份、不同口径」的既有结论，只作差异提示。
//
// LIMIT 20 是刻意的：它回答的是「有没有别的口径跑过同一份 spec」，不是判决依据；
// 差异提示不该因为历史很多而把一次提交的响应撑爆。
var offCaliberReuseSQL = `
	SELECT a.run_id, a.dataset_snapshot_hash, a.engine_version
	FROM run.run_artifacts a
	JOIN run.backtest_jobs j ON j.id = a.run_id
	WHERE j.request_hash = $1
	  AND j.status = 'completed'
	  AND j.result_status = 'completed'
	  AND (a.dataset_snapshot_hash <> $2 OR a.engine_version <> $3)
	ORDER BY a.run_id ASC
	LIMIT 20`

// FindReuse 见 queue.ReuseIndex 的契约注释。
func (r *ReuseIndex) FindReuse(ctx context.Context, identity queue.EvaluationIdentity) (queue.ReuseLookup, error) {
	if err := ctx.Err(); err != nil {
		return queue.ReuseLookup{}, err
	}
	if err := identity.Validate(); err != nil {
		return queue.ReuseLookup{}, err
	}

	rows, err := r.pool.Query(ctx, exactReuseSQL, identity.RequestHash, identity.DatasetSnapshotHash, identity.EngineVersion)
	if err != nil {
		return queue.ReuseLookup{}, fmt.Errorf("pgstore: find reuse: %w", err)
	}
	defer rows.Close()

	sources := make([]queue.ReuseSource, 0)
	var firstURI, firstHash string
	for rows.Next() {
		var (
			runID, uri, hash string
			completedAt      *time.Time
		)
		if err := rows.Scan(&runID, &uri, &hash, &completedAt); err != nil {
			return queue.ReuseLookup{}, fmt.Errorf("pgstore: scan reuse row: %w", err)
		}
		if len(sources) == 0 {
			firstURI, firstHash = uri, hash
		}
		sources = append(sources, queue.ReuseSource{RunID: runID, ResultHash: hash})
	}
	if err := rows.Err(); err != nil {
		return queue.ReuseLookup{}, fmt.Errorf("pgstore: reuse rows: %w", err)
	}

	mismatches, err := r.mismatches(ctx, identity)
	if err != nil {
		return queue.ReuseLookup{}, err
	}
	lookup := queue.ReuseLookup{Mismatches: mismatches}
	if len(sources) == 0 {
		return lookup, nil
	}
	if conflict := conflictOf(identity, sources, firstHash); conflict != nil {
		lookup.Conflict = conflict
		return lookup, nil
	}
	lookup.Evidence = &queue.ReuseEvidence{
		Identity:   identity,
		RunID:      sources[0].RunID,
		ResultURI:  firstURI,
		ResultHash: firstHash,
	}
	return lookup, nil
}

// conflictOf 判定「同身份多指纹」：只要有一条指纹与首条不同，就是冲突。
//
// 来源列表按 run id 升序（证据要可复现，不能依赖 SQL 的返回顺序）。
func conflictOf(identity queue.EvaluationIdentity, sources []queue.ReuseSource, firstHash string) *queue.ReuseConflict {
	conflict := false
	for _, s := range sources {
		if s.ResultHash != firstHash {
			conflict = true
			break
		}
	}
	if !conflict {
		return nil
	}
	sorted := append([]queue.ReuseSource(nil), sources...)
	sort.SliceStable(sorted, func(a, b int) bool { return sorted[a].RunID < sorted[b].RunID })
	return &queue.ReuseConflict{Identity: identity, Sources: sorted}
}

// mismatches 取「同请求身份、不同口径」的差异提示。
func (r *ReuseIndex) mismatches(ctx context.Context, identity queue.EvaluationIdentity) ([]queue.CaliberMismatch, error) {
	rows, err := r.pool.Query(ctx, offCaliberReuseSQL, identity.RequestHash, identity.DatasetSnapshotHash, identity.EngineVersion)
	if err != nil {
		return nil, fmt.Errorf("pgstore: find caliber mismatches: %w", err)
	}
	defer rows.Close()

	out := make([]queue.CaliberMismatch, 0)
	for rows.Next() {
		var (
			runID, dataset, engine string
		)
		if err := rows.Scan(&runID, &dataset, &engine); err != nil {
			return nil, fmt.Errorf("pgstore: scan caliber mismatch: %w", err)
		}
		out = append(out, queue.CaliberMismatch{
			RunID:                 runID,
			DeclaredDatasetHash:   identity.DatasetSnapshotHash,
			ActualDatasetHash:     dataset,
			DeclaredEngineVersion: identity.EngineVersion,
			ActualEngineVersion:   engine,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("pgstore: caliber mismatch rows: %w", err)
	}
	return out, nil
}

// completeFromCacheSQL 把「从未被领取」的 pending 行按复用结论收尾。
//
// 四个谓词一起构成「它真的没跑过」：pending + attempts=0 + 无 owner + 无开始时间。
// 少任何一个都可能覆盖一次在飞或已重试的执行。
const completeFromCacheSQL = `
	UPDATE run.backtest_jobs
	SET status = 'completed', result_status = 'completed', result_uri = $2,
	    completed_at = $3, lease_until = NULL
	WHERE id = $1
	  AND status = 'pending'
	  AND attempts = 0
	  AND worker_id IS NULL
	  AND started_at IS NULL`

// CompleteFromCache 见 queue.CacheCompleter 的契约注释。
func (q *Queue) CompleteFromCache(ctx context.Context, runID string, reuse queue.ReuseEvidence) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := reuse.Validate(); err != nil {
		return false, err
	}
	if reuse.RunID == runID {
		return false, fmt.Errorf("%w: run %s cannot reuse its own result", queue.ErrInvalidInput, runID)
	}

	var applied bool
	err := inTx(ctx, q.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, completeFromCacheSQL, runID, reuse.ResultURI, timeNow())
		if err != nil {
			return fmt.Errorf("pgstore: complete from cache: %w", err)
		}
		if tag.RowsAffected() == 1 {
			applied = true
			return nil
		}
		// 0 行：要么行不存在，要么已被领取 / 已终态。读一次给出可读的原因，
		// 并与内存实现同一条报错（重放的同载荷 case 视为幂等成功）。
		row, err := lockJob(ctx, tx, runID)
		if err != nil {
			return err
		}
		if row.Status == queue.RunCompleted && row.ResultStatus == queue.ResultCompleted && row.ResultURI == reuse.ResultURI {
			return nil
		}
		return fmt.Errorf("%w: %s is %s (attempts=%d, worker=%q), not a fresh pending job",
			queue.ErrInvalidTransition, runID, row.Status, row.Attempts, row.WorkerID)
	})
	if err != nil {
		return false, err
	}
	return applied, nil
}
