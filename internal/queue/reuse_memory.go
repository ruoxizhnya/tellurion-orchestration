package queue

// 结果复用的两个内存实现（I-V24.P6 的进程内腿）：
//   - `(*Memory).CompleteFromCache`：`CacheCompleter` 的内存实现；
//   - `MemoryReuseIndex`：`ReuseIndex` 的内存实现（`run_artifacts` × `backtest_jobs` 的联表）。
//
// 与 PG 实现同口径的四条：只认已落定结论、同身份指纹不一致即判冲突（且带全部来源）、
// 同请求不同口径逐条回报差异、最早完成的一条优先。任一条只在一边实现，同一个请求换
// 实现就会「内存复用、PG 不复用」或反过来。

import (
	"context"
	"fmt"
	"sort"
	"time"
)

// 编译期断言：两个内存实现都必须提供对应能力，否则「缓存命中」只剩文档里的一句话。
var (
	_ CacheCompleter = (*Memory)(nil)
	_ ReuseIndex     = (*MemoryReuseIndex)(nil)
)

// CompleteFromCache 见 CacheCompleter 的契约注释。
func (m *Memory) CompleteFromCache(ctx context.Context, runID string, reuse ReuseEvidence) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := reuse.Validate(); err != nil {
		return false, err
	}
	if reuse.RunID == runID {
		// 复用自己 = 没有结论：新行还没跑过，拿自己的 id 当来源只是把空指针绕一圈。
		return false, fmt.Errorf("%w: run %s cannot reuse its own result", ErrInvalidInput, runID)
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	row, ok := m.jobs[runID]
	if !ok {
		return false, fmt.Errorf("%w: %s", ErrJobNotFound, runID)
	}
	if row.Status == RunCompleted {
		if row.ResultStatus == ResultCompleted && row.ResultURI == reuse.ResultURI {
			return false, nil
		}
		return false, fmt.Errorf("%w: %s already completed with a different payload", ErrInvalidTransition, runID)
	}
	// 只接受「从未被领取」的行：被 worker 领过就说明真的开始算了，缓存命中不能
	// 覆盖一次在飞或已重试的执行（那会把两次执行并成一次）。
	if row.Status != RunPending || row.Attempts != 0 || row.WorkerID != "" || !row.StartedAt.IsZero() {
		return false, fmt.Errorf("%w: %s is %s (attempts=%d, worker=%q), not a fresh pending job",
			ErrInvalidTransition, runID, row.Status, row.Attempts, row.WorkerID)
	}
	row.Status = RunCompleted
	row.ResultStatus = ResultCompleted
	row.ResultURI = reuse.ResultURI
	row.CompletedAt = m.now().UTC()
	row.LeaseUntil = time.Time{}
	return true, nil
}

// MemoryReuseIndex 是 `ReuseIndex` 的进程内实现。
//
// 它需要两张表：`run_artifacts`（结果指针与指纹）与 `run.backtest_jobs`（请求身份与
// 两轴状态）。两者任一为 nil 直接 panic——装配期能发现的错误不拖到第一次查询。
type MemoryReuseIndex struct {
	runs      *Memory
	artifacts *MemoryArtifacts
}

// NewMemoryReuseIndex 构造内存复用索引。
func NewMemoryReuseIndex(runs *Memory, artifacts *MemoryArtifacts) *MemoryReuseIndex {
	if runs == nil || artifacts == nil {
		panic("queue: MemoryReuseIndex requires both runs and artifacts")
	}
	return &MemoryReuseIndex{runs: runs, artifacts: artifacts}
}

// FindReuse 见 ReuseIndex 的契约注释。
func (i *MemoryReuseIndex) FindReuse(ctx context.Context, identity EvaluationIdentity) (ReuseLookup, error) {
	if err := ctx.Err(); err != nil {
		return ReuseLookup{}, err
	}
	if err := identity.Validate(); err != nil {
		return ReuseLookup{}, err
	}

	var exact, offCaliber []artifactCandidate
	for _, rec := range i.artifacts.snapshot() {
		// 没有指针或指纹的留痕不可复用：无从证明「同值」。
		if rec.ArtifactURI == "" || rec.ArtifactHash == "" {
			continue
		}
		run, err := i.runs.Get(ctx, rec.RunID)
		if err != nil {
			// 留痕指向的 run 不存在只可能来自手工写库：这条不可用，但读面仍可查
			// provenance——不在这里另造一个错误类型。
			continue
		}
		if run.RequestHash != identity.RequestHash {
			continue
		}
		if run.Status != RunCompleted || run.ResultStatus != ResultCompleted {
			continue
		}
		c := artifactCandidate{rec: rec, completedAt: run.CompletedAt}
		if rec.DatasetSnapshotHash == identity.DatasetSnapshotHash && rec.EngineVersion == identity.EngineVersion {
			exact = append(exact, c)
		} else {
			offCaliber = append(offCaliber, c)
		}
	}

	lookup := ReuseLookup{Mismatches: caliberMismatches(identity, offCaliber)}
	if len(exact) == 0 {
		return lookup, nil
	}
	sort.SliceStable(exact, func(a, b int) bool {
		if !exact[a].completedAt.Equal(exact[b].completedAt) {
			return exact[a].completedAt.Before(exact[b].completedAt)
		}
		return exact[a].rec.RunID < exact[b].rec.RunID
	})

	first := exact[0].rec
	sources := make([]ReuseSource, 0, len(exact))
	conflict := false
	for _, c := range exact {
		sources = append(sources, ReuseSource{RunID: c.rec.RunID, ResultHash: c.rec.ArtifactHash})
		if c.rec.ArtifactHash != first.ArtifactHash {
			conflict = true
		}
	}
	if conflict {
		sortSources(sources)
		lookup.Conflict = &ReuseConflict{Identity: identity, Sources: sources}
		return lookup, nil
	}
	lookup.Evidence = &ReuseEvidence{
		Identity:   identity,
		RunID:      first.RunID,
		ResultURI:  first.ArtifactURI,
		ResultHash: first.ArtifactHash,
	}
	return lookup, nil
}

// artifactCandidate 是「一条已落定结论的留痕」：留痕本体 + 它的完成时间。
type artifactCandidate struct {
	rec         ArtifactRecord
	completedAt time.Time
}

// caliberMismatches 把「同请求身份、不同口径」的留痕逐条翻成差异回报，按 run id 升序。
func caliberMismatches(identity EvaluationIdentity, cands []artifactCandidate) []CaliberMismatch {
	if len(cands) == 0 {
		return nil
	}
	out := make([]CaliberMismatch, 0, len(cands))
	for _, c := range cands {
		out = append(out, CaliberMismatch{
			RunID:                 c.rec.RunID,
			DeclaredDatasetHash:   identity.DatasetSnapshotHash,
			ActualDatasetHash:     c.rec.DatasetSnapshotHash,
			DeclaredEngineVersion: identity.EngineVersion,
			ActualEngineVersion:   c.rec.EngineVersion,
		})
	}
	sort.SliceStable(out, func(a, b int) bool { return out[a].RunID < out[b].RunID })
	return out
}
