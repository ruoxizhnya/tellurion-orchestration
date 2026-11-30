// Package replay 是 v2「重放」的提交入口（ORCH-V2-P1A-REPLAY-JOB / P1a②）。
//
// 它只做三件事：把「既有 run_spec + 数据集身份」交给 `internal/plan` 展开成子 run
// 请求与证据坐标；把子 run 入队；把证据坐标写进 `run.run_evidence`。
//
// 不做的（v2 目标 §4 的边界）：
//   - 不执行 run（引擎在 core），不比较结果、不下「逐位一致」的结论；
//   - 不校验原 run 是否存在（跨环境重放是合法场景，证据只对子 run 立外键）；
//   - 不重试：子 run 的 `max_attempts` 恒为 1，失败就是失败，是否再放由人决定。
package replay

import (
	"context"
	"errors"
	"fmt"
	"time"

	"tellurion-orchestration/internal/plan"
	"tellurion-orchestration/internal/queue"
)

// ErrEvidenceNotStored 表示子 run 已入队、但证据坐标没写进去。
//
// 这是**不可静默**的部分失败：run 会在队列里正常执行，却缺少 P1a② 的坐标。
// 本仓没有跨存储事务（队列与证据是两张表、两个实现），所以这里的选择是
// fail-loud + 报文点名 run id，让调用方/运维凭它补证；不做事后回滚（队列没有
// 删除语义，伪造一条「没发生」比承认缺口更糟）。
var ErrEvidenceNotStored = errors.New("replay: evidence was not stored")

// replayKeyPrefix 是子 run 幂等键的前缀；键的随机段每次提交都新生成——
// 「同参数可被再次提交」（工单 ④）正是重放与普通 run 提交的区别。
const replayKeyPrefix = "replay:"

// JobEnqueuer 是重放需要的队列面：只有入队。
//
// 刻意不接整个 JobQueue：重放不领取、不心跳、不判结论，接口越窄越不会越界。
type JobEnqueuer interface {
	Enqueue(ctx context.Context, rec *queue.RunRecord) (*queue.RunRecord, bool, error)
}

// Options 是 service 的可注入项（零值即可用）。
type Options struct {
	// Now 返回当前时间（默认 time.Now）；证据时间戳由 EvidenceStore 取，这里留给
	// 将来的重放元数据。
	Now func() time.Time
	// NewID 生成每次提交的幂等键随机段（默认 queue.NewRunID）。
	NewID func() string
}

// Service 是重放的提交入口。
type Service struct {
	jobs     JobEnqueuer
	evidence queue.EvidenceStore
	newID    func() string
}

// New 构造 service。jobs / evidence 任一为 nil 直接 panic：每次调用都会 nil deref，
// 装配期能发现的错误不该拖到第一次提交（与 internal/parents 同一条纪律）。
func New(jobs JobEnqueuer, evidence queue.EvidenceStore, opts ...Options) *Service {
	if jobs == nil {
		panic("replay: JobEnqueuer is required")
	}
	if evidence == nil {
		panic("replay: EvidenceStore is required")
	}
	var o Options
	if len(opts) > 0 {
		o = opts[0]
	}
	newID := o.NewID
	if newID == nil {
		newID = queue.NewRunID
	}
	return &Service{jobs: jobs, evidence: evidence, newID: newID}
}

// Result 是一次重放提交的结果（证据细节回读走 `GET /api/runs/{id}/evidence`）。
type Result struct {
	RunID               string
	ParentRunID         string
	EvidenceID          string
	Status              queue.RunStatus
	RunSpecHash         string
	DatasetSnapshotHash string
	DataVersion         string
}

// Submit 展开重放计划 → 入队子 run → 写证据坐标。
//
// 校验失败（`plan.ErrInvalidRequest`）发生在**入队之前**：不留半条 run。
// 入队成功而证据失败时返回 `ErrEvidenceNotStored`（点名 run id），run 保留。
func (s *Service) Submit(ctx context.Context, req plan.ReplayRequest) (*Result, error) {
	pp, err := plan.BuildReplayPlan(req)
	if err != nil {
		return nil, err
	}
	child, _, err := s.jobs.Enqueue(ctx, &queue.RunRecord{
		IdempotencyKey: replayKeyPrefix + s.newID(),
		RequestJSON:    pp.ChildRequest,
		// 1 = 只跑一次：K9 的失败/超时由状态机判定，本仓不静默重投（工单 ③）。
		MaxAttempts: 1,
	})
	if err != nil {
		return nil, err
	}
	if child == nil || child.ID == "" {
		return nil, fmt.Errorf("%w: queue returned no run id", ErrEvidenceNotStored)
	}
	payload, err := pp.Evidence.WithChild(child.ID).Payload()
	var saved *queue.EvidenceRecord
	if err == nil {
		saved, err = s.evidence.SaveEvidence(ctx, &queue.EvidenceRecord{
			Kind:        queue.EvidenceKindReplay,
			RunID:       child.ID,
			ParentRunID: req.ParentRunID,
			Payload:     payload,
		})
	}
	if err != nil {
		// 坐标折不出来与落库失败是同一件事的两种成因：这条 run 没有坐标。
		return nil, fmt.Errorf("%w: run %s: %v", ErrEvidenceNotStored, child.ID, err)
	}
	return &Result{
		RunID:               child.ID,
		ParentRunID:         req.ParentRunID,
		EvidenceID:          saved.EvidenceID,
		Status:              child.Status,
		RunSpecHash:         pp.Evidence.RunSpecHash,
		DatasetSnapshotHash: pp.Evidence.DatasetSnapshotHash,
		DataVersion:         pp.Evidence.DataVersion,
	}, nil
}
