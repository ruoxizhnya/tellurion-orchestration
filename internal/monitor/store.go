package monitor

// 五维监控的持久化端口（V3 M3b T10）。
//
// 生产实现是既有 `queue.EvidenceStore`（`pgstore.Evidence`，`run.run_evidence`），
// 本包只声明它需要的两个方法：**先按主体查、再追加一行**。不建第二张证据表
// （设计 §4.4 / D-7）；`Record` 之前必须查重（幂等键见 service.go 的 Report 注释）。
//
// 为什么按「主体」查而不是按「证据 id」查：幂等键是 (definition_hash, period_start,
// period_end)，`run_evidence` 没有周期列，只能按主体（`subject_kind=definition` +
// `definition_hash`）取回该定义的全部快照证据，再在载荷里精确匹配周期。

import (
	"context"

	"tellurion-orchestration/internal/queue"
)

// EvidenceRecord 是 `run.run_evidence` 的一行（别名到 queue，不复制第二份形状）。
type EvidenceRecord = queue.EvidenceRecord

// EvidenceStore 是证据账本的最小读写面。
type EvidenceStore interface {
	// ListEvidenceBySubject 返回指向某主体的证据（按写入顺序）。
	ListEvidenceBySubject(ctx context.Context, subjectKind, subjectID string) ([]*queue.EvidenceRecord, error)
	// SaveEvidence 追加一行（payload 归一与 kind 校验由 queue.PrepareEvidence 负责）。
	SaveEvidence(ctx context.Context, rec *queue.EvidenceRecord) (*queue.EvidenceRecord, error)
}
