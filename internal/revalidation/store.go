package revalidation

// 再验证触发的持久化端口（V3 M3c T13）。
//
// 生产实现是既有 `queue.EvidenceStore`（`pgstore.Evidence`，`run.run_evidence`），
// 本包只声明它需要的两个方法：**先按主体查、再追加一行**。不建第二张证据表
// （设计 §4.4 / D-7）；`SaveEvidence` 之前必须查重（幂等键见 service.go 的 Evaluate）。
//
// 为什么按「主体」查而不是按「证据 id」查：幂等键是
// (definition_hash, kind, source_ref, observed_at)，`run_evidence` 没有来源 / 时刻列，
// 只能按主体（`subject_kind=definition` + `definition_hash`）取回该定义的全部触发证据，
// 再在载荷里精确匹配。

import (
	"context"

	"tellurion-orchestration/internal/queue"
)

// EvidenceStore 是证据账本的最小读写面。
type EvidenceStore interface {
	// ListEvidenceBySubject 返回指向某主体的证据（按写入顺序）。
	ListEvidenceBySubject(ctx context.Context, subjectKind, subjectID string) ([]*queue.EvidenceRecord, error)
	// SaveEvidence 追加一行（payload 归一与 kind 校验由 queue.PrepareEvidence 负责）。
	SaveEvidence(ctx context.Context, rec *queue.EvidenceRecord) (*queue.EvidenceRecord, error)
}
