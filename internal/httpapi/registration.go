package httpapi

// 旧读面的 registration 标记装配（M0 出口 #4：旧 run / artifact / evidence 永久可读
// 且**明确**标 `legacy` / `unfrozen`）。
//
// 判据在 `internal/research`（研究账本里有没有命中这条坐标的 trial）；本层只负责
// 把坐标取齐并挂到响应上。research service 未装配（`WithResearchStore` 没给）时
// **保守判 legacy** —— 「没有研究账本」不等于「这些对象是预注册的」。
//
// 标记是 additive 的：旧字段一个不动、语义不改；判定失败也不改状态码
// （旧读面必须永久可读）。

import (
	"context"

	"tellurion-orchestration/internal/queue"
	"tellurion-orchestration/internal/research"
)

// registrationOf 判定单条坐标（run id + 它的父作业 id；父作业读面只填后者）。
func (s *Server) registrationOf(ctx context.Context, runID, parentJobID string) research.Registration {
	if s.rsvc == nil {
		return research.LegacyRegistration(research.ReasonLedgerUnconfigured)
	}
	return s.rsvc.RegistrationOf(ctx, runID, parentJobID)
}

// registrationsOf 批量判定（列表读面：一次查询，不是逐行打账本）。
func (s *Server) registrationsOf(ctx context.Context, jobs []*queue.RunRecord) []research.Registration {
	out := make([]research.Registration, len(jobs))
	if s.rsvc == nil {
		for i := range out {
			out[i] = research.LegacyRegistration(research.ReasonLedgerUnconfigured)
		}
		return out
	}
	coords := make([]research.Coordinate, len(jobs))
	for i, j := range jobs {
		coords[i] = research.Coordinate{RunID: j.ID, ParentJobID: j.ParentJobID}
	}
	return s.rsvc.Registrations(ctx, coords)
}
