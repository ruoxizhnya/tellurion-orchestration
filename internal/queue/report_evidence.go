package queue

// B1（2026-12-01）· 报告类证据的入账口。
//
// 背景：`kind=shadow` 只记提交坐标，`kind=oos` 此前根本不存在，于是「影子比完了吗」
// 和「样本外过没过」在证据账本里都答不出来。本文件补两类**结论证据**的写入路径：
//
//   - `shadow_comparison`：候选/基线身份 + 报告坐标与内容指纹 + 完成标志 + 指标条数；
//   - `oos`：报告坐标与内容指纹 + 完成/通过 + 折数 + 隔离带与窗口参数。
//
// 载荷形状自 B2（2026-12-01）起归 `tellurion-contracts/evidence`：生产者（analytics /
// 本仓的写入口）与入账校验引用同一份类型与 `Validate`，不再各写一套键名 ——
// 两套口径的漂移只有事后对账才能发现（ADR 0007 的否决理由）。
//
// 三条纪律与证据门一致：
//  1. 载荷按 kind 校验（contracts 的 `Validate`，见 evidence.go 的两个 validate*）；
//  2. 同一 run 上同 kind 同载荷幂等（重复投递不产生第二行）；
//  3. 本文件不做三态（present/absent/unavailable）—— 那是读面（evidence_pack.go）的事。
//     入账只回答「这条证据合格且已写」，不回答「读的时候拿不拿得到」。

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
)

// RecordReportEvidence 把一条报告类证据写进账本。
//
// 接受 `shadow_comparison` / `oos` 两种**结论**证据，core worker 完成上报时
// 带来的 `shadow_spec`（V-25.P2 的口径锁档），以及 V3 M2 T2 的三类策略级报告
// （`batch_event_diff` / `investment_validation` / `technical_validation`）；四类
// 结论证据都要「同 kind 同载荷幂等」，重复投递（worker 重试上报）不追加第二行。
// 其它 kind 有自己的专用写入路径（replay 走重放服务、shadow 走影子提交），从这个
// 口子写会绕过它们的自洽检查。
//
// 三类策略级报告的 `definition_hash` 比对**不在**这里：它要用研究账本的绑定判据
// （`research.AssertReportDefinition`），写入口在同一事务面（HTTP handler）里先跑
// 那一步再调本函数。本函数仍会按 kind 校验载荷形状，防的是「形状不合格也写进去」。
//
// 幂等：同一 run 上已有同 kind 同规范载荷时返回旧行与 created=false（不追加第二行）。
func RecordReportEvidence(ctx context.Context, store EvidenceStore, runID string, kind EvidenceKind, payload json.RawMessage) (*EvidenceRecord, bool, error) {
	if store == nil {
		return nil, false, fmt.Errorf("%w: evidence store is not configured", ErrInvalidInput)
	}
	if strings.TrimSpace(runID) == "" {
		return nil, false, fmt.Errorf("%w: run_id is required", ErrInvalidInput)
	}
	switch kind {
	case EvidenceKindShadowComparison, EvidenceKindOOS, EvidenceKindShadowSpec,
		EvidenceKindBatchEventDiff, EvidenceKindInvestmentValidation, EvidenceKindTechnicalValidation:
	default:
		return nil, false, fmt.Errorf("%w: kind %q is not a report evidence kind (want %q, %q, %q, %q, %q or %q)",
			ErrInvalidInput, kind, EvidenceKindShadowComparison, EvidenceKindOOS, EvidenceKindShadowSpec,
			EvidenceKindBatchEventDiff, EvidenceKindInvestmentValidation, EvidenceKindTechnicalValidation)
	}

	rec := &EvidenceRecord{Kind: kind, RunID: runID, Payload: payload}
	// 先在本进程内跑一遍校验：错误信息与存储层一致，且不依赖 store 实现。
	if err := PrepareEvidence(rec); err != nil {
		return nil, false, err
	}

	existing, err := store.ListEvidence(ctx, runID)
	if err != nil {
		return nil, false, fmt.Errorf("queue: list evidence for run %s: %w", runID, err)
	}
	for _, row := range existing {
		if row.Kind == kind && string(row.Payload) == string(rec.Payload) {
			return row, false, nil
		}
	}
	saved, err := store.SaveEvidence(ctx, rec)
	if err != nil {
		return nil, false, fmt.Errorf("queue: save %s evidence for run %s: %w", kind, runID, err)
	}
	return saved, true, nil
}
