package queue

// B1（2026-12-01）· 报告类证据的入账口。
//
// 背景：`kind=shadow` 只记提交坐标，`kind=oos` 此前根本不存在，于是「影子比完了吗」
// 和「样本外过没过」在证据账本里都答不出来。本文件补两类**结论证据**的写入路径：
//
//   - `shadow_comparison`：候选/基线身份 + 报告坐标与内容指纹 + 完成标志 + 指标条数；
//   - `oos`：报告坐标与内容指纹 + 完成/通过 + 折数 + 隔离带与窗口参数。
//
// 三条纪律与证据门一致：
//  1. 载荷按 kind 校验（见 evidence.go 的两个 validate*），缺一项即拒绝；
//  2. 同一 run 上同 kind 同载荷幂等（重复投递不产生第二行）；
//  3. 本文件不做三态（present/absent/unavailable）—— 那是读面（B2）的事。
//     入账只回答「这条证据合格且已写」，不回答「读的时候拿不拿得到」。

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
)

// ShadowComparisonRecord 是一次影子对照结论的入参（不含 run 身份，run 由路径给）。
//
// 字段与 `kind=shadow_comparison` 的校验一一对应；`Basis` 只能是
// `out_of_sample` / `in_sample` —— 「拿样本内对照当样本外」正是要排除的那类错。
type ShadowComparisonRecord struct {
	BaselineRunID       string `json:"baseline_run_id"`
	BaselineRunSpecHash string `json:"baseline_run_spec_hash"`
	ShadowSpecHash      string `json:"shadow_spec_hash"`
	ReportRef           string `json:"report_ref"`
	ReportHash          string `json:"report_hash"`
	Basis               string `json:"basis"`
	Complete            bool   `json:"complete"`
	MetricsTotal        int    `json:"metrics_total"`
	MetricsFailed       int    `json:"metrics_failed"`
}

// Payload 把入参折成证据载荷（候选 run 身份由参数注入，避免调用方伪造主体）。
func (r ShadowComparisonRecord) Payload(candidateRunID string) (json.RawMessage, error) {
	return json.Marshal(map[string]any{
		"candidate_run_id":       candidateRunID,
		"baseline_run_id":        strings.TrimSpace(r.BaselineRunID),
		"baseline_run_spec_hash": strings.TrimSpace(r.BaselineRunSpecHash),
		"shadow_spec_hash":       strings.TrimSpace(r.ShadowSpecHash),
		"report_ref":             strings.TrimSpace(r.ReportRef),
		"report_hash":            strings.TrimSpace(r.ReportHash),
		"basis":                  strings.TrimSpace(r.Basis),
		"complete":               r.Complete,
		"metrics_total":          r.MetricsTotal,
		"metrics_failed":         r.MetricsFailed,
	})
}

// OOSRecord 是一次样本外结论的入参（不含 run 身份，run 由路径给）。
type OOSRecord struct {
	ReportRef        string `json:"report_ref"`
	ReportHash       string `json:"report_hash"`
	Completed        bool   `json:"completed"`
	Passed           bool   `json:"passed"`
	Windows          int    `json:"windows"`
	IsolationGapDays int    `json:"isolation_gap_days"`
	TrainDays        int    `json:"train_days"`
	TestDays         int    `json:"test_days"`
	StepDays         int    `json:"step_days"`
}

// Payload 把入参折成证据载荷（候选 run 身份由参数注入）。
func (r OOSRecord) Payload(candidateRunID string) (json.RawMessage, error) {
	return json.Marshal(map[string]any{
		"candidate_run_id":   candidateRunID,
		"report_ref":         strings.TrimSpace(r.ReportRef),
		"report_hash":        strings.TrimSpace(r.ReportHash),
		"completed":          r.Completed,
		"passed":             r.Passed,
		"windows":            r.Windows,
		"isolation_gap_days": r.IsolationGapDays,
		"train_days":         r.TrainDays,
		"test_days":          r.TestDays,
		"step_days":          r.StepDays,
	})
}

// RecordReportEvidence 把一条报告类证据写进账本。
//
// 只接受 `shadow_comparison` / `oos` 两种 kind：其它 kind 有自己的专用写入路径
// （replay 走重放服务、shadow 走影子提交），从这个口子写会绕过它们的自洽检查。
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
	case EvidenceKindShadowComparison, EvidenceKindOOS:
	default:
		return nil, false, fmt.Errorf("%w: kind %q is not a report evidence kind (want %q or %q)",
			ErrInvalidInput, kind, EvidenceKindShadowComparison, EvidenceKindOOS)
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
