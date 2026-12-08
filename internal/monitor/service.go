package monitor

// 五维「实际 vs 预期」监控的调度与证据入账（V3 M3b T10，2026-12-08）。
//
// 边界（设计 §4.2 / §9.2 T10；D-1 / D-4 / D-7）：
//   - **不算指标、不判容差、不做归因**：五维由 core 的只读端点
//     `POST /api/paper/actual-vs-expected` 计算（T8），TCA / 漂移 / 归因报告归
//     analytics（T9）。本包把调用方给的 spec / tolerance / 周期原样送过去，再把回来的
//     快照**只校验形状**（contracts `monitor.ParseActualVsExpected`：未知字段拒、两个
//     派生指纹必须等于复算值）。
//   - **不写第二本账**：快照本体留在 core；`run.run_evidence(kind=actual_vs_expected)`
//     只存摘要（两个派生指纹 + 五维状态 + coverage + 可选报告坐标），主体是**策略定义**
//     （`subject_kind=definition`）。
//   - **不做状态迁移**：不碰 `dual_run_specs.state`、不写 promotion、不写
//     `authority_switches`。
//   - **三态不折叠**：core 5xx / 传输错误 ⇒ 返回明确错误且**一行都不写**；
//     core 回 200 且 `coverage=unavailable` ⇒ **照实入账**（那是合法快照）。

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	cdualrun "github.com/ruoxizhnya/tellurion-contracts/dualrun"
	cfp "github.com/ruoxizhnya/tellurion-contracts/forwardpaper"
	cmonitor "github.com/ruoxizhnya/tellurion-contracts/monitor"

	"tellurion-orchestration/internal/queue"
)

// dateLayout 是监控周期的口径（`YYYY-MM-DD`，不带时区；与快照契约同一口径）。
const dateLayout = "2006-01-02"

// Target 是一次监控请求的全部输入。
//
// `Spec` / `Tolerance` 是**契约原文**：本包不补默认值、不改字段（与 FP / 双跑控制面
// 同一条纪律）。周期是闭区间；`ReportRef` / `ReportHash` 是可选 analytics 报告坐标
// （只透传，不校验报告内容——报告归 analytics）。
type Target struct {
	Spec        cfp.Spec           `json:"spec"`
	Tolerance   cdualrun.Tolerance `json:"tolerance"`
	PeriodStart string             `json:"period_start"`
	PeriodEnd   string             `json:"period_end"`
	ReportRef   string             `json:"report_ref,omitempty"`
	ReportHash  string             `json:"report_hash,omitempty"`
}

// DefinitionHash 是被监控的策略定义身份（来自 spec，不另立字段）。
func (t Target) DefinitionHash() string { return strings.TrimSpace(t.Spec.DefinitionHash) }

// Validate 校验 target 形状：spec → tolerance → 周期 → 报告坐标。
//
// 顺序即优先级：spec 不过就没有「监控谁」；tolerance 不过就没有「差多少算差」；
// 周期反了就比不了。报告坐标是可选装饰，两者必须同生共死。
func (t Target) Validate() error {
	if err := t.Spec.Validate(); err != nil {
		return fmt.Errorf("%w: spec：%v", ErrInvalidRequest, err)
	}
	if err := t.Tolerance.Validate(); err != nil {
		return fmt.Errorf("%w: tolerance：%v", ErrInvalidRequest, err)
	}
	start, err := parseDate("period_start", t.PeriodStart)
	if err != nil {
		return err
	}
	end, err := parseDate("period_end", t.PeriodEnd)
	if err != nil {
		return err
	}
	if end.Before(start) {
		return fmt.Errorf("%w: period_end=%q 早于 period_start=%q（周期为空或反向）", ErrInvalidRequest, t.PeriodEnd, t.PeriodStart)
	}
	if (strings.TrimSpace(t.ReportRef) == "") != (strings.TrimSpace(t.ReportHash) == "") {
		return fmt.Errorf("%w: report_ref 与 report_hash 必须同生共死（只给一半就是半条坐标）", ErrInvalidRequest)
	}
	if strings.TrimSpace(t.ReportRef) != "" && !strings.Contains(t.ReportRef, "://") {
		return fmt.Errorf("%w: report_ref=%q 必须是可寻址坐标（scheme://...）", ErrInvalidRequest, t.ReportRef)
	}
	return nil
}

// Result 是一次 Report 的结果。
//
// `Snapshot` 只在**本次真的算出了一份新快照**时有值；幂等读回（created=false）时它是
// nil —— 本仓不存快照全量（设计 D-7），只有摘要能读回。`Evidence` 是落账的摘要。
type Result struct {
	EvidenceID  string                         `json:"evidence_id"`
	Created     bool                           `json:"created"`
	Snapshot    *cmonitor.ActualVsExpected     `json:"snapshot,omitempty"`
	Evidence    queue.ActualVsExpectedEvidence `json:"evidence"`
	PayloadHash string                         `json:"payload_hash,omitempty"`
}

// Deps 是监控服务的两个端口。
type Deps struct {
	// Reporter 打 core 的只读端点；nil ⇒ Report 回 ErrReporterUnwired（503）。
	Reporter Reporter
	// Evidence 是既有 `run.run_evidence` 的写入口（生产 = pgstore.Evidence）；
	// nil ⇒ Report 回 ErrEvidenceUnwired。
	Evidence EvidenceStore
}

// Service 是五维监控的调度与入账服务。
type Service struct {
	reporter Reporter
	evidence EvidenceStore
}

// New 构造服务（端口可缺省：对应能力运行期 fail-closed，不在构造期 panic）。
func New(deps Deps) *Service {
	return &Service{reporter: deps.Reporter, evidence: deps.Evidence}
}

// Report 触发一次快照并落证据。
//
// 判定顺序：
//  1. target 形状（spec / tolerance / 周期 / 报告坐标）；
//  2. **幂等键** `(definition_hash, period_start, period_end)` 查既有行 —— 命中即
//     返回既有证据（created=false），**不调 core、不写第二行**；
//  3. 调 core（5xx / 传输错误 ⇒ 返回错误，一行都不写；`coverage=unavailable` 的 200
//     是合法快照，照实入账）；
//  4. 复核响应（`monitor.ParseActualVsExpected` + 定义 / 周期与本次 target 一致）；
//  5. 落一行 `kind=actual_vs_expected` 证据（主体 = 策略定义）。
//
// 幂等键算法（写死在这里，可用注释复核）：策略定义身份 + 周期闭区间两端。
// **不含时钟、不含随机数**：同一 (定义, 周期) 在任何进程、任何重启后都得到同一次
// 查重；重复 tick / 多副本 / 人工重放都撞同一把键。并发的两个首次 Report 都还没看到
// 行，理论上可各写一行——台账另立「证据唯一索引」才治得了（本单不建表、不加约束）。
func (s *Service) Report(ctx context.Context, target Target) (Result, error) {
	if err := target.Validate(); err != nil {
		return Result{}, err
	}
	if s.evidence == nil {
		return Result{}, fmt.Errorf("%w: evidence ledger is required", ErrEvidenceUnwired)
	}
	existing, found, err := s.findExisting(ctx, target)
	if err != nil {
		return Result{}, err
	}
	if found {
		return Result{EvidenceID: existing.EvidenceID, Created: false, Evidence: existing.Evidence, PayloadHash: existing.PayloadHash}, nil
	}
	if s.reporter == nil {
		return Result{}, fmt.Errorf("%w: core actual-vs-expected endpoint is not configured", ErrReporterUnwired)
	}

	raw, err := s.reporter.Report(ctx, target)
	if err != nil {
		// core 不可用 ⇒ 一行都不写：写一条「看起来成功」的证据就是把「读不到」
		// 洗成「看过且没问题」（三态里最危险的那一折）。
		return Result{}, err
	}
	snapshot, err := cmonitor.ParseActualVsExpected(raw)
	if err != nil {
		return Result{}, fmt.Errorf("%w: %v", ErrSnapshotMismatch, err)
	}
	if snapshot.DefinitionHash != target.DefinitionHash() ||
		snapshot.PeriodStart != target.PeriodStart || snapshot.PeriodEnd != target.PeriodEnd {
		return Result{}, fmt.Errorf("%w: core 快照是 (definition=%s, %s..%s)，本次请求是 (definition=%s, %s..%s)",
			ErrSnapshotMismatch,
			snapshot.DefinitionHash, snapshot.PeriodStart, snapshot.PeriodEnd,
			target.DefinitionHash(), target.PeriodStart, target.PeriodEnd)
	}

	summary := summaryOf(snapshot, target)
	payload, err := json.Marshal(summary)
	if err != nil {
		return Result{}, fmt.Errorf("%w: encode evidence payload: %v", ErrInvalidRequest, err)
	}
	rec, err := s.evidence.SaveEvidence(ctx, &queue.EvidenceRecord{
		Kind:        queue.EvidenceKindActualVsExpected,
		SubjectKind: queue.SubjectKindDefinition,
		SubjectID:   summary.DefinitionHash,
		Payload:     payload,
	})
	if err != nil {
		return Result{}, err
	}
	return Result{
		EvidenceID:  rec.EvidenceID,
		Created:     true,
		Snapshot:    &snapshot,
		Evidence:    summary,
		PayloadHash: rec.PayloadHash,
	}, nil
}

// EvidenceRead 是一条已落账快照摘要的读面。
type EvidenceRead struct {
	EvidenceID  string                         `json:"evidence_id"`
	CreatedAt   time.Time                      `json:"created_at"`
	PayloadHash string                         `json:"payload_hash"`
	Evidence    queue.ActualVsExpectedEvidence `json:"evidence"`
}

// Lookup 按 `(definition_hash, period_start, period_end)` 读回既有摘要。
// 没有行 ⇒ ErrSnapshotNotFound（HTTP 层折 404）。
func (s *Service) Lookup(ctx context.Context, definitionHash, periodStart, periodEnd string) (EvidenceRead, error) {
	if s.evidence == nil {
		return EvidenceRead{}, fmt.Errorf("%w: evidence ledger is required", ErrEvidenceUnwired)
	}
	definitionHash = strings.TrimSpace(definitionHash)
	if definitionHash == "" {
		return EvidenceRead{}, fmt.Errorf("%w: definition_hash 必填", ErrInvalidRequest)
	}
	if _, err := parseDate("period_start", periodStart); err != nil {
		return EvidenceRead{}, err
	}
	if _, err := parseDate("period_end", periodEnd); err != nil {
		return EvidenceRead{}, err
	}
	read, found, err := s.findExisting(ctx, Target{
		Spec:        cfp.Spec{DefinitionHash: definitionHash},
		PeriodStart: periodStart,
		PeriodEnd:   periodEnd,
	})
	if err != nil {
		return EvidenceRead{}, err
	}
	if !found {
		return EvidenceRead{}, fmt.Errorf("%w: definition=%s period=%s..%s",
			ErrSnapshotNotFound, definitionHash, periodStart, periodEnd)
	}
	return read, nil
}

// findExisting 按幂等键查既有证据（见 Report 的幂等键说明）。
//
// 查的是**主体索引**（`subject_kind=definition` + `definition_hash`），再按载荷里的
// 周期与 kind 精确匹配：`run_evidence` 没有「周期」列，周期只在载荷里，所以这层
// 过滤只能由本包做，且必须同时校验 kind（同一主体还会有别的证据）。
func (s *Service) findExisting(ctx context.Context, target Target) (EvidenceRead, bool, error) {
	records, err := s.evidence.ListEvidenceBySubject(ctx, queue.SubjectKindDefinition, target.DefinitionHash())
	if err != nil {
		return EvidenceRead{}, false, err
	}
	for _, record := range records {
		if record == nil || record.Kind != queue.EvidenceKindActualVsExpected {
			continue
		}
		var summary queue.ActualVsExpectedEvidence
		if err := json.Unmarshal(record.Payload, &summary); err != nil {
			return EvidenceRead{}, false, fmt.Errorf("%w: 既有证据 %s 的载荷读不出来：%v",
				ErrEvidenceUnreadable, record.EvidenceID, err)
		}
		if summary.PeriodStart != target.PeriodStart || summary.PeriodEnd != target.PeriodEnd {
			continue
		}
		return EvidenceRead{
			EvidenceID:  record.EvidenceID,
			CreatedAt:   record.CreatedAt,
			PayloadHash: record.PayloadHash,
			Evidence:    summary,
		}, true, nil
	}
	return EvidenceRead{}, false, nil
}

// summaryOf 把快照折成证据摘要（五维只留状态；缺输入把 reason 汇成一句）。
func summaryOf(snapshot cmonitor.ActualVsExpected, target Target) queue.ActualVsExpectedEvidence {
	dimensions := make([]queue.ActualVsExpectedDimension, 0, len(snapshot.Dimensions))
	reasons := make([]string, 0, len(snapshot.Dimensions))
	for _, dimension := range snapshot.Dimensions {
		dimensions = append(dimensions, queue.ActualVsExpectedDimension{
			Name:   dimension.Name,
			Status: string(dimension.Status),
		})
		if dimension.Status == cmonitor.DimensionUnavailable && strings.TrimSpace(dimension.Reason) != "" {
			reasons = append(reasons, dimension.Name+": "+dimension.Reason)
		}
	}
	return queue.ActualVsExpectedEvidence{
		SnapshotID:     snapshot.SnapshotID,
		ContentHash:    snapshot.ContentHash,
		DefinitionHash: snapshot.DefinitionHash,
		PeriodStart:    snapshot.PeriodStart,
		PeriodEnd:      snapshot.PeriodEnd,
		Coverage:       string(snapshot.Coverage),
		Dimensions:     dimensions,
		Reason:         strings.Join(reasons, "; "),
		ReportRef:      target.ReportRef,
		ReportHash:     target.ReportHash,
	}
}

// parseDate 解析规范写法的 `YYYY-MM-DD`（不接受时区、不接受非规范写法）。
func parseDate(field, value string) (time.Time, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return time.Time{}, fmt.Errorf("%w: %s 必填（周期不能留空）", ErrInvalidRequest, field)
	}
	parsed, err := time.Parse(dateLayout, value)
	if err != nil || parsed.Format(dateLayout) != value {
		return time.Time{}, fmt.Errorf("%w: %s=%q 必须是规范写法的 YYYY-MM-DD", ErrInvalidRequest, field, value)
	}
	return parsed, nil
}
