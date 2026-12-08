package queue

// `kind=actual_vs_expected` 的载荷形状与校验（V3 M3b T10，设计 §4.4 / D-7）。
//
// 为什么是**摘要**而不是整份快照：快照的权威在 core 的只读端点（`monitor.ActualVsExpected`，
// 两个派生指纹由内容算出）；把全量复制进 `run_evidence` 就是第二本快照账（设计 D-7
// 禁止）。这里只留「哪份快照、哪一个周期、五维各自什么状态、缺输入为什么」——
// 读的人据此能回到快照本体，却没法把摘要当成快照本身来消费。
//
// 主体是**策略定义**（`subject_kind=definition`）：快照按 `definition_hash` + 周期查，
// 挂在某条 backtest run 上会伪造出一条不相干的主体关系。

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	cdualrun "github.com/ruoxizhnya/tellurion-contracts/dualrun"
	cmonitor "github.com/ruoxizhnya/tellurion-contracts/monitor"
)

// ActualVsExpectedDimension 是一维的状态摘要（只有状态，不带数值 —— 数值在快照本体里）。
type ActualVsExpectedDimension struct {
	// Name 是维度名（五值闭集，与 `dualrun.Dimension` 同一张词表）。
	Name string `json:"name"`
	// Status 是该维状态（present / absent / unavailable）。
	Status string `json:"status"`
}

// ActualVsExpectedEvidence 是 `run.run_evidence(kind=actual_vs_expected)` 的载荷。
//
// 字段是**证据坐标**，不是快照副本：两个派生指纹指回 core 的快照本体；五维只留状态；
// `reason` 只在 `coverage=unavailable` 时必填（缺输入必须说明为什么）。
type ActualVsExpectedEvidence struct {
	SnapshotID     string                      `json:"snapshot_id"`
	ContentHash    string                      `json:"content_hash"`
	DefinitionHash string                      `json:"definition_hash"`
	PeriodStart    string                      `json:"period_start"`
	PeriodEnd      string                      `json:"period_end"`
	Coverage       string                      `json:"coverage"`
	Dimensions     []ActualVsExpectedDimension `json:"dimensions"`
	Reason         string                      `json:"reason,omitempty"`
	ReportRef      string                      `json:"report_ref,omitempty"`
	ReportHash     string                      `json:"report_hash,omitempty"`
}

// validateActualVsExpectedPayload 钉住五项坐标 + 两个派生指纹 + 五维状态 + 可选报告坐标。
//
// 判据（每一项都决定「这份摘要还能不能指回快照」）：
//   - `snapshot_id` 32 位小写 hex、`content_hash` / `definition_hash` 64 位小写 hex；
//   - `period_start` / `period_end` 是规范 `YYYY-MM-DD` 且不反向；
//   - `coverage` 三值闭集；`dimensions` **恰好 5 条**、名字升序、名字与状态都在闭集内
//     （缺维是组装腿 bug，不是 absent）；
//   - `coverage=unavailable` 必须带 `reason`（缺输入不得静默）；
//   - `report_ref` / `report_hash` 同生共死，ref 必须是 `scheme://` 可寻址坐标。
func validateActualVsExpectedPayload(subjectID string, obj map[string]json.RawMessage) error {
	raw, err := json.Marshal(obj)
	if err != nil {
		return fmt.Errorf("%w: actual_vs_expected 编码失败：%v", ErrInvalidInput, err)
	}
	var payload ActualVsExpectedEvidence
	if err := json.Unmarshal(raw, &payload); err != nil {
		return fmt.Errorf("%w: actual_vs_expected 载荷与形状不符：%v", ErrInvalidInput, err)
	}
	if strings.TrimSpace(payload.DefinitionHash) != subjectID {
		return fmt.Errorf("%w: payload definition_hash %q does not match evidence subject %q",
			ErrInvalidInput, payload.DefinitionHash, subjectID)
	}
	if err := requireHexIdentity("snapshot_id", payload.SnapshotID, 32); err != nil {
		return err
	}
	if err := requireHexIdentity("content_hash", payload.ContentHash, 64); err != nil {
		return err
	}
	if err := requireHexIdentity("definition_hash", payload.DefinitionHash, 64); err != nil {
		return err
	}
	start, err := requireDate("period_start", payload.PeriodStart)
	if err != nil {
		return err
	}
	end, err := requireDate("period_end", payload.PeriodEnd)
	if err != nil {
		return err
	}
	if end.Before(start) {
		return fmt.Errorf("%w: period_end=%q 早于 period_start=%q", ErrInvalidInput, payload.PeriodEnd, payload.PeriodStart)
	}
	if !cmonitor.Coverage(payload.Coverage).Valid() {
		return fmt.Errorf("%w: coverage %q 不在三值内（complete / incomplete / unavailable）", ErrInvalidInput, payload.Coverage)
	}
	if len(payload.Dimensions) != 5 {
		return fmt.Errorf("%w: dimensions 必须恰好 5 条，得到 %d 条（缺维是组装腿 bug，不是 absent）",
			ErrInvalidInput, len(payload.Dimensions))
	}
	for i, dimension := range payload.Dimensions {
		if !cdualrun.Dimension(dimension.Name).Valid() {
			return fmt.Errorf("%w: dimensions[%d].name=%q 不在五维内", ErrInvalidInput, i, dimension.Name)
		}
		if !cmonitor.DimensionStatus(dimension.Status).Valid() {
			return fmt.Errorf("%w: dimensions[%d].status=%q 不在三值内（present / absent / unavailable）",
				ErrInvalidInput, i, dimension.Status)
		}
		if i > 0 && payload.Dimensions[i-1].Name >= dimension.Name {
			return fmt.Errorf("%w: dimensions 必须按 name 升序且不重复：第 %d 条 %q 不小于第 %d 条 %q",
				ErrInvalidInput, i-1, payload.Dimensions[i-1].Name, i, dimension.Name)
		}
	}
	if payload.Coverage == string(cmonitor.CoverageUnavailable) && strings.TrimSpace(payload.Reason) == "" {
		return fmt.Errorf("%w: coverage=unavailable 时 reason 必填（缺输入必须说明为什么）", ErrInvalidInput)
	}
	if (payload.ReportRef == "") != (payload.ReportHash == "") {
		return fmt.Errorf("%w: report_ref 与 report_hash 必须同生共死", ErrInvalidInput)
	}
	if payload.ReportRef != "" {
		if !strings.Contains(payload.ReportRef, "://") {
			return fmt.Errorf("%w: report_ref=%q 必须是可寻址坐标（scheme://...）", ErrInvalidInput, payload.ReportRef)
		}
		if err := requireHexIdentity("report_hash", payload.ReportHash, 64); err != nil {
			return err
		}
	}
	return nil
}

// requireLowerHex 校验「小写 hex + 定长」的身份字段。
func requireHexIdentity(field, value string, length int) error {
	if value == "" {
		return fmt.Errorf("%w: %s 必填（身份缺失即拒）", ErrInvalidInput, field)
	}
	if len(value) != length {
		return fmt.Errorf("%w: %s 必须是 %d 位小写 hex，得到 %d 位 %q", ErrInvalidInput, field, length, len(value), value)
	}
	for i := 0; i < len(value); i++ {
		c := value[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return fmt.Errorf("%w: %s 必须是 %d 位小写 hex，第 %d 位 %q 不合法", ErrInvalidInput, field, length, i, string(c))
		}
	}
	return nil
}

// requireDate 解析规范写法的 `YYYY-MM-DD`。
func requireDate(field, value string) (time.Time, error) {
	if strings.TrimSpace(value) == "" {
		return time.Time{}, fmt.Errorf("%w: %s 必填（日期不能留空）", ErrInvalidInput, field)
	}
	parsed, err := time.Parse(monitorDateLayout, value)
	if err != nil || parsed.Format(monitorDateLayout) != value {
		return time.Time{}, fmt.Errorf("%w: %s=%q 必须是规范写法的 YYYY-MM-DD", ErrInvalidInput, field, value)
	}
	return parsed, nil
}

// monitorDateLayout 是五维快照的周期口径（`YYYY-MM-DD`，不带时区）。
const monitorDateLayout = "2006-01-02"
