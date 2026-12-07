package queue

// B2（2026-12-01）· 证据包的三态组装。
//
// 读面只回答「账本拥有的证据各自是什么状态」，三态逐类给：
//   - `present`：有行，且载荷里的报告坐标与内容指纹都读得出来；
//   - `absent`：查询成功，但账本里没有这一类行（换谁来读也没有）；
//   - `unavailable`：这次读不到 —— 账本本身失败，或行存在但坐标残缺。
//
// 命题三（B4，2026-12-01）：`present` 必须带结论本体。只有坐标的证据喂不动闸门 ——
// `ref` 说「报告在哪」，`complete` / `basis` / `metrics_*` / `passed` / 版本绑定才说
// 「做完没有、几条没过、通过没有、是哪一版策略」。缺字段的行降级成 `unavailable` 并点名。
//
// 三条纪律：
//  1. **不许用 200 + 空数组表示「没有」**：包恒为每一类给出条目（`Pack.Validate` 拒空）；
//  2. `absent` 与 `unavailable` 不得互借：前者意味着「补做也没用」，后者意味着「重试
//     或修连接」；合并会让调用方要么误补做、要么误拒晋级；
//  3. 只给账本拥有的两类（`shadow_comparison` / `oos`）。`strategy_identity` 来自 core
//     的 `run_provenance`、`v1_elements` 只有文件报告 —— 本仓**不得**用 `absent`
//     冒充「我们没有那份证据」，它们由 core 在自己的读取面上合并（B3）。
//
// V3 M2 T2（2026-12-07）起本文件还导出 `EvidenceItemOf`：同一份「载荷 → 三态条目」
// 折法给**策略级** bundle 复用（多出三类策略级报告）。run 级 `Pack` 的类目**不变**
// —— bundle 专有类目进 run 包会被契约 `Pack.Validate` 点名拒绝。

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/ruoxizhnya/tellurion-contracts/evidence"
)

// evidencePackClass 是「账本类别 → 契约类别 + 账本 kind」的映射。
type evidencePackClass struct {
	Class evidence.Class
	Kind  EvidenceKind
}

// EvidencePackClasses 是账本拥有、可给三态的证据类别（冻结顺序即响应顺序）。
//
// 加类必须同时有：账本里有对应 kind、有生产者在写完时校验、以及在 ADR 0007 里
// 登记「为什么这一类由 orchestration 答」。当前只有 B1 的两类。
var EvidencePackClasses = []evidencePackClass{
	{Class: evidence.ClassShadowComparison, Kind: EvidenceKindShadowComparison},
	{Class: evidence.ClassOOSConclusion, Kind: EvidenceKindOOS},
}

// BuildEvidencePack 组装证据包（不返回 error：读不到就是 unavailable 逐类记账）。
//
// 为什么不把读账错误当函数错误抛出：错误一抛，调用方只能选择「整个响应 500」或
// 「吞掉当成空」——前者丢掉了「哪一类读不到」，后者正是要禁止的降级。三态把它
// 变成响应体的一部分，HTTP 层再据「有无 unavailable」决定 503。
func BuildEvidencePack(ctx context.Context, store EvidenceStore, runID string) evidence.Pack {
	pack := evidence.Pack{RunID: runID}
	rows, err := store.ListEvidence(ctx, runID)
	if err != nil {
		reason := "账本读取失败：" + err.Error()
		for _, class := range EvidencePackClasses {
			pack.Items = append(pack.Items, evidence.PackItem{
				Class:  class.Class,
				Status: evidence.StatusUnavailable,
				Reason: reason,
			})
		}
		return pack
	}
	for _, class := range EvidencePackClasses {
		pack.Items = append(pack.Items, packItemOf(class.Class, latestEvidenceOf(rows, class.Kind), runID))
	}
	return pack
}

// latestEvidenceOf 取该类最新的一行（账本只追加：同类多条时最后一条是最新结论）。
//
// 只取一条：把两次结论拼成一条会让「这次到底过没过」变成多个答案。
func latestEvidenceOf(rows []*EvidenceRecord, kind EvidenceKind) *EvidenceRecord {
	var latest *EvidenceRecord
	for _, row := range rows {
		if row.Kind == kind {
			latest = row
		}
	}
	return latest
}

// packItemOf 把一行证据折成三态条目。
//
// B4（2026-12-01）起 present 必须带**结论本体**：只有 ref/hash 的证据喂不动闸门
// （闸门要 complete / basis / metrics / passed / 版本绑定）。解不出结论、或缺字段
// 的行一律降级成 `unavailable` 并点名缺哪项 —— 不降级成 absent（行确实存在），
// 也不补默认值（补了就等于替账本断言「做完了/通过了」）。
func packItemOf(class evidence.Class, row *EvidenceRecord, runID string) evidence.PackItem {
	if row == nil {
		return evidence.PackItem{
			Class:  class,
			Status: evidence.StatusAbsent,
			Reason: "账本中该 run 没有这一类证据",
		}
	}
	item, err := conclusionItemOf(class, row.Payload, runID)
	if err != nil {
		return evidence.PackItem{
			Class:  class,
			Status: evidence.StatusUnavailable,
			Reason: "账本行存在但结论不可读：" + err.Error(),
		}
	}
	return item
}

// EvidenceItemOf 把一条账本载荷折成「三态条目 + 结论本体」（run 级包与策略级 bundle 共用）。
//
// `runID` 是这一行的主体 run（shadow / oos 的结论要自洽比对）。
// `definitionHash` 是**聚合主体**（bundle）的策略定义身份；三类策略级报告（M2 T2）
// 必须逐字等于它 —— 不等的行属于「另一版策略的报告」，不得冒充这一版的结论，
// 因此折不成 present（调用方把它记成 `unavailable` 并点名，不降级成 absent）。
//
// 只接受账本拥有的 5 类；`strategy_identity` / `trial_counts` 不是账本行，调用方自己造。
func EvidenceItemOf(class evidence.Class, payload json.RawMessage, definitionHash, runID string) (evidence.PackItem, error) {
	switch class {
	case evidence.ClassShadowComparison, evidence.ClassOOSConclusion:
		return conclusionItemOf(class, payload, runID)
	case evidence.ClassBatchEventDiff:
		var p BatchEventDiffPayload
		if err := json.Unmarshal(payload, &p); err != nil {
			return evidence.PackItem{}, fmt.Errorf("payload 不是合法 JSON：%v", err)
		}
		return reportItemOf(class, reportPayload(p), definitionHash)
	case evidence.ClassInvestmentValidation:
		var p InvestmentValidationPayload
		if err := json.Unmarshal(payload, &p); err != nil {
			return evidence.PackItem{}, fmt.Errorf("payload 不是合法 JSON：%v", err)
		}
		return reportItemOf(class, reportPayload(p), definitionHash)
	case evidence.ClassTechnicalValidation:
		var p TechnicalValidationPayload
		if err := json.Unmarshal(payload, &p); err != nil {
			return evidence.PackItem{}, fmt.Errorf("payload 不是合法 JSON：%v", err)
		}
		return reportItemOf(class, reportPayload(p), definitionHash)
	default:
		return evidence.PackItem{}, fmt.Errorf("class %s 不归本账本所有", class)
	}
}

// reportItemOf 把三类策略级报告的载荷折成 present 条目。
//
// 判据与写入侧同一份（`Validate`），再加一条**聚合侧**比对：行的 `definition_hash`
// 必须等于 bundle 的 `definition_hash`。写入口已经拦过一道，这里再拦是因为账本里
// 可能有手工补录 / 旧版本写入的行 —— 读面不得替它们把身份「对上台」。
func reportItemOf(class evidence.Class, p reportPayload, definitionHash string) (evidence.PackItem, error) {
	if err := validateReportPayload(string(class), p, conclusionsOf(class)); err != nil {
		return evidence.PackItem{}, err
	}
	if strings.TrimSpace(definitionHash) != "" && p.DefinitionHash != strings.TrimSpace(definitionHash) {
		return evidence.PackItem{}, fmt.Errorf("报告绑定的定义身份 %s 与聚合主体 %s 不一致（不得拿别的策略版本的报告当自己的结论）",
			p.DefinitionHash, definitionHash)
	}
	item := evidence.PackItem{
		Class:  class,
		Status: evidence.StatusPresent,
		Ref:    strings.TrimSpace(p.ReportRef),
		Hash:   strings.TrimSpace(p.ReportHash),
	}
	if err := item.Validate(); err != nil {
		return evidence.PackItem{}, err
	}
	return item, nil
}

// conclusionsOf 返回某类报告接受的结论闭集（与写入侧同一词表）。
func conclusionsOf(class evidence.Class) []string {
	if class == evidence.ClassBatchEventDiff {
		return diffConclusions
	}
	return reviewConclusions
}

// conclusionItemOf 把账本载荷解码成「坐标 + 结论本体」。
//
// 校验用契约的 `ValidateConclusion(runID)`：报告坐标与结论必须自洽，而且
// 结论里的候选 run 必须就是本行主体 —— 拿别人的结论配自己的坐标是最容易混过去的伪造。
func conclusionItemOf(class evidence.Class, payload json.RawMessage, runID string) (evidence.PackItem, error) {
	switch class {
	case evidence.ClassShadowComparison:
		var shadow evidence.ShadowComparisonPayload
		if err := json.Unmarshal(payload, &shadow); err != nil {
			return evidence.PackItem{}, fmt.Errorf("payload 不是合法 JSON：%v", err)
		}
		item := evidence.PackItem{
			Class:  class,
			Status: evidence.StatusPresent,
			Ref:    strings.TrimSpace(shadow.ReportRef),
			Hash:   strings.TrimSpace(shadow.ReportHash),
			Shadow: &shadow,
		}
		if err := item.ValidateConclusion(runID); err != nil {
			return evidence.PackItem{}, err
		}
		return item, nil
	case evidence.ClassOOSConclusion:
		var oos evidence.OOSPayload
		if err := json.Unmarshal(payload, &oos); err != nil {
			return evidence.PackItem{}, fmt.Errorf("payload 不是合法 JSON：%v", err)
		}
		item := evidence.PackItem{
			Class:  class,
			Status: evidence.StatusPresent,
			Ref:    strings.TrimSpace(oos.ReportRef),
			Hash:   strings.TrimSpace(oos.ReportHash),
			OOS:    &oos,
		}
		if err := item.ValidateConclusion(runID); err != nil {
			return evidence.PackItem{}, err
		}
		return item, nil
	default:
		return evidence.PackItem{}, fmt.Errorf("class %s 不归本账本所有", class)
	}
}
