package queue

// B2（2026-12-01）· 证据包的三态组装。
//
// 读面只回答「账本拥有的证据各自是什么状态」，三态逐类给：
//   - `present`：有行，且载荷里的报告坐标与内容指纹都读得出来；
//   - `absent`：查询成功，但账本里没有这一类行（换谁来读也没有）；
//   - `unavailable`：这次读不到 —— 账本本身失败，或行存在但坐标残缺。
//
// 三条纪律：
//  1. **不许用 200 + 空数组表示「没有」**：包恒为每一类给出条目（`Pack.Validate` 拒空）；
//  2. `absent` 与 `unavailable` 不得互借：前者意味着「补做也没用」，后者意味着「重试
//     或修连接」；合并会让调用方要么误补做、要么误拒晋级；
//  3. 只给账本拥有的两类（`shadow_comparison` / `oos`）。`strategy_identity` 来自 core
//     的 `run_provenance`、`v1_elements` 只有文件报告 —— 本仓**不得**用 `absent`
//     冒充「我们没有那份证据」，它们由 core 在自己的读取面上合并（B3）。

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
		pack.Items = append(pack.Items, packItemOf(class.Class, latestEvidenceOf(rows, class.Kind)))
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
func packItemOf(class evidence.Class, row *EvidenceRecord) evidence.PackItem {
	if row == nil {
		return evidence.PackItem{
			Class:  class,
			Status: evidence.StatusAbsent,
			Reason: "账本中该 run 没有这一类证据",
		}
	}
	ref, hash, err := reportCoordinateOf(row.Payload)
	if err != nil {
		return evidence.PackItem{
			Class:  class,
			Status: evidence.StatusUnavailable,
			Reason: "账本行存在但报告坐标不可读：" + err.Error(),
		}
	}
	return evidence.PackItem{Class: class, Status: evidence.StatusPresent, Ref: ref, Hash: hash}
}

// reportCoordinateOf 从证据载荷里取出报告坐标与内容指纹。
//
// 只认 `scheme://` 的坐标：裸字符串在写入侧已被拒，这里再判一次是因为历史行可能
// 早于那条校验 —— 读面宁可报 unavailable，也不把一个字符串当成可寻址证据。
func reportCoordinateOf(payload json.RawMessage) (string, string, error) {
	var raw struct {
		ReportRef  string `json:"report_ref"`
		ReportHash string `json:"report_hash"`
	}
	if err := json.Unmarshal(payload, &raw); err != nil {
		return "", "", fmt.Errorf("payload 不是合法 JSON：%v", err)
	}
	ref := strings.TrimSpace(raw.ReportRef)
	hash := strings.TrimSpace(raw.ReportHash)
	if ref == "" || hash == "" {
		return "", "", fmt.Errorf("缺 report_ref 或 report_hash")
	}
	if !strings.Contains(ref, "://") {
		return "", "", fmt.Errorf("report_ref 不是可寻址坐标：%q", raw.ReportRef)
	}
	return ref, hash, nil
}
