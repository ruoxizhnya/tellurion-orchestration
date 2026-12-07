package httpapi

// B2（2026-12-01）· 证据包读面：`GET /api/runs/{id}/evidence-pack`。
//
// 逐类回答 `present` / `absent` / `unavailable`（形状由
// `tellurion-contracts/evidence.Pack` 钉住）。本层只做最后一步：
//
//   - 任一类 `unavailable` ⇒ **整体 503**，响应体仍带全部条目（哪一类读不到、为什么）；
//   - 全部可判定 ⇒ 200，条目里 `absent` 也是一个明确结论；
//   - **禁止** 200 + 空数组表示「没有」：`BuildEvidencePack` 恒为每一类给条目，
//     `Pack.Validate` 也拒空 items —— 两条腿任一被改坏都会在用例里红。
//
// 只覆盖账本拥有的两类（`shadow_comparison` / `oos_conclusion`）。`strategy_identity`
// 与 `v1_elements` 不属于本仓的账本，本端点**不**给它们 absent（那会把「我们没有这份
// 证据」说成「这份证据不存在」），合并由 core 在 B3 的读取面上完成。

import (
	"fmt"
	"net/http"
	"strings"

	"github.com/ruoxizhnya/tellurion-contracts/evidence"

	"tellurion-orchestration/internal/queue"
	"tellurion-orchestration/internal/research"
)

// evidencePackBody 是读面的响应体。
//
// 503 时仍返回完整 `items`（逐类说明读不到什么），并附 `error` / `code` 便于调用方
// 区分「服务端没读成」（503）与「确实没有证据」（200 + 该类 absent）。
type evidencePackBody struct {
	RunID string              `json:"run_id"`
	Items []evidence.PackItem `json:"items"`
	// Registration 是 M0 出口 #4 的 registration 标记（additive；503 分支同样带）。
	Registration research.Registration `json:"registration"`
	Error        string                `json:"error,omitempty"`
	Code         string                `json:"code,omitempty"`
}

// serveEvidencePack 见 docs/api-schema.md §1「证据包（三态）」。
func (s *Server) serveEvidencePack(w http.ResponseWriter, r *http.Request, runID string) {
	job, err := s.q.Get(r.Context(), runID)
	if err != nil {
		writeError(w, err)
		return
	}
	pack := queue.BuildEvidencePack(r.Context(), s.evidence, runID)
	// 自检：形状不自洽（空 items / 状态与字段互斥被破坏）说明组装腿坏了，
	// 这时候不能把半成品当读面结果发出去。
	if err := pack.Validate(); err != nil {
		writeError(w, fmt.Errorf("evidence pack 自检失败: %w", err))
		return
	}

	registration := s.registrationOf(r.Context(), job.ID, job.ParentJobID)
	unavailable := unavailableClasses(pack)
	if len(unavailable) > 0 {
		writeJSON(w, http.StatusServiceUnavailable, evidencePackBody{
			RunID:        runID,
			Items:        pack.Items,
			Registration: registration,
			Error:        "证据读不到：" + strings.Join(unavailable, "、"),
			Code:         "evidence_unavailable",
		})
		return
	}
	writeJSON(w, http.StatusOK, evidencePackBody{RunID: runID, Items: pack.Items, Registration: registration})
}

// unavailableClasses 列出 `unavailable` 的类别名（保持包内顺序，便于稳定报文）。
func unavailableClasses(pack evidence.Pack) []string {
	var out []string
	for _, item := range pack.Items {
		if item.Status == evidence.StatusUnavailable {
			out = append(out, string(item.Class))
		}
	}
	return out
}
