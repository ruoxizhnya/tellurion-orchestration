package httpapi

// B2（2026-12-01）· 证据包读面的三态判据。
//
// 钉住三条（每条都是「把三态揉在一起就红」）：
//  1. 没有证据 ⇒ 200，且逐类 `absent`（**不是**空数组、也**不是** unavailable）；
//  2. 有证据 ⇒ 200，且逐类 `present` 带 ref + hash；
//  3. 读不到 ⇒ **503**（不是 200 + 空数组），且逐类说明读不到什么；
//     行存在但坐标残缺同样算 `unavailable`，不得降级成 absent。
//
// 另钉：`strategy_identity` / `v1_elements` 不归本仓账本，本端点不得替它们报 absent。

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ruoxizhnya/tellurion-contracts/evidence"

	"tellurion-orchestration/internal/queue"
)

// stubEvidenceStore 只实现读面：其余方法留空，被调用即 panic（用例不该走到）。
type stubEvidenceStore struct {
	queue.EvidenceStore
	rows []*queue.EvidenceRecord
	err  error
}

func (s stubEvidenceStore) ListEvidence(ctx context.Context, runID string) ([]*queue.EvidenceRecord, error) {
	if s.err != nil {
		return nil, s.err
	}
	return s.rows, nil
}

func newPackServer(t *testing.T, store queue.EvidenceStore) (*Server, string) {
	t.Helper()
	m := queue.NewMemory(queue.MemoryOptions{Now: func() time.Time { return baseTime }})
	s := New(m, WithAuthorizer(allowAllAuthorizer{}), WithEvidence(store))
	runID := submitJob(t, s, "b2-evidence-pack", runSpecA)
	return s, runID
}

type packResponse struct {
	RunID string              `json:"run_id"`
	Items []evidence.PackItem `json:"items"`
	Error string              `json:"error"`
	Code  string              `json:"code"`
}

func getPack(t *testing.T, s *Server, runID string) (int, packResponse, string) {
	t.Helper()
	code, body := do(t, s, "GET", "/api/runs/"+runID+"/evidence-pack", "")
	var parsed packResponse
	if err := json.Unmarshal([]byte(body), &parsed); err != nil {
		t.Fatalf("响应不是证据包：%v\n%s", err, body)
	}
	return code, parsed, body
}

func itemsByClass(pack packResponse) map[evidence.Class]evidence.PackItem {
	out := make(map[evidence.Class]evidence.PackItem, len(pack.Items))
	for _, item := range pack.Items {
		out[item.Class] = item
	}
	return out
}

func TestEvidencePack_AbsentIsAbsentNotUnavailable(t *testing.T) {
	s, runID := newPackServer(t, stubEvidenceStore{})
	code, pack, body := getPack(t, s, runID)
	if code != 200 {
		t.Fatalf("没有证据时 status = %d, want 200（body %s）", code, body)
	}
	if len(pack.Items) == 0 {
		t.Fatalf("逐类条目不得为空：空数组无法区分「没有」与「读不到」（body %s）", body)
	}
	items := itemsByClass(pack)
	for _, class := range []evidence.Class{evidence.ClassShadowComparison, evidence.ClassOOSConclusion} {
		item, ok := items[class]
		if !ok {
			t.Fatalf("缺 %s 条目（body %s）", class, body)
		}
		if item.Status != evidence.StatusAbsent {
			t.Fatalf("%s status = %q, want absent（把「确实没有」说成读不到会让调用方白等重试）", class, item.Status)
		}
		if item.Ref != "" || item.Hash != "" {
			t.Fatalf("%s absent 不得带坐标：%+v", class, item)
		}
		if strings.TrimSpace(item.Reason) == "" {
			t.Fatalf("%s absent 必须写明理由：%+v", class, item)
		}
	}
	if strings.TrimSpace(pack.Error) != "" || pack.Code != "" {
		t.Fatalf("200 不应带错误字段：%+v", pack)
	}
	// 不属于本仓账本的两类不得被冒充成 absent。
	for _, class := range []evidence.Class{evidence.ClassStrategyIdentity, evidence.ClassV1Elements} {
		if _, ok := items[class]; ok {
			t.Fatalf("%s 不归账本所有，本端点不得替它给结论（body %s）", class, body)
		}
	}
}

func TestEvidencePack_PresentCarriesCoordinates(t *testing.T) {
	store := stubEvidenceStore{rows: []*queue.EvidenceRecord{
		{Kind: queue.EvidenceKindShadowComparison, Payload: json.RawMessage(`{"candidate_run_id":"run-1","report_ref":"analytics://shadow-reports/reg-1","report_hash":"` + repeatHex('a') + `"}`)},
		{Kind: queue.EvidenceKindOOS, Payload: json.RawMessage(`{"candidate_run_id":"run-1","report_ref":"core://walkforward/report-1","report_hash":"` + repeatHex('b') + `"}`)},
	}}
	s, runID := newPackServer(t, store)
	code, pack, body := getPack(t, s, runID)
	if code != 200 {
		t.Fatalf("有证据时 status = %d, want 200（body %s）", code, body)
	}
	items := itemsByClass(pack)
	if got := items[evidence.ClassShadowComparison]; got.Status != evidence.StatusPresent ||
		got.Ref != "analytics://shadow-reports/reg-1" || got.Hash != repeatHex('a') {
		t.Fatalf("影子对照应 present 且带坐标：%+v", got)
	}
	if got := items[evidence.ClassOOSConclusion]; got.Status != evidence.StatusPresent ||
		got.Ref != "core://walkforward/report-1" || got.Hash != repeatHex('b') {
		t.Fatalf("样本外结论应 present 且带坐标：%+v", got)
	}
}

func TestEvidencePack_LedgerDownIs503NotAbsent(t *testing.T) {
	s, runID := newPackServer(t, stubEvidenceStore{err: errors.New("ledger unreachable")})
	code, pack, body := getPack(t, s, runID)
	if code != 503 {
		t.Fatalf("账本读不到时 status = %d, want 503（把它当 absent 会让闸门以为「没证据」）（body %s）", code, body)
	}
	if pack.Code != "evidence_unavailable" {
		t.Fatalf("503 的 code = %q, want evidence_unavailable（body %s）", pack.Code, body)
	}
	if len(pack.Items) == 0 {
		t.Fatalf("503 也必须逐类说明读不到什么，不得返回空数组（body %s）", body)
	}
	if !strings.Contains(pack.Error, "shadow_comparison") || !strings.Contains(pack.Error, "oos_conclusion") {
		t.Fatalf("503 的 error 应点名读不到的类别，实际 %q", pack.Error)
	}
	for _, item := range pack.Items {
		if item.Status != evidence.StatusUnavailable {
			t.Fatalf("%s status = %q, want unavailable", item.Class, item.Status)
		}
		if item.Ref != "" || item.Hash != "" {
			t.Fatalf("%s unavailable 不得带半读的坐标：%+v", item.Class, item)
		}
	}
}

func TestEvidencePack_HalfReadRowIsUnavailable(t *testing.T) {
	// 行存在但缺 report_ref：这是「有但读不到」，既不是 present 也不是 absent。
	store := stubEvidenceStore{rows: []*queue.EvidenceRecord{
		{Kind: queue.EvidenceKindShadowComparison, Payload: json.RawMessage(`{"candidate_run_id":"run-1"}`)},
	}}
	s, runID := newPackServer(t, store)
	code, pack, body := getPack(t, s, runID)
	if code != 503 {
		t.Fatalf("坐标残缺时 status = %d, want 503（body %s）", code, body)
	}
	items := itemsByClass(pack)
	if got := items[evidence.ClassShadowComparison]; got.Status != evidence.StatusUnavailable {
		t.Fatalf("坐标残缺应 unavailable，实际 %+v", got)
	}
	// 未被影响的类仍是 absent —— 一个类读不到不得污染另一类的结论。
	if got := items[evidence.ClassOOSConclusion]; got.Status != evidence.StatusAbsent {
		t.Fatalf("另一类应保持 absent，实际 %+v", got)
	}
}
