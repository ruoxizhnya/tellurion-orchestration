package queue

// V3 M2 T2 · 三类策略级报告证据的载荷与入账判据（2026-12-07）。
//
// 钉住四件事：
//  1. 三类载荷的形状校验（必填 / 可寻址坐标 / 64 hex / completed / 结论闭集）；
//  2. `EvidenceItemOf` 把报告行折成 present，且**绑定别人的定义**的行折不成
//     present（聚合侧防伪：读面不得替手工补录的行把身份「对上台」）；
//  3. `RecordReportEvidence` 对三类 kind 的幂等语义与既有报告证据一致
//     （首写 created=true，同载荷重投 created=false）；
//  4. run 级 `BuildEvidencePack` 的类目不变（bundle 专有类不进 run 包）。

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/ruoxizhnya/tellurion-contracts/evidence"
)

const (
	testDef    = "1111111111111111111111111111111111111111111111111111111111111111"
	foreignDef = "2222222222222222222222222222222222222222222222222222222222222222"
	testHash   = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
)

func diffReportBody(def string) string {
	return `{"report_ref":"analytics://diff/r1","report_hash":"` + testHash + `",` +
		`"conclusion":"inconsistent_attributed","completed":true,"definition_hash":"` + def + `"}`
}

func reviewReportBody(kind string) string {
	return `{"report_ref":"analytics://` + kind + `/r1","report_hash":"` + testHash + `",` +
		`"conclusion":"approved","completed":true,"definition_hash":"` + testDef + `"}`
}

func TestStrategyReportPayloadValidation(t *testing.T) {
	if err := validateBatchEventDiffPayload(json.RawMessage(diffReportBody(testDef))); err != nil {
		t.Fatalf("合法 diff 载荷被拒：%v", err)
	}
	if err := validateInvestmentValidationPayload(json.RawMessage(reviewReportBody("investment_validation"))); err != nil {
		t.Fatalf("合法 investment 载荷被拒：%v", err)
	}
	if err := validateTechnicalValidationPayload(json.RawMessage(reviewReportBody("technical_validation"))); err != nil {
		t.Fatalf("合法 technical 载荷被拒：%v", err)
	}

	cases := []struct {
		name    string
		payload string
	}{
		{"缺 report_ref", `{"report_hash":"` + testHash + `","conclusion":"consistent","completed":true,"definition_hash":"` + testDef + `"}`},
		{"裸路径 ref", `{"report_ref":"analytics/diff/r1","report_hash":"` + testHash + `","conclusion":"consistent","completed":true,"definition_hash":"` + testDef + `"}`},
		{"hash 非 64 hex", `{"report_ref":"analytics://diff/r1","report_hash":"abc","conclusion":"consistent","completed":true,"definition_hash":"` + testDef + `"}`},
		{"definition_hash 缺失", `{"report_ref":"analytics://diff/r1","report_hash":"` + testHash + `","conclusion":"consistent","completed":true}`},
		{"半成品", `{"report_ref":"analytics://diff/r1","report_hash":"` + testHash + `","conclusion":"consistent","completed":false,"definition_hash":"` + testDef + `"}`},
		{"结论越界", `{"report_ref":"analytics://diff/r1","report_hash":"` + testHash + `","conclusion":"passed","completed":true,"definition_hash":"` + testDef + `"}`},
		{"diff 收复核结论", `{"report_ref":"analytics://diff/r1","report_hash":"` + testHash + `","conclusion":"approved","completed":true,"definition_hash":"` + testDef + `"}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := validateBatchEventDiffPayload(json.RawMessage(tc.payload)); !errors.Is(err, ErrInvalidInput) {
				t.Fatalf("err = %v, want ErrInvalidInput", err)
			}
		})
	}
	// 复核链同样拒 diff 结论。
	if err := validateInvestmentValidationPayload(json.RawMessage(
		`{"report_ref":"analytics://inv/r1","report_hash":"` + testHash + `","conclusion":"consistent","completed":true,"definition_hash":"` + testDef + `"}`)); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("investment 收到 diff 结论：%v, want ErrInvalidInput", err)
	}
}

func TestEvidenceItemOfReportClass(t *testing.T) {
	item, err := EvidenceItemOf(evidence.ClassBatchEventDiff,
		json.RawMessage(diffReportBody(testDef)), testDef, "run-1")
	if err != nil {
		t.Fatalf("EvidenceItemOf: %v", err)
	}
	if item.Status != evidence.StatusPresent ||
		item.Ref != "analytics://diff/r1" || item.Hash != testHash {
		t.Fatalf("item = %+v", item)
	}
	// 别人的定义：折不成 present（读面不替手工补录的行对身份）。
	_, err = EvidenceItemOf(evidence.ClassBatchEventDiff,
		json.RawMessage(diffReportBody(foreignDef)), testDef, "run-1")
	if err == nil || !strings.Contains(err.Error(), "不一致") {
		t.Fatalf("foreign def err = %v, want 点名不一致", err)
	}
	// run 级包类目冻结：bundle 专有类不进 run 包。
	if len(EvidencePackClasses) != 2 {
		t.Fatalf("EvidencePackClasses = %d, want 2（run 级包类目冻结）", len(EvidencePackClasses))
	}
}

func TestRecordReportEvidenceStrategyKinds(t *testing.T) {
	store := NewMemoryEvidence(nil)
	ctx := context.Background()
	kind := EvidenceKindBatchEventDiff
	payload := json.RawMessage(diffReportBody(testDef))

	first, created, err := RecordReportEvidence(ctx, store, "run-1", kind, payload)
	if err != nil || !created {
		t.Fatalf("首写 = %+v created=%v err=%v", first, created, err)
	}
	again, created, err := RecordReportEvidence(ctx, store, "run-1", kind, payload)
	if err != nil || created {
		t.Fatalf("幂等重投 created=%v err=%v", created, err)
	}
	if again.EvidenceID != first.EvidenceID {
		t.Fatalf("幂等重投返回了另一行：%s vs %s", again.EvidenceID, first.EvidenceID)
	}
	// 不同载荷 = 不同结论，允许追加（账本只追加，新结论是新事实）。
	changed := json.RawMessage(strings.Replace(diffReportBody(testDef),
		`"conclusion":"inconsistent_attributed"`, `"conclusion":"inconclusive"`, 1))
	if _, created, err := RecordReportEvidence(ctx, store, "run-1", kind, changed); err != nil || !created {
		t.Fatalf("变更载荷 created=%v err=%v", created, err)
	}
	// 非 report kind 不走这个口子。
	if _, _, err := RecordReportEvidence(ctx, store, "run-1", EvidenceKindReplay, payload); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("kind=replay err=%v, want ErrInvalidInput", err)
	}
}
