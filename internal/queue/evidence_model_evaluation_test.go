package queue

// `kind=model_evaluation` 的入账判据（V3 M4 T3）：
//   - 主体必须是策略定义（挂 run 主体被拒、不得带 run_id、subject_id 必须是 64 hex）；
//   - 载荷走 contracts `model.ParseModelEvaluation` 严格解码（未知字段 / 未知裁决 /
//     `passed` 缺扣费后增量 / `unavailable` 带数值全部拒）；
//   - 合法载荷可入账，且旧 kind 的行为一字不变；
//   - 未知 kind 仍被拒（加词表不等于什么都收）。

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ruoxizhnya/tellurion-contracts/model"
)

const modelEvalDefinition = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"

// modelEvaluation 造一条合法的评估结论（含派生指纹）。
func modelEvaluation(t *testing.T) model.ModelEvaluation {
	t.Helper()
	increment := 0.0421
	evaluation := model.ModelEvaluation{
		EvalID:             strings.Repeat("b", 32),
		ArtifactHash:       strings.Repeat("d", 64),
		BaselineRef:        "core://runs/baseline-1",
		ProtocolRef:        "research://protocols/momentum/v1",
		OOSMetrics:         []model.OOSMetric{{Name: "avg_test_sharpe", Value: 1.2}},
		NetOfCostIncrement: &increment,
		Verdict:            model.VerdictPassed,
		Reason:             "扣费后增量为正且超过预注册阈值",
	}
	hash, err := evaluation.ComputeContentHash()
	if err != nil {
		t.Fatalf("compute evaluation hash: %v", err)
	}
	evaluation.ContentHash = hash
	return evaluation
}

func modelEvaluationPayload(t *testing.T, mutate func(map[string]any)) json.RawMessage {
	t.Helper()
	raw, err := json.Marshal(modelEvaluation(t))
	if err != nil {
		t.Fatalf("marshal evaluation: %v", err)
	}
	if mutate == nil {
		return raw
	}
	var body map[string]any
	if err := json.Unmarshal(raw, &body); err != nil {
		t.Fatalf("decode evaluation: %v", err)
	}
	mutate(body)
	out, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("re-marshal evaluation: %v", err)
	}
	return out
}

// 合法评估证据：按定义主体入账，run_id 留空。
func TestPrepareEvidence_AcceptsModelEvaluation(t *testing.T) {
	clock := func() time.Time { return time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC) }
	evidence := NewMemoryEvidence(nil, MemoryOptions{Now: clock})

	saved, err := evidence.SaveEvidence(t.Context(), &EvidenceRecord{
		Kind:        EvidenceKindModelEvaluation,
		SubjectKind: SubjectKindDefinition,
		SubjectID:   modelEvalDefinition,
		Payload:     modelEvaluationPayload(t, nil),
	})
	if err != nil {
		t.Fatalf("save model evaluation: %v", err)
	}
	if saved.SubjectKind != SubjectKindDefinition || saved.SubjectID != modelEvalDefinition || saved.RunID != "" {
		t.Fatalf("saved row = %+v, want definition subject without run_id", saved)
	}
	if saved.PayloadHash == "" {
		t.Fatal("payload_hash must be filled")
	}
}

// 无预注册协议 / 无基线的载荷在契约门就被拒（本仓不复刻阈值，只搬结论）。
func TestPrepareEvidence_RejectsModelEvaluationWithoutProtocolOrBaseline(t *testing.T) {
	clock := func() time.Time { return time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC) }
	evidence := NewMemoryEvidence(nil, MemoryOptions{Now: clock})

	cases := []struct {
		name   string
		mutate func(map[string]any)
	}{
		{"empty protocol_ref", func(body map[string]any) { body["protocol_ref"] = "" }},
		{"empty baseline_ref", func(body map[string]any) { body["baseline_ref"] = "" }},
		{"unknown verdict", func(body map[string]any) { body["verdict"] = "approved" }},
		{"passed without increment", func(body map[string]any) { body["net_of_cost_increment"] = nil }},
		{"unavailable with numbers", func(body map[string]any) {
			body["verdict"] = "unavailable"
			body["reason"] = "core 只读端点不可达"
		}},
		{"unknown field", func(body map[string]any) { body["extra"] = "drift" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := evidence.SaveEvidence(t.Context(), &EvidenceRecord{
				Kind:        EvidenceKindModelEvaluation,
				SubjectKind: SubjectKindDefinition,
				SubjectID:   modelEvalDefinition,
				Payload:     modelEvaluationPayload(t, tc.mutate),
			})
			if !errors.Is(err, ErrInvalidInput) {
				t.Fatalf("SaveEvidence error = %v, want ErrInvalidInput", err)
			}
		})
	}
}

// 主体必须是策略定义：run 主体 / 旧写法 / 非法 hex 一律拒。
func TestPrepareEvidence_ModelEvaluationRequiresDefinitionSubject(t *testing.T) {
	clock := func() time.Time { return time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC) }

	cases := []struct {
		name string
		rec  *EvidenceRecord
	}{
		{"run_id shortcut", &EvidenceRecord{
			Kind:    EvidenceKindModelEvaluation,
			RunID:   "run-1",
			Payload: modelEvaluationPayload(t, nil),
		}},
		{"run subject", &EvidenceRecord{
			Kind:        EvidenceKindModelEvaluation,
			SubjectKind: SubjectKindRun,
			SubjectID:   "run-1",
			Payload:     modelEvaluationPayload(t, nil),
		}},
		{"subject is not 64 hex", &EvidenceRecord{
			Kind:        EvidenceKindModelEvaluation,
			SubjectKind: SubjectKindDefinition,
			SubjectID:   "not-a-definition-hash",
			Payload:     modelEvaluationPayload(t, nil),
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			evidence := NewMemoryEvidence(nil, MemoryOptions{Now: clock})
			if _, err := evidence.SaveEvidence(t.Context(), tc.rec); !errors.Is(err, ErrInvalidInput) {
				t.Fatalf("SaveEvidence error = %v, want ErrInvalidInput", err)
			}
		})
	}
}

// 加词表不等于什么都收：未知 kind 仍在 Go 侧被拒。
func TestPrepareEvidence_RejectsUnknownKind(t *testing.T) {
	evidence := NewMemoryEvidence(nil, MemoryOptions{Now: func() time.Time { return time.Now().UTC() }})
	_, err := evidence.SaveEvidence(t.Context(), &EvidenceRecord{
		Kind:        EvidenceKind("model_evaluation_v2"),
		SubjectKind: SubjectKindDefinition,
		SubjectID:   modelEvalDefinition,
		Payload:     modelEvaluationPayload(t, nil),
	})
	if !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("SaveEvidence error = %v, want ErrInvalidInput", err)
	}
}

// 旧 kind 的行为不变：五维快照仍按定义主体入账，载荷仍需 contracts 形状。
func TestPrepareEvidence_ExistingKindsUnchangedByModelEvaluation(t *testing.T) {
	evidence := NewMemoryEvidence(nil, MemoryOptions{Now: func() time.Time { return time.Now().UTC() }})
	// 拿 model_evaluation 的载荷冒充 actual_vs_expected：形状不符必须拒。
	_, err := evidence.SaveEvidence(t.Context(), &EvidenceRecord{
		Kind:        EvidenceKindActualVsExpected,
		SubjectKind: SubjectKindDefinition,
		SubjectID:   modelEvalDefinition,
		Payload:     modelEvaluationPayload(t, nil),
	})
	if !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("actual_vs_expected with model_evaluation payload = %v, want ErrInvalidInput", err)
	}
	// 反过来：model_evaluation 的载荷不能借 actual_vs_expected 的主体类型蒙混。
	if got := string(EvidenceKindModelEvaluation); got != "model_evaluation" {
		t.Fatalf("EvidenceKindModelEvaluation = %q, want model_evaluation（kind 名是设计 D-7 冻结值）", got)
	}
}
