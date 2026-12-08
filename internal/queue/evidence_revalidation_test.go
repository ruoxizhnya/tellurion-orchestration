package queue

// `kind=revalidation_trigger` 的入账判据（V3 M3c T13）：
//   - 主体必须是策略定义（挂 run 主体被拒、不得带 run_id）；
//   - 载荷走 contracts `lifecycle.ParseTrigger` 严格解码（带 `to` 直接拒）；
//   - 载荷的 definition_hash 必须等于证据主体；
//   - 合法载荷可入账，且不懂 business 语义（八类 / 三态词表由契约钉）。

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ruoxizhnya/tellurion-contracts/lifecycle"
)

const revalidationDefinition = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"

// revalidationTrigger 造一条合法的触发事件（含派生指纹）。
func revalidationTrigger(t *testing.T, definition string) lifecycle.Trigger {
	t.Helper()
	trigger := lifecycle.Trigger{
		TriggerID:      strings.Repeat("a", 32),
		DefinitionHash: definition,
		Kind:           lifecycle.TriggerSnapshotChanged,
		State:          lifecycle.TriggerNotFired,
		SourceRef:      "report://core/revalidation/snapshot_changed",
		ObservedAt:     "2026-12-08T09:00:00Z",
	}
	hash, err := trigger.ComputeHash()
	if err != nil {
		t.Fatalf("compute trigger hash: %v", err)
	}
	trigger.TriggerHash = hash
	return trigger
}

func revalidationPayload(t *testing.T, definition string, mutate func(map[string]any)) json.RawMessage {
	t.Helper()
	raw, err := json.Marshal(revalidationTrigger(t, definition))
	if err != nil {
		t.Fatalf("marshal trigger: %v", err)
	}
	if mutate == nil {
		return raw
	}
	var body map[string]any
	if err := json.Unmarshal(raw, &body); err != nil {
		t.Fatalf("decode trigger: %v", err)
	}
	mutate(body)
	out, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("re-marshal trigger: %v", err)
	}
	return out
}

// 合法触发证据：按定义主体入账，run_id 留空。
func TestPrepareEvidence_AcceptsRevalidationTrigger(t *testing.T) {
	clock := func() time.Time { return time.Date(2026, 12, 8, 9, 0, 0, 0, time.UTC) }
	evidence := NewMemoryEvidence(nil, MemoryOptions{Now: clock})

	saved, err := evidence.SaveEvidence(t.Context(), &EvidenceRecord{
		Kind:        EvidenceKindRevalidationTrigger,
		SubjectKind: SubjectKindDefinition,
		SubjectID:   revalidationDefinition,
		Payload:     revalidationPayload(t, revalidationDefinition, nil),
	})
	if err != nil {
		t.Fatalf("save revalidation trigger: %v", err)
	}
	if saved.SubjectKind != SubjectKindDefinition || saved.SubjectID != revalidationDefinition || saved.RunID != "" {
		t.Fatalf("saved row = %+v, want definition subject without run_id", saved)
	}
	if saved.PayloadHash == "" {
		t.Fatal("payload_hash must be filled")
	}
}

// 主体规则：缺主体 / 挂 run 主体 / 带 run_id 都拒。
func TestPrepareEvidence_RejectsRevalidationTriggerSubject(t *testing.T) {
	cases := []struct {
		name    string
		record  EvidenceRecord
		wantErr string
	}{
		{
			name:    "no subject at all",
			record:  EvidenceRecord{Kind: EvidenceKindRevalidationTrigger, Payload: revalidationPayload(t, revalidationDefinition, nil)},
			wantErr: "subject_kind",
		},
		{
			name: "run subject",
			record: EvidenceRecord{
				Kind: EvidenceKindRevalidationTrigger, RunID: "run-1",
				SubjectKind: SubjectKindRun, SubjectID: "run-1",
				Payload: revalidationPayload(t, revalidationDefinition, nil),
			},
			wantErr: "requires subject_kind",
		},
		{
			name: "definition subject carrying run_id",
			record: EvidenceRecord{
				Kind: EvidenceKindRevalidationTrigger, RunID: "run-1",
				SubjectKind: SubjectKindDefinition, SubjectID: revalidationDefinition,
				Payload: revalidationPayload(t, revalidationDefinition, nil),
			},
			wantErr: "must not carry run_id",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := tc.record
			err := PrepareEvidence(&rec)
			if !errors.Is(err, ErrInvalidInput) {
				t.Fatalf("err = %v, want ErrInvalidInput", err)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err = %q, want it to name %q", err, tc.wantErr)
			}
		})
	}
}

// 载荷判据：带 `to`（生命周期状态迁移）/ 定义身份不符 / 三态非法都拒。
func TestPrepareEvidence_RejectsBadRevalidationPayload(t *testing.T) {
	cases := []struct {
		name    string
		payload json.RawMessage
		wantErr string
	}{
		{
			name:    "carries to",
			payload: revalidationPayload(t, revalidationDefinition, func(body map[string]any) { body["to"] = "suspended" }),
			wantErr: "unknown field",
		},
		{
			name:    "definition hash does not match subject",
			payload: revalidationPayload(t, strings.Repeat("f", 64), nil),
			wantErr: "does not match",
		},
		{
			name: "unavailable without reason",
			payload: revalidationPayload(t, revalidationDefinition, func(body map[string]any) {
				body["state"] = string(lifecycle.TriggerUnavailable)
				body["reason"] = ""
			}),
			wantErr: "reason",
		},
		{
			name: "not_fired without addressable source_ref",
			payload: revalidationPayload(t, revalidationDefinition, func(body map[string]any) {
				body["source_ref"] = ""
			}),
			wantErr: "source_ref",
		},
		{
			name: "self-reported hash",
			payload: revalidationPayload(t, revalidationDefinition, func(body map[string]any) {
				body["trigger_hash"] = strings.Repeat("0", 64)
			}),
			wantErr: "trigger_hash",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := EvidenceRecord{
				Kind:        EvidenceKindRevalidationTrigger,
				SubjectKind: SubjectKindDefinition,
				SubjectID:   revalidationDefinition,
				Payload:     tc.payload,
			}
			err := PrepareEvidence(&rec)
			if !errors.Is(err, ErrInvalidInput) {
				t.Fatalf("err = %v, want ErrInvalidInput", err)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err = %q, want it to name %q", err, tc.wantErr)
			}
		})
	}
}
