package revalidation

// V3 M3c T13 的判据：八类顺序 / 三态不折叠 / 透传 / 幂等 / 不迁移状态 / 坏响应零写入。
//
// 这些用例只用内存账本 + 桩触发源：评估器不重算判据、不读时钟，所以「哪一类是什么
// 结论」完全由 core 的响应决定 —— 用例因此能把「读不到」与「没触发」分开钉住。

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ruoxizhnya/tellurion-contracts/lifecycle"

	"tellurion-orchestration/internal/queue"
)

const testDefinition = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

const testObservedAt = "2026-12-08T09:00:00Z"

// fakeSource 是 SourceReader 的桩：按用例给定响应 / 错误，并记录调用次数。
type fakeSource struct {
	response Response
	err      error
	calls    int
	last     Target
}

func (f *fakeSource) Observe(_ context.Context, target Target) (Response, error) {
	f.calls++
	f.last = target
	if f.err != nil {
		return Response{}, f.err
	}
	return f.response, nil
}

// defaultSourceRef 是 fired / not_fired 的观测坐标（可寻址）。
func defaultSourceRef(kind lifecycle.TriggerKind) string {
	return "report://core/revalidation/" + string(kind)
}

// responseOf 用「kind → (state, source_ref, reason)」组装一份响应；
// 缺省的 kind 落 not_fired + 可寻址坐标。
func responseOf(definition, observedAt string, overrides map[lifecycle.TriggerKind]Source) Response {
	sources := make([]Source, 0, len(frozenKinds))
	for _, kind := range frozenKinds {
		if override, ok := overrides[kind]; ok {
			source := override
			source.Kind = string(kind)
			sources = append(sources, source)
			continue
		}
		sources = append(sources, Source{Kind: string(kind), State: string(lifecycle.TriggerNotFired), SourceRef: defaultSourceRef(kind)})
	}
	return Response{DefinitionHash: definition, ObservedAt: observedAt, Sources: sources}
}

func fixedClock() func() time.Time {
	return func() time.Time { return time.Date(2026, 12, 8, 9, 0, 0, 0, time.UTC) }
}

func newService(source SourceReader) (*Service, *MemoryEvidence) {
	evidence := NewMemoryEvidence(MemoryOptions{Now: fixedClock()})
	return New(Deps{Source: source, Evidence: evidence}), evidence
}

func target() Target {
	return Target{DefinitionHash: testDefinition, ObservedAt: testObservedAt}
}

// 八条全部入账、顺序等于冻结顺序、kind 不重不漏。
func TestRevalidationEightKindsFrozenOrder(t *testing.T) {
	source := &fakeSource{response: responseOf(testDefinition, testObservedAt, nil)}
	service, evidence := newService(source)

	result, err := service.Evaluate(context.Background(), target())
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if len(result.Triggers) != 8 {
		t.Fatalf("triggers = %d, want 8（八类全部入账，not_fired 也是合法记录）", len(result.Triggers))
	}
	seen := make(map[lifecycle.TriggerKind]bool, 8)
	for i, want := range frozenKinds {
		got := result.Triggers[i].Trigger
		if got.Kind != want {
			t.Fatalf("triggers[%d].kind = %q, want %q（顺序冻结）", i, got.Kind, want)
		}
		if seen[got.Kind] {
			t.Fatalf("kind %q 重复入账", got.Kind)
		}
		seen[got.Kind] = true
		if !result.Triggers[i].Created {
			t.Fatalf("triggers[%d] must be a new row on the first evaluation", i)
		}
		if err := got.Validate(); err != nil {
			t.Fatalf("triggers[%d] 不过契约校验：%v", i, err)
		}
		if got.State != lifecycle.TriggerNotFired {
			t.Fatalf("triggers[%d].state = %q, want not_fired", i, got.State)
		}
		if got.SourceRef != defaultSourceRef(want) {
			t.Fatalf("triggers[%d].source_ref = %q, want passthrough %q", i, got.SourceRef, defaultSourceRef(want))
		}
	}
	if evidence.Len() != 8 {
		t.Fatalf("evidence rows = %d, want 8", evidence.Len())
	}
}

// unavailable 必须原样入账（state + reason），source_ref 用「被查询源」坐标，绝不折 not_fired。
func TestRevalidationUnavailableKeepsReason(t *testing.T) {
	const reason = "dataset snapshot unreachable（core 读不到快照）"
	source := &fakeSource{response: responseOf(testDefinition, testObservedAt, map[lifecycle.TriggerKind]Source{
		lifecycle.TriggerSnapshotChanged: {State: string(lifecycle.TriggerUnavailable), Reason: reason},
	})}
	service, evidence := newService(source)

	result, err := service.Evaluate(context.Background(), target())
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	got := result.Triggers[0].Trigger
	if got.Kind != lifecycle.TriggerSnapshotChanged {
		t.Fatalf("first trigger kind = %q, want snapshot_changed", got.Kind)
	}
	if got.State != lifecycle.TriggerUnavailable {
		t.Fatalf("state = %q, want unavailable（读不到不得当 not_fired）", got.State)
	}
	if got.Reason != reason {
		t.Fatalf("reason = %q, want passthrough %q", got.Reason, reason)
	}
	want := "revalidation://core/paper-sources/" + testDefinition + "/" + string(lifecycle.TriggerSnapshotChanged)
	if got.SourceRef != want {
		t.Fatalf("source_ref = %q, want the queried-source coordinate %q", got.SourceRef, want)
	}
	if err := got.Validate(); err != nil {
		t.Fatalf("unavailable trigger 不过契约校验：%v", err)
	}
	// 落库的载荷也必须是 unavailable：不得在入账路上被洗成 not_fired。
	records, err := evidence.ListEvidenceBySubject(context.Background(), queue.SubjectKindDefinition, testDefinition)
	if err != nil {
		t.Fatalf("list evidence: %v", err)
	}
	if len(records) != 8 {
		t.Fatalf("evidence rows = %d, want 8", len(records))
	}
	var stored lifecycle.Trigger
	if err := json.Unmarshal(records[0].Payload, &stored); err != nil {
		t.Fatalf("decode stored payload: %v", err)
	}
	if stored.State != lifecycle.TriggerUnavailable || stored.Reason == "" {
		t.Fatalf("stored trigger = %+v, want unavailable with a reason", stored)
	}
}

// fired / not_fired 两类都原样透传观测坐标。
func TestRevalidationFiredAndNotFiredPassthrough(t *testing.T) {
	firedRef := "report://core/labels/v2"
	source := &fakeSource{response: responseOf(testDefinition, testObservedAt, map[lifecycle.TriggerKind]Source{
		lifecycle.TriggerLabelChanged: {State: string(lifecycle.TriggerFired), SourceRef: firedRef},
	})}
	service, _ := newService(source)

	result, err := service.Evaluate(context.Background(), target())
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	var fired, notFired int
	for _, trigger := range result.Triggers {
		switch trigger.Trigger.State {
		case lifecycle.TriggerFired:
			fired++
			if trigger.Trigger.Kind != lifecycle.TriggerLabelChanged {
				t.Fatalf("fired kind = %q, want label_changed", trigger.Trigger.Kind)
			}
			if trigger.Trigger.SourceRef != firedRef {
				t.Fatalf("fired source_ref = %q, want passthrough %q", trigger.Trigger.SourceRef, firedRef)
			}
		case lifecycle.TriggerNotFired:
			notFired++
			if trigger.Trigger.SourceRef != defaultSourceRef(trigger.Trigger.Kind) {
				t.Fatalf("not_fired source_ref = %q, want passthrough %q",
					trigger.Trigger.SourceRef, defaultSourceRef(trigger.Trigger.Kind))
			}
		default:
			t.Fatalf("unexpected state %q", trigger.Trigger.State)
		}
	}
	if fired != 1 || notFired != 7 {
		t.Fatalf("fired=%d not_fired=%d, want 1 / 7", fired, notFired)
	}
}

// 同 (definition, kind, source_ref, observed_at) 二次调用：不调 core、created=false、行数不增。
func TestRevalidationEvidenceIsIdempotent(t *testing.T) {
	source := &fakeSource{response: responseOf(testDefinition, testObservedAt, nil)}
	service, evidence := newService(source)

	first, err := service.Evaluate(context.Background(), target())
	if err != nil {
		t.Fatalf("first Evaluate: %v", err)
	}
	second, err := service.Evaluate(context.Background(), target())
	if err != nil {
		t.Fatalf("second Evaluate: %v", err)
	}
	if source.calls != 1 {
		t.Fatalf("core called %d times, want 1（固定 observed_at 的同一输入命中幂等读回）", source.calls)
	}
	if evidence.Len() != 8 {
		t.Fatalf("evidence rows = %d, want 8（第二次不得写第二行）", evidence.Len())
	}
	for i := range first.Triggers {
		if second.Triggers[i].Created {
			t.Fatalf("second.Triggers[%d].Created = true, want false", i)
		}
		if second.Triggers[i].EvidenceID != first.Triggers[i].EvidenceID {
			t.Fatalf("second.Triggers[%d].evidence_id = %q, want %q",
				i, second.Triggers[i].EvidenceID, first.Triggers[i].EvidenceID)
		}
		if second.Triggers[i].Trigger.TriggerID != first.Triggers[i].Trigger.TriggerID {
			t.Fatalf("second.Triggers[%d] 换了一个 trigger_id：读回必须是既有行", i)
		}
	}
}

// 入账后不得出现任何状态迁移痕迹：载荷没有 `to`，也没有 lifecycle 状态词。
func TestRevalidationTriggerDoesNotChangeState(t *testing.T) {
	source := &fakeSource{response: responseOf(testDefinition, testObservedAt, map[lifecycle.TriggerKind]Source{
		lifecycle.TriggerDriftDetected: {State: string(lifecycle.TriggerFired), SourceRef: "report://analytics/drift/v1"},
	})}
	service, evidence := newService(source)

	if _, err := service.Evaluate(context.Background(), target()); err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	records, err := evidence.ListEvidenceBySubject(context.Background(), queue.SubjectKindDefinition, testDefinition)
	if err != nil {
		t.Fatalf("list evidence: %v", err)
	}
	if len(records) != 8 {
		t.Fatalf("evidence rows = %d, want 8", len(records))
	}
	allowedKeys := map[string]bool{
		"trigger_id": true, "definition_hash": true, "kind": true, "state": true,
		"source_ref": true, "observed_at": true, "reason": true, "trigger_hash": true,
	}
	for _, record := range records {
		if record.Kind != queue.EvidenceKindRevalidationTrigger {
			t.Fatalf("kind = %q, want revalidation_trigger", record.Kind)
		}
		if record.SubjectKind != queue.SubjectKindDefinition || record.SubjectID != testDefinition {
			t.Fatalf("subject = %q/%q, want definition/%s", record.SubjectKind, record.SubjectID, testDefinition)
		}
		if record.RunID != "" {
			t.Fatalf("触发证据不得挂 run_id，得到 %q", record.RunID)
		}
		var payload map[string]json.RawMessage
		if err := json.Unmarshal(record.Payload, &payload); err != nil {
			t.Fatalf("decode payload: %v", err)
		}
		if _, ok := payload["to"]; ok {
			t.Fatal("载荷出现了 `to`：触发通道不得承载状态迁移")
		}
		if _, ok := payload["transition_id"]; ok {
			t.Fatal("载荷出现了 transition_id：触发不是迁移")
		}
		if len(payload) != len(allowedKeys) {
			t.Fatalf("载荷字段数 = %d, want %d（只允许 lifecycle.Trigger 的八个字段）", len(payload), len(allowedKeys))
		}
		for key := range payload {
			if !allowedKeys[key] {
				t.Fatalf("载荷出现契约外字段 %q", key)
			}
		}
		// `state` 只能是三值触发结论，绝不是八态生命周期状态。
		var state string
		if err := json.Unmarshal(payload["state"], &state); err != nil {
			t.Fatalf("decode state: %v", err)
		}
		if !lifecycle.TriggerStatus(state).IsValid() {
			t.Fatalf("state=%q 不在三值内", state)
		}
		if lifecycle.State(state).IsValid() {
			t.Fatalf("state=%q 是生命周期状态：触发不得写状态", state)
		}
	}
}

// 坏响应：少一条 / 乱序 / unavailable 带坐标 / fired 无坐标 / 身份不一致 / 时刻不一致 /
// state 写成生命周期状态 —— 一律拒绝且零写入。
func TestRevalidationRejectsMalformedSources(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(Response) Response
	}{
		{
			name: "seven sources",
			mutate: func(r Response) Response {
				r.Sources = r.Sources[:7]
				return r
			},
		},
		{
			name: "out of order",
			mutate: func(r Response) Response {
				r.Sources[0], r.Sources[1] = r.Sources[1], r.Sources[0]
				return r
			},
		},
		{
			name: "unavailable carries a source_ref",
			mutate: func(r Response) Response {
				r.Sources[4] = Source{Kind: r.Sources[4].Kind, State: string(lifecycle.TriggerUnavailable),
					SourceRef: "report://analytics/drift/v1", Reason: "drift series missing"}
				return r
			},
		},
		{
			name: "fired without a source_ref",
			mutate: func(r Response) Response {
				r.Sources[1] = Source{Kind: r.Sources[1].Kind, State: string(lifecycle.TriggerFired)}
				return r
			},
		},
		{
			name: "definition hash mismatch",
			mutate: func(r Response) Response {
				r.DefinitionHash = strings.Repeat("b", 64)
				return r
			},
		},
		{
			name: "observed_at drift",
			mutate: func(r Response) Response {
				r.ObservedAt = "2026-12-08T09:00:01Z"
				return r
			},
		},
		{
			name: "lifecycle state as trigger state",
			mutate: func(r Response) Response {
				r.Sources[3] = Source{Kind: r.Sources[3].Kind, State: "suspended"}
				return r
			},
		},
		{
			name: "unavailable without reason",
			mutate: func(r Response) Response {
				r.Sources[5] = Source{Kind: r.Sources[5].Kind, State: string(lifecycle.TriggerUnavailable)}
				return r
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			source := &fakeSource{response: tc.mutate(responseOf(testDefinition, testObservedAt, nil))}
			service, evidence := newService(source)
			if _, err := service.Evaluate(context.Background(), target()); !errors.Is(err, ErrSourceMismatch) {
				t.Fatalf("err = %v, want ErrSourceMismatch", err)
			}
			if evidence.Len() != 0 {
				t.Fatalf("evidence rows = %d, want 0（坏响应一行都不写）", evidence.Len())
			}
		})
	}
}

// 请求形状：身份 / 时刻 / 休眠天数不合法 ⇒ 400，且根本没打 core。
func TestRevalidationRejectsInvalidTarget(t *testing.T) {
	cases := []struct {
		name   string
		target Target
	}{
		{"short definition", Target{DefinitionHash: "abc", ObservedAt: testObservedAt}},
		{"uppercase definition", Target{DefinitionHash: strings.Repeat("A", 64), ObservedAt: testObservedAt}},
		{"offset observed_at", Target{DefinitionHash: testDefinition, ObservedAt: "2026-12-08T09:00:00+08:00"}},
		{"subsecond observed_at", Target{DefinitionHash: testDefinition, ObservedAt: "2026-12-08T09:00:00.5Z"}},
		{"negative dormant days", Target{DefinitionHash: testDefinition, Baseline: Baseline{DormantAfterDays: -1}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			source := &fakeSource{response: responseOf(testDefinition, testObservedAt, nil)}
			service, evidence := newService(source)
			if _, err := service.Evaluate(context.Background(), tc.target); !errors.Is(err, ErrInvalidRequest) {
				t.Fatalf("err = %v, want ErrInvalidRequest", err)
			}
			if source.calls != 0 || evidence.Len() != 0 {
				t.Fatalf("calls=%d rows=%d, want 0/0", source.calls, evidence.Len())
			}
		})
	}
}

// 触发源未装配 ⇒ 503 语义的哨兵，不写行。
func TestRevalidationUnwiredSourceFailsClosed(t *testing.T) {
	evidence := NewMemoryEvidence(MemoryOptions{Now: fixedClock()})
	service := New(Deps{Evidence: evidence})
	if _, err := service.Evaluate(context.Background(), target()); !errors.Is(err, ErrSourceUnwired) {
		t.Fatalf("err = %v, want ErrSourceUnwired", err)
	}
	if evidence.Len() != 0 {
		t.Fatalf("evidence rows = %d, want 0", evidence.Len())
	}
}

// 上游不可用 / 被拒 ⇒ 原样返回哨兵，一行都不写（读不到不得洗成看过）。
func TestRevalidationSourceErrorsPropagate(t *testing.T) {
	for _, sentinel := range []error{ErrSourceUnavailable, ErrSourceRejected} {
		source := &fakeSource{err: sentinel}
		service, evidence := newService(source)
		if _, err := service.Evaluate(context.Background(), target()); !errors.Is(err, sentinel) {
			t.Fatalf("err = %v, want %v", err, sentinel)
		}
		if evidence.Len() != 0 {
			t.Fatalf("evidence rows = %d, want 0", evidence.Len())
		}
	}
}

// 读面：无行 ⇒ 空数组（不是 404）；有行 ⇒ 写入顺序、字段齐备。
func TestRevalidationListReturnsWriteOrder(t *testing.T) {
	source := &fakeSource{response: responseOf(testDefinition, testObservedAt, nil)}
	service, _ := newService(source)

	empty, err := service.List(context.Background(), testDefinition)
	if err != nil {
		t.Fatalf("List empty: %v", err)
	}
	if len(empty.Triggers) != 0 {
		t.Fatalf("empty list = %d rows, want 0", len(empty.Triggers))
	}

	if _, err := service.Evaluate(context.Background(), target()); err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	read, err := service.List(context.Background(), testDefinition)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(read.Triggers) != 8 {
		t.Fatalf("list = %d rows, want 8", len(read.Triggers))
	}
	for i, want := range frozenKinds {
		if read.Triggers[i].Trigger.Kind != want {
			t.Fatalf("list[%d].kind = %q, want %q", i, read.Triggers[i].Trigger.Kind, want)
		}
		if read.Triggers[i].EvidenceID == "" || read.Triggers[i].PayloadHash == "" || read.Triggers[i].CreatedAt.IsZero() {
			t.Fatalf("list[%d] 缺坐标：%+v", i, read.Triggers[i])
		}
	}
	if _, err := service.List(context.Background(), "not-hex"); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("bad definition err = %v, want ErrInvalidRequest", err)
	}
}
