package research

// V3 M1 T6 判据：Batch / Event 两侧同版本绑定，以及「缺绑定不得写成已绑定」。
//
// 两条入口（Batch 的读回、Event 的进程内入口）只经 DefinitionBinding 取数；
// 三态不许互借：无解析器 ⇒ unverified；行内 NULL ⇒ unbound_legacy；只有注入的
// 解析器与行内 hash 逐字相等才是 verified。

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
)

// fakeDefinitionResolver 是装配层解析器的桩：返回固定 hash（或固定错误）。
type fakeDefinitionResolver struct {
	hash  string
	err   error
	calls int
}

func (f *fakeDefinitionResolver) ResolveDefinitionHash(context.Context, string, string) (string, error) {
	f.calls++
	if f.err != nil {
		return "", f.err
	}
	return f.hash, nil
}

func TestBindingSameDefinitionHash(t *testing.T) {
	ctx := context.Background()

	// 无解析器：只做了「请求自带 hash」的记账 ⇒ 两次 attempt 都是 unverified。
	h := newReplayHarness(t, 3, nil)
	first, err := h.svc.Replay(ctx, ReplayRequest{
		ProtocolID: "m0-replay-01", Version: V1, IdempotencyKey: "bind-1",
		DefinitionHash: testDefinitionHash,
	})
	if err != nil {
		t.Fatalf("first replay: %v", err)
	}
	if _, err := h.svc.Replay(ctx, ReplayRequest{
		ProtocolID: "m0-replay-01", Version: V1, IdempotencyKey: "bind-1-retry",
		DefinitionHash: testDefinitionHash, TrialID: first.Trial.TrialID,
	}); err != nil {
		t.Fatalf("retry: %v", err)
	}
	for attempt := 1; attempt <= 2; attempt++ {
		b, err := h.svc.DefinitionBinding(ctx, first.Trial.TrialID, attempt)
		if err != nil {
			t.Fatalf("binding attempt %d: %v", attempt, err)
		}
		if b.DefinitionHash != testDefinitionHash {
			t.Fatalf("attempt %d hash = %q, want request hash", attempt, b.DefinitionHash)
		}
		if b.State != BindingUnverified || b.Source != "request_only" {
			t.Fatalf("attempt %d state = %s/%s, want unverified/request_only（无解析器不得 verified）",
				attempt, b.State, b.Source)
		}
	}

	// 解析器注入且逐字相等 ⇒ verified。
	h2 := newReplayHarnessWith(t, 3, nil, func(o *Options) {
		o.DefinitionResolver = &fakeDefinitionResolver{hash: testDefinitionHash}
	})
	first2, err := h2.svc.Replay(ctx, ReplayRequest{
		ProtocolID: "m0-replay-01", Version: V1, IdempotencyKey: "bind-2",
		DefinitionHash: testDefinitionHash,
	})
	if err != nil {
		t.Fatalf("first replay (resolver): %v", err)
	}
	if _, err := h2.svc.Replay(ctx, ReplayRequest{
		ProtocolID: "m0-replay-01", Version: V1, IdempotencyKey: "bind-2-retry",
		DefinitionHash: testDefinitionHash, TrialID: first2.Trial.TrialID,
	}); err != nil {
		t.Fatalf("retry (resolver): %v", err)
	}
	for attempt := 1; attempt <= 2; attempt++ {
		b, err := h2.svc.DefinitionBinding(ctx, first2.Trial.TrialID, attempt)
		if err != nil {
			t.Fatalf("binding (resolver) attempt %d: %v", attempt, err)
		}
		if b.State != BindingVerified || b.Source != "resolver" || b.DefinitionHash != testDefinitionHash {
			t.Fatalf("attempt %d binding = %+v, want verified/resolver + request hash", attempt, b)
		}
	}
}

func TestBindingMismatchRejected(t *testing.T) {
	ctx := context.Background()
	// 同 (protocol, trial) 换 hash ⇒ 409：换定义 = 换实验，不是重试。
	h := newReplayHarness(t, 3, nil)
	first, err := h.svc.Replay(ctx, ReplayRequest{
		ProtocolID: "m0-replay-01", Version: V1, IdempotencyKey: "mismatch-1",
		DefinitionHash: testDefinitionHash,
	})
	if err != nil {
		t.Fatalf("first replay: %v", err)
	}
	other := strings.Repeat("a", 64)
	_, err = h.svc.Replay(ctx, ReplayRequest{
		ProtocolID: "m0-replay-01", Version: V1, IdempotencyKey: "mismatch-1-retry",
		DefinitionHash: other, TrialID: first.Trial.TrialID,
	})
	if !errors.Is(err, ErrStrategyDefinitionMismatch) {
		t.Fatalf("retry with different definition = %v, want ErrStrategyDefinitionMismatch", err)
	}
	// 行内 hash 未被覆盖，仍只有原 attempt 1。
	rows, err := h.store.ListTrials(ctx, h.proto.ContentHash)
	if err != nil {
		t.Fatalf("list trials: %v", err)
	}
	if len(rows) != 1 || rows[0].DefinitionHash != testDefinitionHash {
		t.Fatalf("trial rows = %+v, want the original single bound attempt", rows)
	}

	// 同键重放带不同 hash 同样拒（幂等不等于允许换定义）。
	if _, err := h.svc.Replay(ctx, ReplayRequest{
		ProtocolID: "m0-replay-01", Version: V1, IdempotencyKey: "mismatch-1",
		DefinitionHash: other,
	}); !errors.Is(err, ErrStrategyDefinitionMismatch) {
		t.Fatalf("idempotent replay with different definition = %v, want ErrStrategyDefinitionMismatch", err)
	}

	// 解析器与行内不一致 ⇒ 同样 409（Source=resolver，且不写成 verified）。
	h2 := newReplayHarnessWith(t, 3, nil, func(o *Options) {
		o.DefinitionResolver = &fakeDefinitionResolver{hash: other}
	})
	first2, err := h2.svc.Replay(ctx, ReplayRequest{
		ProtocolID: "m0-replay-01", Version: V1, IdempotencyKey: "mismatch-2",
		DefinitionHash: testDefinitionHash,
	})
	if err != nil {
		t.Fatalf("replay with resolver: %v", err)
	}
	b, err := h2.svc.DefinitionBinding(ctx, first2.Trial.TrialID, 1)
	if !errors.Is(err, ErrStrategyDefinitionMismatch) {
		t.Fatalf("resolver mismatch = %v, want ErrStrategyDefinitionMismatch", err)
	}
	if b.State == BindingVerified {
		t.Fatalf("resolver mismatch must not be verified: %+v", b)
	}
}

func TestDualEntrySameVersionInProcess(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name     string
		resolver DefinitionResolver
		want     BindingState
	}{
		{"no_resolver", nil, BindingUnverified},
		{"resolver_match", &fakeDefinitionResolver{hash: testDefinitionHash}, BindingVerified},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newReplayHarnessWith(t, 3, nil, func(o *Options) { o.DefinitionResolver = tc.resolver })
			res, err := h.svc.Replay(ctx, ReplayRequest{
				ProtocolID: "m0-replay-01", Version: V1, IdempotencyKey: "dual-1",
				DefinitionHash: testDefinitionHash,
			})
			if err != nil {
				t.Fatalf("replay: %v", err)
			}
			batch, err := h.svc.DefinitionBinding(ctx, res.Trial.TrialID, res.Trial.Attempt)
			if err != nil {
				t.Fatalf("batch binding: %v", err)
			}
			event, err := h.svc.EventBinding(ctx, res.Trial.TrialID, res.Trial.Attempt)
			if err != nil {
				t.Fatalf("event binding: %v", err)
			}
			if batch != event {
				t.Fatalf("batch = %+v, event = %+v（双入口必须逐字相等）", batch, event)
			}
			if batch.DefinitionHash != testDefinitionHash || batch.State != tc.want {
				t.Fatalf("binding = %+v, want hash %s state %s", batch, testDefinitionHash, tc.want)
			}
		})
	}
}

func TestEventKernelAbsentNotPass(t *testing.T) {
	if EventKernelAvailable() {
		t.Fatal("EventKernelAvailable() = true; registered ≠ available，事件权威未验证")
	}
	if EventKernelState != "registered_not_authoritative" {
		t.Fatalf("EventKernelState = %q, want registered_not_authoritative", EventKernelState)
	}
	if !strings.Contains(EventKernelReason, "event_kernel") || !strings.Contains(EventKernelReason, "K3") {
		t.Fatalf("EventKernelReason = %q, want the registered-but-not-authoritative evidence", EventKernelReason)
	}
	// absent 不能被任何分支折成 present / pass：单一出口里不许有 `return true`
	// 或 present/available/pass 这类取值。
	src, err := os.ReadFile("capability.go")
	if err != nil {
		t.Fatalf("read capability.go: %v", err)
	}
	text := string(src)
	if strings.Contains(text, "return true") {
		t.Fatal("capability.go returns true; absent 态不得被映射成 present/pass")
	}
	for _, forbidden := range []string{`"present"`, `"available"`, `"pass"`, `"passed"`} {
		if strings.Contains(text, forbidden) {
			t.Fatalf("capability.go mentions %s; absent 不得有 present/pass 分支", forbidden)
		}
	}
	// Registration 的 EventKernel 恒 false（零值 + 两个构造路径）。
	var zero Registration
	if zero.EventKernel {
		t.Fatal("zero Registration.EventKernel = true")
	}
	if LegacyRegistration(ReasonNoResearchRegistration).EventKernel {
		t.Fatal("LegacyRegistration.EventKernel = true")
	}
	h := newReplayHarness(t, 3, nil)
	if _, err := h.svc.Replay(context.Background(), ReplayRequest{
		ProtocolID: "m0-replay-01", Version: V1, IdempotencyKey: "cap-1",
		DefinitionHash: testDefinitionHash,
	}); err != nil {
		t.Fatalf("replay: %v", err)
	}
	regs := h.svc.Registrations(context.Background(), []Coordinate{{ParentJobID: "parent-a"}})
	if len(regs) != 1 || regs[0].EventKernel {
		t.Fatalf("research Registration.EventKernel = %+v, want false", regs)
	}
}

func TestLegacyCoordinateUnboundNotVerified(t *testing.T) {
	ctx := context.Background()
	// 直接落一条 M0 遗留行：definition_hash 为空（DB 里 NULL）。
	for _, tc := range []struct {
		name     string
		resolver DefinitionResolver
	}{
		{"no_resolver", nil},
		{"resolver_present", &fakeDefinitionResolver{hash: testDefinitionHash}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newReplayHarnessWith(t, 3, nil, func(o *Options) { o.DefinitionResolver = tc.resolver })
			if _, err := h.store.AppendTrial(ctx, Trial{
				ProtocolHash: h.proto.ContentHash, ProtocolID: h.proto.ProtocolID, ProtocolVersion: V1,
				TrialID: "legacy-trial", Attempt: 1, ParentJobID: "legacy-parent",
				Status: TrialStatusSubmitted, CreatedAt: fixedNow,
			}); err != nil {
				t.Fatalf("append legacy trial: %v", err)
			}
			b, err := h.svc.DefinitionBinding(ctx, "legacy-trial", 1)
			if err != nil {
				t.Fatalf("legacy binding: %v", err)
			}
			if b.State != BindingUnboundLegacy || b.Source != "legacy_row" {
				t.Fatalf("legacy binding = %+v, want unbound_legacy/legacy_row", b)
			}
			if b.DefinitionHash != "" {
				t.Fatalf("legacy binding hash = %q, want empty（不得回填）", b.DefinitionHash)
			}
			// 读面标记同样不得升级成 verified。
			reg := h.svc.RegistrationOf(ctx, "", "legacy-parent")
			if reg.BindingState != BindingUnboundLegacy {
				t.Fatalf("registration binding_state = %q, want unbound_legacy", reg.BindingState)
			}
			if reg.DefinitionHash != "" {
				t.Fatalf("registration definition_hash = %q, want empty", reg.DefinitionHash)
			}
		})
	}
	// 新 attempt 可以带自己的定义身份（不回填旧行），旧 attempt 仍 unbound_legacy。
	h := newReplayHarness(t, 3, nil)
	if _, err := h.store.AppendTrial(ctx, Trial{
		ProtocolHash: h.proto.ContentHash, ProtocolID: h.proto.ProtocolID, ProtocolVersion: V1,
		TrialID: "legacy-retry", Attempt: 1, Status: TrialStatusSubmitted, CreatedAt: fixedNow,
	}); err != nil {
		t.Fatalf("append legacy: %v", err)
	}
	if _, err := h.svc.Replay(ctx, ReplayRequest{
		ProtocolID: "m0-replay-01", Version: V1, IdempotencyKey: "legacy-retry-2",
		DefinitionHash: testDefinitionHash, TrialID: "legacy-retry",
	}); err != nil {
		t.Fatalf("retry legacy trial: %v", err)
	}
	old, _ := h.svc.DefinitionBinding(ctx, "legacy-retry", 1)
	if old.State != BindingUnboundLegacy {
		t.Fatalf("legacy attempt 1 state = %s, want unbound_legacy（旧行不被回填）", old.State)
	}
	fresh, _ := h.svc.DefinitionBinding(ctx, "legacy-retry", 2)
	if fresh.State != BindingUnverified || fresh.DefinitionHash != testDefinitionHash {
		t.Fatalf("new attempt binding = %+v, want unverified + request hash", fresh)
	}
}

// 钉住「读面不因解析器在场就把空 hash 行升级」：bindingOf 的判定顺序是 legacy 先于
// resolver（TestLegacyCoordinateUnboundNotVerified 已覆盖），这里额外钉住时间戳无关。
func TestDefinitionBindingUnknownAttempt(t *testing.T) {
	h := newReplayHarness(t, 3, nil)
	first, err := h.svc.Replay(context.Background(), ReplayRequest{
		ProtocolID: "m0-replay-01", Version: V1, IdempotencyKey: "unknown-1",
		DefinitionHash: testDefinitionHash,
	})
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if _, err := h.svc.DefinitionBinding(context.Background(), first.Trial.TrialID, 9); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown attempt = %v, want ErrNotFound", err)
	}
}
