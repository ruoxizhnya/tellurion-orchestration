package research

// C1 判据（交接包 03 §3.1 第 3/4/5 条）：
//   - TestReplayResolvesMembersAndInjectsStockPool：replay 前用冻结 as_of 解析成员，
//     解析出的 symbols 注入 base 的 stock_pool；
//   - TestReplayRequiresMemberResolver：未装配解析门 ⇒ fail-closed，不记 attempt；
//   - TestReplayRejectsIncompleteListing：缺 listing / 空票池 ⇒ unavailable，不得默认放行；
//   - TestReplayRejectsNonResearchOnly：四个研究旗标任一漂移 ⇒ 拒绝（消费侧再核一遍）；
//   - TestReplayRejectsResolutionIdentityDrift：坐标 / hash 漂移 ⇒ 拒绝。
//
// 破坏验证锚点：validateResearchResolution 的旗标判据、完整性判据、
// injectStockPool 的注入调用（service.go Replay）——去掉任一条，本文件必须有红。

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func TestReplayResolvesMembersAndInjectsStockPool(t *testing.T) {
	h := newReplayHarness(t, 3, nil)
	req := ReplayRequest{ProtocolID: "m0-replay-01", Version: V1, DefinitionHash: testDefinitionHash, IdempotencyKey: "replay-1"}
	if _, err := h.svc.Replay(context.Background(), req); err != nil {
		t.Fatalf("replay: %v", err)
	}
	if h.members.calls != 1 {
		t.Fatalf("resolve calls = %d, want 1", h.members.calls)
	}
	if h.members.gotRef != h.proto.UniverseRef {
		t.Fatalf("resolve ref = %+v, want frozen universe ref %+v", h.members.gotRef, h.proto.UniverseRef)
	}
	if h.members.gotAsOf != h.proto.BaseRunSpec.StartDate {
		t.Fatalf("resolve as_of = %q, want frozen start_date %q（as_of 不得来自请求）",
			h.members.gotAsOf, h.proto.BaseRunSpec.StartDate)
	}
	if len(h.submit.calls) != 1 {
		t.Fatalf("submit calls = %d, want 1", len(h.submit.calls))
	}
	var base map[string]json.RawMessage
	if err := json.Unmarshal(h.submit.calls[0].base, &base); err != nil {
		t.Fatalf("submitted base is not an object: %v", err)
	}
	var pool []string
	if err := json.Unmarshal(base["stock_pool"], &pool); err != nil {
		t.Fatalf("stock_pool missing from submitted base: %v", err)
	}
	want := h.members.res.Symbols
	if strings.Join(pool, ",") != strings.Join(want, ",") {
		t.Fatalf("stock_pool = %v, want resolved symbols %v", pool, want)
	}
	// 幂等重放走查表短路：不再解析、不再提交。
	if _, err := h.svc.Replay(context.Background(), req); err != nil {
		t.Fatalf("idempotent replay: %v", err)
	}
	if h.members.calls != 1 || len(h.submit.calls) != 1 {
		t.Fatalf("idempotent replay re-resolved (%d) / re-submitted (%d)", h.members.calls, len(h.submit.calls))
	}
}

func TestReplayRequiresMemberResolver(t *testing.T) {
	h := newReplayHarnessWith(t, 3, nil, func(o *Options) { o.UniverseMembers = nil })
	if _, err := h.svc.Replay(context.Background(), ReplayRequest{
		ProtocolID: "m0-replay-01", Version: V1, DefinitionHash: testDefinitionHash, IdempotencyKey: "r",
	}); !errors.Is(err, ErrUniverseResolverUnavailable) {
		t.Fatalf("replay without resolver = %v, want ErrUniverseResolverUnavailable", err)
	}
	if len(h.submit.calls) != 0 {
		t.Fatalf("submit calls = %d, want 0（缺解析门不得提交）", len(h.submit.calls))
	}
	count, err := h.store.CountAttempts(context.Background(), h.proto.ContentHash)
	if err != nil || count != 0 {
		t.Fatalf("attempt count = %d / %v, want 0（提交前依赖失败不记 attempt，与日历同口径）", count, err)
	}
}

func TestReplayRejectsIncompleteListing(t *testing.T) {
	cases := []struct {
		name string
		mut  func(*UniverseResolution)
	}{
		{"status_incomplete", func(r *UniverseResolution) { r.Status = "incomplete"; r.UnavailableCount = 2 }},
		{"unavailable_count_positive", func(r *UniverseResolution) { r.UnavailableCount = 1 }},
		{"empty_symbols", func(r *UniverseResolution) { r.Symbols = nil }},
		{"unknown_status", func(r *UniverseResolution) { r.Status = "partial" }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := newReplayHarnessWith(t, 3, nil, func(o *Options) {
				res := fixtureResolution(harnessProto(t))
				c.mut(res)
				o.UniverseMembers = &fakeUniverseMembers{res: res}
			})
			if _, err := h.svc.Replay(context.Background(), ReplayRequest{
				ProtocolID: "m0-replay-01", Version: V1, DefinitionHash: testDefinitionHash, IdempotencyKey: "r",
			}); !errors.Is(err, ErrUniverseUnavailable) {
				t.Fatalf("replay = %v, want ErrUniverseUnavailable（缺 listing 不得默认放行）", err)
			}
			if len(h.submit.calls) != 0 {
				t.Fatalf("submit calls = %d, want 0", len(h.submit.calls))
			}
			count, _ := h.store.CountAttempts(context.Background(), h.proto.ContentHash)
			if count != 0 {
				t.Fatalf("attempt count = %d, want 0", count)
			}
		})
	}
}

func TestReplayRejectsNonResearchOnly(t *testing.T) {
	cases := []struct {
		name string
		mut  func(*UniverseResolution)
	}{
		{"pit_eligible_true", func(r *UniverseResolution) { r.PITEligible = true }},
		{"pit_assertion_drift", func(r *UniverseResolution) { r.PITAssertion = "asserted" }},
		{"mode_drift", func(r *UniverseResolution) { r.RegistrationMode = "pre_registered" }},
		{"eligibility_drift", func(r *UniverseResolution) { r.EvidenceEligibility = "champion_candidate" }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := newReplayHarnessWith(t, 3, nil, func(o *Options) {
				res := fixtureResolution(harnessProto(t))
				c.mut(res)
				o.UniverseMembers = &fakeUniverseMembers{res: res}
			})
			if _, err := h.svc.Replay(context.Background(), ReplayRequest{
				ProtocolID: "m0-replay-01", Version: V1, DefinitionHash: testDefinitionHash, IdempotencyKey: "r",
			}); !errors.Is(err, ErrUniverseNotResearchOnly) {
				t.Fatalf("replay = %v, want ErrUniverseNotResearchOnly（消费侧必须自拒非研究档）", err)
			}
			if len(h.submit.calls) != 0 {
				t.Fatalf("submit calls = %d, want 0", len(h.submit.calls))
			}
		})
	}
}

func TestReplayRejectsResolutionIdentityDrift(t *testing.T) {
	cases := []struct {
		name string
		mut  func(*UniverseResolution)
		want error
	}{
		{"id_drift", func(r *UniverseResolution) { r.UniverseID = "other-universe" }, ErrRefNotFound},
		{"version_drift", func(r *UniverseResolution) { r.Version = "v9" }, ErrRefNotFound},
		{"as_of_drift", func(r *UniverseResolution) { r.AsOf = "2026-01-01" }, ErrRefNotFound},
		{"hash_drift", func(r *UniverseResolution) { r.ContentHash = strings.Repeat("9", 64) }, ErrRefHashMismatch},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := newReplayHarnessWith(t, 3, nil, func(o *Options) {
				res := fixtureResolution(harnessProto(t))
				c.mut(res)
				o.UniverseMembers = &fakeUniverseMembers{res: res}
			})
			if _, err := h.svc.Replay(context.Background(), ReplayRequest{
				ProtocolID: "m0-replay-01", Version: V1, DefinitionHash: testDefinitionHash, IdempotencyKey: "r",
			}); !errors.Is(err, c.want) {
				t.Fatalf("replay = %v, want %v", err, c.want)
			}
			if len(h.submit.calls) != 0 {
				t.Fatalf("submit calls = %d, want 0", len(h.submit.calls))
			}
		})
	}
}

func TestReplayResolverFailureDoesNotCount(t *testing.T) {
	h := newReplayHarnessWith(t, 3, nil, func(o *Options) {
		o.UniverseMembers = &fakeUniverseMembers{err: ErrUniverseResolverUnavailable}
	})
	if _, err := h.svc.Replay(context.Background(), ReplayRequest{
		ProtocolID: "m0-replay-01", Version: V1, DefinitionHash: testDefinitionHash, IdempotencyKey: "r",
	}); !errors.Is(err, ErrUniverseResolverUnavailable) {
		t.Fatalf("replay = %v, want ErrUniverseResolverUnavailable", err)
	}
	count, _ := h.store.CountAttempts(context.Background(), h.proto.ContentHash)
	if count != 0 {
		t.Fatalf("attempt count = %d, want 0（提交前依赖失败不占预算）", count)
	}
}

func TestValidateResearchResolutionNilIsUnavailable(t *testing.T) {
	ref := ObjectRef{ID: "u", Version: V1, ContentHash: strings.Repeat("b", 64)}
	if err := validateResearchResolution(nil, ref, "2025-01-02"); !errors.Is(err, ErrUniverseResolverUnavailable) {
		t.Fatalf("nil resolution = %v, want ErrUniverseResolverUnavailable", err)
	}
}

func TestInjectStockPoolDeterministicAndAdditive(t *testing.T) {
	base := json.RawMessage(`{"strategy":"momentum","start_date":"2025-01-02","seed":7}`)
	symbols := []string{"600000.SH", "000001.SZ"}
	a, err := injectStockPool(base, symbols)
	if err != nil {
		t.Fatalf("inject: %v", err)
	}
	b, err := injectStockPool(base, symbols)
	if err != nil {
		t.Fatalf("inject again: %v", err)
	}
	if string(a) != string(b) {
		t.Fatalf("injection not deterministic: %s vs %s", a, b)
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(a, &obj); err != nil {
		t.Fatalf("result not object: %v", err)
	}
	if string(obj["strategy"]) != `"momentum"` || string(obj["seed"]) != "7" {
		t.Fatalf("injection rewrote frozen keys: %s", a)
	}
	if string(obj["stock_pool"]) != `["600000.SH","000001.SZ"]` {
		t.Fatalf("stock_pool = %s", obj["stock_pool"])
	}
	if _, err := injectStockPool(json.RawMessage(`[1,2]`), symbols); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("non-object base = %v, want ErrInvalidInput", err)
	}
}

// harnessProto 重建与 newReplayHarness 相同的冻结协议（tune 回调里拿不到 harness）。
func harnessProto(t *testing.T) ResearchProtocol {
	t.Helper()
	return fixtureProtocol(t, fixtureSpec(t))
}
