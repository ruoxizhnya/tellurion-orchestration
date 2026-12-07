package research

// C1 客户端判据：HTTPResolver / HTTPCalendar 对**真实 owner wire** 的对拍。
//
// 关键回归锚点（联调发现的真 bug）：data 回 `universe_id`、analytics 回 `label_id`，
// 不是 `id`。旧夹具喂 `{"id":...}` 时客户端按 `id` 解码也能绿——真 owner 一律读成
// 「身份不符」。TestOwnerResolveRejectsLegacyIDShape 钉住这条：legacy 形状必须红。

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

const (
	clientUniverseID = "ev44-universe"
	clientLabelID    = "rule-wf-eval"
)

func clientRef(id string) ObjectRef {
	return ObjectRef{ID: id, Version: V1, ContentHash: strings.Repeat("b", 64)}
}

// realOwnerFixture 按真实 wire 形状服务两个 owner 的读回端点：
// data → universe_id；analytics → label_id。
func realOwnerFixture(t *testing.T, hash string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasPrefix(r.URL.Path, universePath):
			_ = json.NewEncoder(w).Encode(map[string]string{
				"universe_id": clientUniverseID, "version": V1, "content_hash": hash,
			})
		case strings.HasPrefix(r.URL.Path, labelPath):
			_ = json.NewEncoder(w).Encode(map[string]string{
				"label_id": clientLabelID, "version": V1, "content_hash": hash,
			})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestOwnerResolveReadsRealWireShape(t *testing.T) {
	hash := strings.Repeat("b", 64)
	srv := realOwnerFixture(t, hash)
	r, err := NewOwnerResolver(OwnerHTTPOptions{UniverseBaseURL: srv.URL, LabelBaseURL: srv.URL})
	if err != nil {
		t.Fatalf("new resolver: %v", err)
	}
	if err := r.Resolve(context.Background(), OwnerUniverse, clientRef(clientUniverseID)); err != nil {
		t.Fatalf("universe resolve against real wire: %v", err)
	}
	if err := r.Resolve(context.Background(), OwnerLabel, clientRef(clientLabelID)); err != nil {
		t.Fatalf("label resolve against real wire: %v", err)
	}
}

func TestOwnerResolveRejectsLegacyIDShape(t *testing.T) {
	// 旧夹具形状 {"id":...}：真实 owner 不发这个键。按 id 解码的实现会在这里假绿。
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]string{
			"id": clientUniverseID, "version": V1, "content_hash": strings.Repeat("b", 64),
		})
	}))
	t.Cleanup(srv.Close)
	r, err := NewOwnerResolver(OwnerHTTPOptions{UniverseBaseURL: srv.URL})
	if err != nil {
		t.Fatalf("new resolver: %v", err)
	}
	if err := r.Resolve(context.Background(), OwnerUniverse, clientRef(clientUniverseID)); !errors.Is(err, ErrRefNotFound) {
		t.Fatalf("legacy id shape = %v, want ErrRefNotFound（身份读不回不得放行）", err)
	}
}

func TestOwnerResolveFailurePaths(t *testing.T) {
	hash := strings.Repeat("b", 64)
	cases := []struct {
		name    string
		handler http.HandlerFunc
		want    error
	}{
		{"hash_mismatch", func(w http.ResponseWriter, _ *http.Request) {
			_ = json.NewEncoder(w).Encode(map[string]string{
				"universe_id": clientUniverseID, "version": V1, "content_hash": strings.Repeat("9", 64),
			})
		}, ErrRefHashMismatch},
		{"identity_drift", func(w http.ResponseWriter, _ *http.Request) {
			_ = json.NewEncoder(w).Encode(map[string]string{
				"universe_id": "other-universe", "version": V1, "content_hash": hash,
			})
		}, ErrRefNotFound},
		{"not_found", func(w http.ResponseWriter, r *http.Request) { http.NotFound(w, r) }, ErrRefNotFound},
		{"server_error", func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "boom", http.StatusInternalServerError) }, ErrRefNotFound},
		{"garbage_body", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("not json")) }, ErrRefNotFound},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			srv := httptest.NewServer(c.handler)
			t.Cleanup(srv.Close)
			r, err := NewOwnerResolver(OwnerHTTPOptions{UniverseBaseURL: srv.URL})
			if err != nil {
				t.Fatalf("new resolver: %v", err)
			}
			if err := r.Resolve(context.Background(), OwnerUniverse, clientRef(clientUniverseID)); !errors.Is(err, c.want) {
				t.Fatalf("resolve = %v, want %v", err, c.want)
			}
		})
	}
}

func TestOwnerResolvePerOwnerTokens(t *testing.T) {
	var gotUniverse, gotLabel string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, universePath):
			gotUniverse = r.Header.Get("Authorization")
			_ = json.NewEncoder(w).Encode(map[string]string{
				"universe_id": clientUniverseID, "version": V1, "content_hash": strings.Repeat("b", 64),
			})
		case strings.HasPrefix(r.URL.Path, labelPath):
			gotLabel = r.Header.Get("Authorization")
			_ = json.NewEncoder(w).Encode(map[string]string{
				"label_id": clientLabelID, "version": V1, "content_hash": strings.Repeat("b", 64),
			})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	r, err := NewOwnerResolver(OwnerHTTPOptions{
		UniverseBaseURL: srv.URL, LabelBaseURL: srv.URL,
		Token: "shared", UniverseToken: "u-tok", LabelToken: "l-tok",
	})
	if err != nil {
		t.Fatalf("new resolver: %v", err)
	}
	if err := r.Resolve(context.Background(), OwnerUniverse, clientRef(clientUniverseID)); err != nil {
		t.Fatalf("universe resolve: %v", err)
	}
	if err := r.Resolve(context.Background(), OwnerLabel, clientRef(clientLabelID)); err != nil {
		t.Fatalf("label resolve: %v", err)
	}
	if gotUniverse != "Bearer u-tok" || gotLabel != "Bearer l-tok" {
		t.Fatalf("auth headers = %q / %q, want per-owner tokens", gotUniverse, gotLabel)
	}
	// 专属凭证缺省 ⇒ 退回共享 Token。
	r2, err := NewOwnerResolver(OwnerHTTPOptions{UniverseBaseURL: srv.URL, LabelBaseURL: srv.URL, Token: "shared"})
	if err != nil {
		t.Fatalf("new resolver: %v", err)
	}
	if err := r2.Resolve(context.Background(), OwnerUniverse, clientRef(clientUniverseID)); err != nil {
		t.Fatalf("universe resolve: %v", err)
	}
	if err := r2.Resolve(context.Background(), OwnerLabel, clientRef(clientLabelID)); err != nil {
		t.Fatalf("label resolve: %v", err)
	}
	if gotUniverse != "Bearer shared" || gotLabel != "Bearer shared" {
		t.Fatalf("fallback headers = %q / %q, want shared token", gotUniverse, gotLabel)
	}
}

func TestOwnerUnconfiguredSemantics(t *testing.T) {
	// Resolve：未配置 ⇒ 跳过对拍（显式未装配，登记侧不声称已核实）。
	r, err := NewOwnerResolver(OwnerHTTPOptions{})
	if err != nil {
		t.Fatalf("new resolver: %v", err)
	}
	if err := r.Resolve(context.Background(), OwnerUniverse, clientRef(clientUniverseID)); err != nil {
		t.Fatalf("unconfigured resolve = %v, want nil（跳过对拍）", err)
	}
	// ResolveMembers：未配置 ⇒ fail-closed（成员解析是 replay 硬前置，不许跳过）。
	if _, err := r.ResolveMembers(context.Background(), clientRef(clientUniverseID), "2025-01-02"); !errors.Is(err, ErrUniverseResolverUnavailable) {
		t.Fatalf("unconfigured members = %v, want ErrUniverseResolverUnavailable", err)
	}
}

func TestResolveMembersRealWire(t *testing.T) {
	hash := strings.Repeat("b", 64)
	var gotMethod, gotAuth, gotCT, gotAsOf string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		wantPath := universePath + clientUniverseID + "/" + V1 + "/resolve"
		if r.URL.Path != wantPath {
			http.NotFound(w, r)
			return
		}
		gotMethod, gotAuth, gotCT = r.Method, r.Header.Get("Authorization"), r.Header.Get("Content-Type")
		var body struct {
			AsOf string `json:"as_of"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		gotAsOf = body.AsOf
		// data 的真实响应带 members 逐票明细等额外字段：消费视图必须忽略它们。
		_, _ = fmt.Fprintf(w, `{"universe_id":%q,"version":%q,"content_hash":%q,"as_of":%q,
			"pit_assertion":"not_asserted","pit_eligible":false,
			"registration_mode":"retrospective_replay","evidence_eligibility":"research_only",
			"status":"ok","symbols":["600000.SH","000001.SZ"],"unavailable_count":0,
			"members":[{"symbol":"600000.SH","listed_on":"2000-01-01","delisted_on":null}]}`,
			clientUniverseID, V1, hash, body.AsOf)
	}))
	t.Cleanup(srv.Close)
	r, err := NewOwnerResolver(OwnerHTTPOptions{UniverseBaseURL: srv.URL, UniverseToken: "u-tok"})
	if err != nil {
		t.Fatalf("new resolver: %v", err)
	}
	res, err := r.ResolveMembers(context.Background(), clientRef(clientUniverseID), "2025-01-02")
	if err != nil {
		t.Fatalf("resolve members: %v", err)
	}
	if gotMethod != http.MethodPost || gotAuth != "Bearer u-tok" || gotCT != "application/json" || gotAsOf != "2025-01-02" {
		t.Fatalf("request shape = %s auth=%q ct=%q as_of=%q", gotMethod, gotAuth, gotCT, gotAsOf)
	}
	if res.UniverseID != clientUniverseID || res.ContentHash != hash || res.Status != "ok" ||
		res.PITEligible || res.PITAssertion != PITNotAsserted || len(res.Symbols) != 2 {
		t.Fatalf("resolution view = %+v", res)
	}
	if err := validateResearchResolution(res, clientRef(clientUniverseID), "2025-01-02"); err != nil {
		t.Fatalf("real-wire resolution rejected by consumer gate: %v", err)
	}
}

func TestResolveMembersFailurePaths(t *testing.T) {
	cases := []struct {
		name    string
		handler http.HandlerFunc
		want    error
	}{
		{"not_found", func(w http.ResponseWriter, r *http.Request) { http.NotFound(w, r) }, ErrRefNotFound},
		{"server_error", func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "boom", http.StatusInternalServerError) }, ErrUniverseResolverUnavailable},
		{"garbage_body", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("not json")) }, ErrUniverseResolverUnavailable},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			srv := httptest.NewServer(c.handler)
			t.Cleanup(srv.Close)
			r, err := NewOwnerResolver(OwnerHTTPOptions{UniverseBaseURL: srv.URL})
			if err != nil {
				t.Fatalf("new resolver: %v", err)
			}
			if _, err := r.ResolveMembers(context.Background(), clientRef(clientUniverseID), "2025-01-02"); !errors.Is(err, c.want) {
				t.Fatalf("members = %v, want %v", err, c.want)
			}
		})
	}
	// 传输层失败（服务已关）⇒ unavailable，不是「不存在」。
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	url := srv.URL
	srv.Close()
	r, err := NewOwnerResolver(OwnerHTTPOptions{UniverseBaseURL: url})
	if err != nil {
		t.Fatalf("new resolver: %v", err)
	}
	if _, err := r.ResolveMembers(context.Background(), clientRef(clientUniverseID), "2025-01-02"); !errors.Is(err, ErrUniverseResolverUnavailable) {
		t.Fatalf("transport failure = %v, want ErrUniverseResolverUnavailable", err)
	}
	// 空 as_of ⇒ invalid input（不发请求）。
	srv2 := realOwnerFixture(t, strings.Repeat("b", 64))
	r2, err := NewOwnerResolver(OwnerHTTPOptions{UniverseBaseURL: srv2.URL})
	if err != nil {
		t.Fatalf("new resolver: %v", err)
	}
	if _, err := r2.ResolveMembers(context.Background(), clientRef(clientUniverseID), " "); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("empty as_of = %v, want ErrInvalidInput", err)
	}
}

func TestHTTPCalendarRealWire(t *testing.T) {
	var gotStart, gotEnd, gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/trading/calendar" || r.Method != http.MethodGet {
			http.NotFound(w, r)
			return
		}
		gotStart, gotEnd, gotAuth = r.URL.Query().Get("start"), r.URL.Query().Get("end"), r.Header.Get("Authorization")
		_, _ = w.Write([]byte(`{"trading_days":["2025-01-02","2025-01-03"]}`))
	}))
	t.Cleanup(srv.Close)
	cal, err := NewHTTPCalendar(srv.URL, "cal-tok")
	if err != nil {
		t.Fatalf("new calendar: %v", err)
	}
	days, err := cal.TradingDays(context.Background(), "2025-01-02", "2025-01-03")
	if err != nil {
		t.Fatalf("trading days: %v", err)
	}
	if gotStart != "2025-01-02" || gotEnd != "2025-01-03" || gotAuth != "Bearer cal-tok" {
		t.Fatalf("request shape = start=%q end=%q auth=%q", gotStart, gotEnd, gotAuth)
	}
	want := []time.Time{time.Date(2025, 1, 2, 0, 0, 0, 0, time.UTC), time.Date(2025, 1, 3, 0, 0, 0, 0, time.UTC)}
	if len(days) != 2 || !days[0].Equal(want[0]) || !days[1].Equal(want[1]) {
		t.Fatalf("days = %v, want %v", days, want)
	}
}

func TestHTTPCalendarFailurePaths(t *testing.T) {
	cases := []struct {
		name string
		body string
		code int
	}{
		{"empty_days", `{"trading_days":[]}`, http.StatusOK},
		{"bad_shape", `{"days":["2025-01-02"]}`, http.StatusOK},
		{"bad_date", `{"trading_days":["01/02/2025"]}`, http.StatusOK},
		{"server_error", `boom`, http.StatusInternalServerError},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(c.code)
				_, _ = w.Write([]byte(c.body))
			}))
			t.Cleanup(srv.Close)
			cal, err := NewHTTPCalendar(srv.URL, "")
			if err != nil {
				t.Fatalf("new calendar: %v", err)
			}
			if _, err := cal.TradingDays(context.Background(), "2025-01-02", "2025-01-03"); !errors.Is(err, ErrCalendarUnavailable) {
				t.Fatalf("calendar = %v, want ErrCalendarUnavailable（不猜、不降级成自然日）", err)
			}
		})
	}
	if _, err := NewHTTPCalendar("", ""); err == nil {
		t.Fatal("empty base url accepted, want assembly error")
	}
	cal, err := NewHTTPCalendar("http://127.0.0.1:1", "")
	if err != nil {
		t.Fatalf("new calendar: %v", err)
	}
	if _, err := cal.TradingDays(context.Background(), " ", "2025-01-03"); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("empty start = %v, want ErrInvalidInput", err)
	}
}
