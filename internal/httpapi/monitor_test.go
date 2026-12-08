package httpapi

// V3 M3b T10：两条监控路由的 HTTP 面判据 —— 门禁（缺凭证 401 / 角色不足 403）、
// 参数错误 400、查无行 404、reporter 未装配 503。

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ruoxizhnya/tellurion-kit/auth"

	"tellurion-orchestration/internal/monitor"
	"tellurion-orchestration/internal/queue"
)

func newMonitorServer(t *testing.T) (*Server, *monitor.MemoryEvidence, *auth.TokenService) {
	t.Helper()
	clock := func() time.Time { return time.Date(2026, 12, 5, 9, 0, 0, 0, time.UTC) }
	evidence := monitor.NewMemoryEvidence(monitor.MemoryOptions{Now: clock})
	// reporter 留 nil：读面可用，写面必须 fail-closed（503 monitor_reporter_unwired）。
	svc := monitor.New(monitor.Deps{Evidence: evidence})
	tokens := auth.NewTokenService(auth.Config{JWTSecret: []byte("monitor-http-secret")})
	server := New(queue.NewMemory(queue.MemoryOptions{Now: clock}),
		WithMonitor(svc),
		WithAuthorizer(NewAuthorizer(tokens)),
	)
	return server, evidence, tokens
}

func TestMonitorRoutesRequireCredentials(t *testing.T) {
	server, _, _ := newMonitorServer(t)
	for _, rt := range []struct{ method, path string }{
		{http.MethodPost, "/api/monitor/actual-vs-expected"},
		{http.MethodGet, "/api/monitor/actual-vs-expected?definition_hash=x&period_start=2026-12-01&period_end=2026-12-05"},
	} {
		rec := httptest.NewRecorder()
		server.Handler().ServeHTTP(rec, httptest.NewRequest(rt.method, rt.path, strings.NewReader(`{}`)))
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("%s %s without token = %d, want 401", rt.method, rt.path, rec.Code)
		}
	}
}

func TestMonitorWriteRouteRejectsViewer(t *testing.T) {
	server, _, tokens := newMonitorServer(t)
	req := httptest.NewRequest(http.MethodPost, "/api/monitor/actual-vs-expected", strings.NewReader(`{}`))
	req.Header.Set("Authorization", "Bearer "+mustToken(t, tokens, "viewer"))
	rec := httptest.NewRecorder()
	server.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("viewer POST = %d, want 403（触发是 trader / admin / service）", rec.Code)
	}
}

func TestMonitorPostInvalidTargetIs400(t *testing.T) {
	server, evidence, tokens := newMonitorServer(t)
	req := httptest.NewRequest(http.MethodPost, "/api/monitor/actual-vs-expected", strings.NewReader(`{"period_start":"2026-12-05"}`))
	req.Header.Set("Authorization", "Bearer "+mustToken(t, tokens, "trader"))
	rec := httptest.NewRecorder()
	server.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("POST incomplete target = %d, want 400", rec.Code)
	}
	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode error body: %v", err)
	}
	if body["code"] != "invalid_params" {
		t.Fatalf("code = %v, want invalid_params", body["code"])
	}
	if evidence.Len() != 0 {
		t.Fatalf("ledger rows = %d, want 0", evidence.Len())
	}
}

func TestMonitorGetUnknownPeriodIs404(t *testing.T) {
	server, _, tokens := newMonitorServer(t)
	req := httptest.NewRequest(http.MethodGet,
		"/api/monitor/actual-vs-expected?definition_hash="+strings.Repeat("a", 64)+"&period_start=2026-12-01&period_end=2026-12-05", nil)
	req.Header.Set("Authorization", "Bearer "+mustToken(t, tokens, "viewer"))
	rec := httptest.NewRecorder()
	server.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("GET unknown snapshot = %d, want 404", rec.Code)
	}
	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode error body: %v", err)
	}
	if body["code"] != "monitor_snapshot_not_found" {
		t.Fatalf("code = %v, want monitor_snapshot_not_found", body["code"])
	}
}

func TestMonitorGetMissingDefinitionIs400(t *testing.T) {
	server, _, tokens := newMonitorServer(t)
	req := httptest.NewRequest(http.MethodGet, "/api/monitor/actual-vs-expected?period_start=2026-12-01&period_end=2026-12-05", nil)
	req.Header.Set("Authorization", "Bearer "+mustToken(t, tokens, "viewer"))
	rec := httptest.NewRecorder()
	server.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("GET without definition_hash = %d, want 400", rec.Code)
	}
}
