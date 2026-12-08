package httpapi

// V3 M3c T13：两条再验证路由的 HTTP 面判据 —— 门禁（401 / 403）、参数错误 400、
// 触发源未装配 503、201 新建 / 200 幂等读回、无行 GET = 200 空数组。

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ruoxizhnya/tellurion-contracts/lifecycle"
	"github.com/ruoxizhnya/tellurion-kit/auth"

	"tellurion-orchestration/internal/queue"
	"tellurion-orchestration/internal/revalidation"
)

const httpRevalidationDefinition = "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"

const httpRevalidationObservedAt = "2026-12-08T09:00:00Z"

// fakeRevalidationSource 是 SourceReader 的桩（八类 not_fired、坐标可寻址）。
type fakeRevalidationSource struct {
	calls int
}

func (f *fakeRevalidationSource) Observe(_ context.Context, target revalidation.Target) (revalidation.Response, error) {
	f.calls++
	kinds := []lifecycle.TriggerKind{
		lifecycle.TriggerSnapshotChanged,
		lifecycle.TriggerLabelChanged,
		lifecycle.TriggerDefinitionChanged,
		lifecycle.TriggerExecutionSemanticsChanged,
		lifecycle.TriggerDriftDetected,
		lifecycle.TriggerCostCapacityInvalid,
		lifecycle.TriggerDependencyUpgraded,
		lifecycle.TriggerDormantRestart,
	}
	sources := make([]revalidation.Source, 0, len(kinds))
	for _, kind := range kinds {
		sources = append(sources, revalidation.Source{
			Kind:      string(kind),
			State:     string(lifecycle.TriggerNotFired),
			SourceRef: "report://core/revalidation/" + string(kind),
		})
	}
	return revalidation.Response{
		DefinitionHash: target.DefinitionHash,
		ObservedAt:     httpRevalidationObservedAt,
		Sources:        sources,
	}, nil
}

func newRevalidationServer(t *testing.T, source revalidation.SourceReader) (*Server, *revalidation.MemoryEvidence, *auth.TokenService) {
	t.Helper()
	clock := func() time.Time { return time.Date(2026, 12, 8, 9, 0, 0, 0, time.UTC) }
	evidence := revalidation.NewMemoryEvidence(revalidation.MemoryOptions{Now: clock})
	tokens := auth.NewTokenService(auth.Config{JWTSecret: []byte("revalidation-http-secret")})
	server := New(queue.NewMemory(queue.MemoryOptions{Now: clock}),
		WithRevalidation(revalidation.New(revalidation.Deps{Source: source, Evidence: evidence})),
		WithAuthorizer(NewAuthorizer(tokens)),
	)
	return server, evidence, tokens
}

func revalidationTargetBody(observedAt string) string {
	return `{"definition_hash":"` + httpRevalidationDefinition + `","observed_at":"` + observedAt + `"}`
}

func TestRevalidationRoutesRequireCredentials(t *testing.T) {
	server, _, _ := newRevalidationServer(t, &fakeRevalidationSource{})
	for _, rt := range []struct{ method, path, body string }{
		{http.MethodPost, "/api/revalidation/triggers", revalidationTargetBody(httpRevalidationObservedAt)},
		{http.MethodGet, "/api/revalidation/triggers?definition_hash=" + httpRevalidationDefinition, ""},
	} {
		rec := httptest.NewRecorder()
		server.Handler().ServeHTTP(rec, httptest.NewRequest(rt.method, rt.path, strings.NewReader(rt.body)))
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("%s %s without token = %d, want 401", rt.method, rt.path, rec.Code)
		}
	}
}

func TestRevalidationWriteRouteRejectsViewer(t *testing.T) {
	server, _, tokens := newRevalidationServer(t, &fakeRevalidationSource{})
	req := httptest.NewRequest(http.MethodPost, "/api/revalidation/triggers",
		strings.NewReader(revalidationTargetBody(httpRevalidationObservedAt)))
	req.Header.Set("Authorization", "Bearer "+mustToken(t, tokens, "viewer"))
	rec := httptest.NewRecorder()
	server.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("viewer POST = %d, want 403（评估是 service 角色）", rec.Code)
	}
}

func TestRevalidationReadRouteAllowsViewer(t *testing.T) {
	server, _, tokens := newRevalidationServer(t, &fakeRevalidationSource{})
	req := httptest.NewRequest(http.MethodGet, "/api/revalidation/triggers?definition_hash="+httpRevalidationDefinition, nil)
	req.Header.Set("Authorization", "Bearer "+mustToken(t, tokens, "viewer"))
	rec := httptest.NewRecorder()
	server.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("viewer GET = %d, want 200", rec.Code)
	}
	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	triggers, ok := body["triggers"].([]any)
	if !ok {
		t.Fatalf("triggers = %T, want an array", body["triggers"])
	}
	if len(triggers) != 0 {
		t.Fatalf("triggers = %d, want 0（无行是空数组，不是 404）", len(triggers))
	}
}

func TestRevalidationPostInvalidTargetIs400(t *testing.T) {
	server, evidence, tokens := newRevalidationServer(t, &fakeRevalidationSource{})
	req := httptest.NewRequest(http.MethodPost, "/api/revalidation/triggers", strings.NewReader(`{"definition_hash":"abc"}`))
	req.Header.Set("Authorization", "Bearer "+mustServiceToken(t, tokens))
	rec := httptest.NewRecorder()
	server.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("POST bad target = %d, want 400", rec.Code)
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

func TestRevalidationPostUnwiredSourceIs503(t *testing.T) {
	server, _, tokens := newRevalidationServer(t, nil)
	req := httptest.NewRequest(http.MethodPost, "/api/revalidation/triggers",
		strings.NewReader(revalidationTargetBody(httpRevalidationObservedAt)))
	req.Header.Set("Authorization", "Bearer "+mustServiceToken(t, tokens))
	rec := httptest.NewRecorder()
	server.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("POST without core source = %d, want 503", rec.Code)
	}
	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode error body: %v", err)
	}
	if body["code"] != "revalidation_source_unwired" {
		t.Fatalf("code = %v, want revalidation_source_unwired", body["code"])
	}
}

func TestRevalidationPostThenIdempotentReadBack(t *testing.T) {
	source := &fakeRevalidationSource{}
	server, evidence, tokens := newRevalidationServer(t, source)
	token := mustServiceToken(t, tokens)

	post := func() (*httptest.ResponseRecorder, map[string]any) {
		req := httptest.NewRequest(http.MethodPost, "/api/revalidation/triggers",
			strings.NewReader(revalidationTargetBody(httpRevalidationObservedAt)))
		req.Header.Set("Authorization", "Bearer "+token)
		rec := httptest.NewRecorder()
		server.Handler().ServeHTTP(rec, req)
		var body map[string]any
		if rec.Code < 300 {
			if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
				t.Fatalf("decode POST body: %v", err)
			}
		}
		return rec, body
	}

	first, body := post()
	if first.Code != http.StatusCreated {
		t.Fatalf("first POST = %d, want 201 (body %s)", first.Code, first.Body.String())
	}
	triggers, ok := body["triggers"].([]any)
	if !ok || len(triggers) != 8 {
		t.Fatalf("triggers = %v, want 8 entries", body["triggers"])
	}
	if evidence.Len() != 8 {
		t.Fatalf("ledger rows = %d, want 8", evidence.Len())
	}

	second, body := post()
	if second.Code != http.StatusOK {
		t.Fatalf("second POST = %d, want 200（全幂等读回）", second.Code)
	}
	if source.calls != 1 {
		t.Fatalf("core called %d times, want 1", source.calls)
	}
	for i, raw := range body["triggers"].([]any) {
		entry, ok := raw.(map[string]any)
		if !ok {
			t.Fatalf("triggers[%d] = %T", i, raw)
		}
		if created, _ := entry["created"].(bool); created {
			t.Fatalf("triggers[%d].created = true, want false", i)
		}
	}
	if evidence.Len() != 8 {
		t.Fatalf("ledger rows = %d, want 8（幂等读回不得写第二行）", evidence.Len())
	}

	req := httptest.NewRequest(http.MethodGet, "/api/revalidation/triggers?definition_hash="+httpRevalidationDefinition, nil)
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	server.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET = %d, want 200", rec.Code)
	}
	var listBody struct {
		Triggers []struct {
			EvidenceID  string            `json:"evidence_id"`
			PayloadHash string            `json:"payload_hash"`
			Trigger     lifecycle.Trigger `json:"trigger"`
		} `json:"triggers"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &listBody); err != nil {
		t.Fatalf("decode GET body: %v", err)
	}
	if len(listBody.Triggers) != 8 {
		t.Fatalf("GET triggers = %d, want 8", len(listBody.Triggers))
	}
	if listBody.Triggers[0].EvidenceID == "" || listBody.Triggers[0].PayloadHash == "" {
		t.Fatalf("GET row 缺坐标：%+v", listBody.Triggers[0])
	}
	for _, row := range listBody.Triggers {
		if err := row.Trigger.Validate(); err != nil {
			t.Fatalf("GET trigger 不过契约校验：%v", err)
		}
	}
}
