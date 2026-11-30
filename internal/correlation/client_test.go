package correlation_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"tellurion-orchestration/internal/correlation"
)

func TestNewRejectsUnusableBaseURL(t *testing.T) {
	for _, base := range []string{"", "   ", "localhost:8089", "ftp://analytics", "http://[::1", "http:///path"} {
		if _, err := correlation.New(base); err == nil {
			t.Fatalf("New(%q) must fail", base)
		}
	}
	if _, err := correlation.New("http://127.0.0.1:8089/"); err != nil {
		t.Fatalf("New: %v", err)
	}
}

func TestCorrelate_SendsContractShapeAndReturnsVerbatimBody(t *testing.T) {
	const body = `{"rolling":[],"pass":false,"method_version":"pearson-rolling-v2"}`
	var gotPath, gotAuth string
	var gotReq correlation.Request
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		raw, _ := io.ReadAll(r.Body)
		if err := json.Unmarshal(raw, &gotReq); err != nil {
			t.Errorf("decode upstream request: %v", err)
		}
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, body)
	}))
	defer srv.Close()

	client, err := correlation.New(srv.URL, correlation.Options{Token: "svc-token"})
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Correlate(t.Context(), correlation.Request{
		BaselineRunIDs: []string{"run-v1"},
		CandidateRunID: "run-v2",
		Window:         60,
		Threshold:      0.5,
	})
	if err != nil {
		t.Fatalf("Correlate: %v", err)
	}
	if gotPath != "/api/analysis/correlation" {
		t.Fatalf("upstream path = %q", gotPath)
	}
	if gotAuth != "Bearer svc-token" {
		t.Fatalf("authorization = %q", gotAuth)
	}
	if gotReq.CandidateRunID != "run-v2" || gotReq.Window != 60 || gotReq.Threshold != 0.5 ||
		len(gotReq.BaselineRunIDs) != 1 {
		t.Fatalf("upstream request = %+v", gotReq)
	}
	if resp.StatusCode != http.StatusOK || string(resp.Body) != body {
		t.Fatalf("response = %d %s, want the verbatim body", resp.StatusCode, resp.Body)
	}
	if v, ok := correlation.MethodVersion(resp.Body); !ok || v != "pearson-rolling-v2" {
		t.Fatalf("MethodVersion = %q, %t", v, ok)
	}
}

func TestCorrelate_PassesThroughUpstreamErrors(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusConflict)
		_, _ = io.WriteString(w, `{"error":"incomplete","code":"run_result_incomplete"}`)
	}))
	defer srv.Close()
	client, err := correlation.New(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Correlate(t.Context(), correlation.Request{CandidateRunID: "r"})
	if err != nil {
		t.Fatalf("4xx must not be a transport error: %v", err)
	}
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("status = %d, want 409", resp.StatusCode)
	}
	if code := correlation.ErrorCode(resp.Body); code != "run_result_incomplete" {
		t.Fatalf("ErrorCode = %q", code)
	}
}

func TestCorrelate_TransportFailureIsAnError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	url := srv.URL
	srv.Close()
	client, err := correlation.New(url)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Correlate(t.Context(), correlation.Request{CandidateRunID: "r"}); err == nil {
		t.Fatal("closed upstream must surface a transport error")
	}
}

func TestCorrelate_HonoursContextCancellation(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer srv.Close()
	client, err := correlation.New(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := client.Correlate(ctx, correlation.Request{CandidateRunID: "r"}); err == nil {
		t.Fatal("cancelled context must fail the call")
	}
}

func TestMethodVersionRejectsMissingOrEmpty(t *testing.T) {
	for _, body := range []string{``, `{}`, `{"method_version":""}`, `{"method_version":"  "}`, `not json`} {
		if _, ok := correlation.MethodVersion([]byte(body)); ok {
			t.Fatalf("MethodVersion(%q) must be false", body)
		}
	}
	if code := correlation.ErrorCode([]byte(`{"error":"x"}`)); code != "" {
		t.Fatalf("ErrorCode = %q, want empty", code)
	}
	if code := correlation.ErrorCode([]byte(`not json`)); code != "" {
		t.Fatalf("ErrorCode(invalid) = %q, want empty", code)
	}
}

// 读响应体失败必须冒成 error（不是静默空证据）。
type brokenBody struct{}

func (brokenBody) Read([]byte) (int, error) { return 0, errors.New("connection reset") }
func (brokenBody) Close() error             { return nil }

type brokenTransport struct{}

func (brokenTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: http.StatusOK, Body: brokenBody{}}, nil
}

func TestCorrelate_ReadFailureIsAnError(t *testing.T) {
	client, err := correlation.New("http://analytics.invalid",
		correlation.Options{HTTPClient: &http.Client{Transport: brokenTransport{}}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Correlate(t.Context(), correlation.Request{CandidateRunID: "r"}); err == nil {
		t.Fatal("broken response body must surface an error")
	}
}

func TestCorrelate_TruncatesOversizedBody(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, strings.Repeat("x", (1<<20)+10))
	}))
	defer srv.Close()
	client, err := correlation.New(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Correlate(t.Context(), correlation.Request{CandidateRunID: "r"})
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Body) != 1<<20 {
		t.Fatalf("body length = %d, want the 1 MiB cap", len(resp.Body))
	}
}
