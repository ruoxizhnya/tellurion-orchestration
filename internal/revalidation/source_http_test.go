package revalidation

// SourceReader 的 HTTP 实现判据：状态码分类 + 严格解码（未知字段 / 尾部内容）。
//
// 这些用例只钉「搬运层」——响应语义（八条顺序 / 三态 / 身份）由 service 复核，
// 见 revalidation_test.go。分开钉是为了分清「core 没起」与「core 说了不认识的话」。

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestHTTPSourceReaderClassifiesStatus(t *testing.T) {
	cases := []struct {
		name    string
		status  int
		body    string
		wantErr error
	}{
		{"ok", http.StatusOK, `{"definition_hash":"` + testDefinition + `","observed_at":"` + testObservedAt + `","sources":[]}`, nil},
		{"server error", http.StatusInternalServerError, `{"error":"boom"}`, ErrSourceUnavailable},
		{"bad request", http.StatusBadRequest, `{"error":"invalid_params"}`, ErrSourceRejected},
		{"unknown field", http.StatusOK, `{"definition_hash":"` + testDefinition + `","observed_at":"` + testObservedAt + `","sources":[],"extra":1}`, ErrSourceMismatch},
		{"trailing content", http.StatusOK, `{"definition_hash":"` + testDefinition + `","observed_at":"` + testObservedAt + `","sources":[]}{}`, ErrSourceMismatch},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/api/paper/revalidation-sources" {
					t.Errorf("path = %q, want /api/paper/revalidation-sources", r.URL.Path)
				}
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer server.Close()

			reader, err := NewHTTPSourceReader(server.URL, "")
			if err != nil {
				t.Fatalf("NewHTTPSourceReader: %v", err)
			}
			_, err = reader.Observe(context.Background(), target())
			if tc.wantErr == nil {
				if err != nil {
					t.Fatalf("Observe: %v", err)
				}
				return
			}
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("err = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestHTTPSourceReaderRejectsEmptyBaseURL(t *testing.T) {
	if _, err := NewHTTPSourceReader("   ", ""); err == nil || !strings.Contains(err.Error(), "base url is required") {
		t.Fatalf("err = %v, want a named base-url error", err)
	}
}
