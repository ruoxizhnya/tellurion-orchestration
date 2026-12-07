package research

// C3 判据（core 读面）：状态码折哨兵 + 缺键即 nil（读不到 ≠ 0）+ 回执保留原字节。

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func newTestCore(t *testing.T, handler http.HandlerFunc) *HTTPCore {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	c, err := NewHTTPCore(srv.URL, "svc-token")
	if err != nil {
		t.Fatalf("NewHTTPCore: %v", err)
	}
	return c
}

func TestCoreRunResultPointerThreeStates(t *testing.T) {
	var gotPath, gotAuth string
	c := newTestCore(t, func(w http.ResponseWriter, r *http.Request) {
		gotPath, gotAuth = r.URL.Path, r.Header.Get("Authorization")
		// total_trades / max_drawdown 缺键：core 的数值字段带 omitempty，
		// 缺键必须解成 nil（读不到），不能兜成 0。
		_, _ = w.Write([]byte(`{"id":"run-1","status":"completed","sharpe_ratio":0.0,"total_return":-0.04}`))
	})
	res, err := c.RunResult(context.Background(), "run-1")
	if err != nil {
		t.Fatalf("RunResult: %v", err)
	}
	if gotPath != "/api/backtest/run-1/report" || gotAuth != "Bearer svc-token" {
		t.Fatalf("request = %s auth=%q", gotPath, gotAuth)
	}
	if !res.Completed() {
		t.Fatalf("status = %q", res.Status)
	}
	if res.SharpeRatio == nil || *res.SharpeRatio != 0 {
		t.Fatalf("explicit 0 sharpe = %v, want pointer to 0", res.SharpeRatio)
	}
	if res.MaxDrawdown != nil || res.TotalTrades != nil {
		t.Fatalf("missing keys must be nil: dd=%v trades=%v", res.MaxDrawdown, res.TotalTrades)
	}
}

func TestCoreRunResultStatusCodes(t *testing.T) {
	cases := []struct {
		status int
		want   error
	}{
		{http.StatusNotFound, ErrRunNotFound},
		{http.StatusConflict, ErrRunNotReady},
		{http.StatusInternalServerError, ErrCoreUnavailable},
		{http.StatusBadRequest, ErrCoreRejected},
	}
	for _, tc := range cases {
		c := newTestCore(t, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(tc.status)
			_, _ = w.Write([]byte(`{"error":"boom"}`))
		})
		if _, err := c.RunResult(context.Background(), "run-x"); !errors.Is(err, tc.want) {
			t.Fatalf("status %d = %v, want %v", tc.status, err, tc.want)
		}
	}
}

func TestCoreRunResultRejectsEmptyRunID(t *testing.T) {
	c, err := NewHTTPCore("http://127.0.0.1:1", "")
	if err != nil {
		t.Fatalf("NewHTTPCore: %v", err)
	}
	if _, err := c.RunResult(context.Background(), "  "); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("empty run id = %v, want ErrInvalidInput", err)
	}
	if _, err := NewHTTPCore("  ", ""); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("empty base url = %v, want ErrInvalidInput", err)
	}
}

func TestCoreWindowMetricsKeepsRawBody(t *testing.T) {
	body := `{"windows":3,"pass_rate":0,"avg_test_sharpe":-1.3683,"overall_pass":false}`
	var gotBody struct {
		Windows []struct {
			TrainSharpe     *float64 `json:"train_sharpe"`
			TestSharpe      *float64 `json:"test_sharpe"`
			TestReturn      *float64 `json:"test_return"`
			TestMaxDrawdown *float64 `json:"test_max_drawdown"`
		} `json:"windows"`
	}
	c := newTestCore(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/walkforward/metrics" {
			t.Errorf("request = %s %s", r.Method, r.URL.Path)
		}
		if err := json.NewDecoder(r.Body).Decode(&gotBody); err != nil {
			t.Errorf("decode: %v", err)
		}
		_, _ = w.Write([]byte(body))
	})
	report, err := c.WindowMetrics(context.Background(), []CoreWindowMetrics{
		{TrainSharpe: f64Ptr(0.5), TestSharpe: f64Ptr(-1.2), TestReturn: f64Ptr(-0.04), TestMaxDrawdown: f64Ptr(-0.11)},
	})
	if err != nil {
		t.Fatalf("WindowMetrics: %v", err)
	}
	if string(report.Body) != body {
		t.Fatalf("raw body = %s", report.Body)
	}
	if report.Windows != 3 || report.OverallPass || report.PassRate != 0 || report.AvgTestSharpe != -1.3683 {
		t.Fatalf("report = %+v", report)
	}
	if len(gotBody.Windows) != 1 || gotBody.Windows[0].TestSharpe == nil || *gotBody.Windows[0].TestSharpe != -1.2 {
		t.Fatalf("sent windows = %+v", gotBody.Windows)
	}
	// nil 指标原样发出去（core 侧会 400，本包不替它补 0）。
	if _, err := c.WindowMetrics(context.Background(), nil); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("empty windows = %v, want ErrInvalidInput", err)
	}
}

func TestCoreUnreachableIsDependencyError(t *testing.T) {
	c, err := NewHTTPCore("http://127.0.0.1:1", "")
	if err != nil {
		t.Fatalf("NewHTTPCore: %v", err)
	}
	if _, err := c.RunResult(context.Background(), "run-1"); !errors.Is(err, ErrCoreUnavailable) {
		t.Fatalf("unreachable = %v, want ErrCoreUnavailable", err)
	}
}

func TestCoreDecodeFailureIsRejected(t *testing.T) {
	c := newTestCore(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`not-json`))
	})
	if _, err := c.RunResult(context.Background(), "run-1"); !errors.Is(err, ErrCoreRejected) {
		t.Fatalf("bad body = %v, want ErrCoreRejected", err)
	}
	if strings.TrimSpace(c.baseURL) == "" {
		t.Fatal("base url must be retained")
	}
}
