package forwardpaper

// HTTPRunner 的 wire 用例（V3 M2 T7）：请求形状、响应解码、状态码折哨兵。
// core 侧（T8 的 cmd/paperday）落地前，这里钉住端口 wire 的本仓一侧。

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestHTTPRunnerRunDayWire(t *testing.T) {
	var gotPath, gotBody string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		buf := make([]byte, r.ContentLength)
		_, _ = r.Body.Read(buf)
		gotBody = string(buf)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"paper_id":"fp-1","trading_day":"2026-12-08","state":"running",` +
			`"run_id":"core-run-1","decision_id":"d1","filled":3,` +
			`"metrics":{"max_drawdown":0.03,"data_gap_days":0}}`))
	}))
	defer srv.Close()

	runner, err := NewHTTPRunner(srv.URL, "tok")
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	spec := validSpec("fp-1")
	rec, err := runner.RunDay(context.Background(), spec, "2026-12-08")
	if err != nil {
		t.Fatalf("run-day: %v", err)
	}
	if gotPath != "/api/paper/run-day" {
		t.Fatalf("path = %s", gotPath)
	}
	if !strings.Contains(gotBody, `"trading_day":"2026-12-08"`) || !strings.Contains(gotBody, `"spec":`) {
		t.Fatalf("请求体必须带 spec 原文与 trading_day：%s", gotBody)
	}
	if rec.Filled != 3 || rec.RunID != "core-run-1" {
		t.Fatalf("wire 字段回读失真：%+v", rec.RunRecord)
	}
	if rec.Metrics["max_drawdown"] != 0.03 {
		t.Fatalf("metrics 必须解出（停止条件的唯一输入）：%v", rec.Metrics)
	}
	if err := rec.Validate(); err != nil {
		t.Fatalf("runner 回报行必须过契约 Validate：%v", err)
	}
}

func TestHTTPRunnerClassifiesStatus(t *testing.T) {
	tests := []struct {
		status int
		body   string
		want   error
	}{
		{http.StatusNotFound, `{"code":"paper_unknown"}`, ErrRunnerRejected},
		{http.StatusConflict, `{"code":"already_ran"}`, ErrRunnerRejected},
		{http.StatusInternalServerError, "boom", ErrRunnerUnavailable},
	}
	for _, tt := range tests {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(tt.status)
			_, _ = w.Write([]byte(tt.body))
		}))
		runner, err := NewHTTPRunner(srv.URL, "")
		if err != nil {
			t.Fatalf("new: %v", err)
		}
		_, err = runner.RunDay(context.Background(), validSpec("fp-1"), "2026-12-08")
		srv.Close()
		if !errors.Is(err, tt.want) {
			t.Fatalf("status %d: err = %v, want %v", tt.status, err, tt.want)
		}
	}
	// 解析失败也归 rejected（200 但响应不是 RunRecord）。
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`not-json`))
	}))
	defer srv.Close()
	runner, _ := NewHTTPRunner(srv.URL, "")
	if _, err := runner.RunDay(context.Background(), validSpec("fp-1"), "2026-12-08"); !errors.Is(err, ErrRunnerRejected) {
		t.Fatalf("解析失败应 rejected，得到 %v", err)
	}
	// 基地址空即拒绝（装配层在 URL 未配置时不构造，这里钉构造函数本身的闸）。
	if _, err := NewHTTPRunner("  ", ""); err == nil {
		t.Fatal("空 baseURL 必须拒绝")
	}
}
