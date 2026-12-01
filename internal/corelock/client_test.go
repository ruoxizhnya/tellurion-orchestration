package corelock_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ruoxizhnya/tellurion-contracts/domain"
	"github.com/ruoxizhnya/tellurion-contracts/run"

	"tellurion-orchestration/internal/corelock"
)

func lockRequest() run.WindowLockRequest {
	return run.WindowLockRequest{
		TradingDays:       []string{"2026-01-02", "2026-01-05"},
		WalkForwardParams: domain.WalkForwardParams{TrainDays: intPtr(250)},
		PurgeEmbargo:      &run.PurgeEmbargoSpec{PurgeDays: 5, EmbargoDays: 3},
	}
}

func intPtr(v int) *int { return &v }

func TestSign_SendsContractPayloadAndReturnsLock(t *testing.T) {
	var got run.WindowLockRequest
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/walkforward/window-lock" {
			t.Errorf("path = %q", r.URL.Path)
		}
		if r.Header.Get("Authorization") != "Bearer tok" {
			t.Errorf("authorization = %q", r.Header.Get("Authorization"))
		}
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Errorf("decode: %v", err)
		}
		_ = json.NewEncoder(w).Encode(run.WindowLockResponse{
			TestWindowLock: run.OOSLock{
				Params: run.WindowParams{TrainDays: 250, TestDays: 60, StepDays: 60, MinTrainDays: 125},
				Gap:    run.PurgeEmbargoSpec{PurgeDays: 5, EmbargoDays: 3},
				Folds:  []run.LockedFold{{Fold: 1, TrainStart: "2025-01-02", TrainEnd: "2026-01-01", TestStart: "2026-01-12", TestEnd: "2026-04-01"}},
				Digest: "abc",
			},
			OOSStatus: "locked",
			OOSValid:  true,
			IssuedAt:  "2026-12-01T00:00:00Z",
		})
	}))
	defer srv.Close()

	client := corelock.New(srv.URL, "tok", 0)
	resp, err := client.Sign(context.Background(), lockRequest())
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}
	if resp.TestWindowLock.Digest != "abc" || len(resp.TestWindowLock.Folds) != 1 {
		t.Fatalf("response = %+v", resp)
	}
	if len(got.TradingDays) != 2 || got.PurgeEmbargo == nil || got.PurgeEmbargo.Gap() != 8 {
		t.Fatalf("request payload = %+v（隔离带必须原样递过去）", got)
	}
}

func TestSign_RejectsNonCredential(t *testing.T) {
	cases := map[string]string{
		"400":          `{"error":"walk_forward.purge_embargo 必填"}`,
		"unlocked":     `{"test_window_lock":{},"oos_status":"unlocked","oos_valid":false,"issued_at":"x"}`,
		"empty digest": `{"test_window_lock":{},"oos_status":"locked","oos_valid":true,"issued_at":"x"}`,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if name == "400" {
					w.WriteHeader(http.StatusBadRequest)
				}
				_, _ = w.Write([]byte(body))
			}))
			defer srv.Close()

			if _, err := corelock.New(srv.URL, "", 0).Sign(context.Background(), lockRequest()); err == nil {
				t.Fatal("不是有效凭证必须报错（continue 下去只会产出不能当证据的报告）")
			}
		})
	}
}

func TestSign_WrapsTransportError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	url := srv.URL
	srv.Close() // 立刻关掉：模拟 core 不可达

	_, err := corelock.New(url, "", 0).Sign(context.Background(), lockRequest())
	if err == nil || !strings.Contains(err.Error(), "window-lock") {
		t.Fatalf("err = %v, want 指向 window-lock 的传输错误", err)
	}
	if errors.Is(err, corelock.ErrRejected) {
		t.Fatal("传输错误不是「签发方拒收」，不能被当成 4xx")
	}
}

// TestSign_ClassifiesHTTPStatus 钉住「4xx 给调用方、5xx 给依赖不可用」的分流：
// 400 是这份计划签发方不收（调用方改参数就能过），500 是签发方自己坏了。
// 两者曾经都被折成 internal 500，排查时分不清是谁的错。
func TestSign_ClassifiesHTTPStatus(t *testing.T) {
	cases := map[string]struct {
		status   int
		rejected bool
	}{
		"400": {http.StatusBadRequest, true},
		"422": {http.StatusUnprocessableEntity, true},
		"500": {http.StatusInternalServerError, false},
		"503": {http.StatusServiceUnavailable, false},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(c.status)
				_, _ = w.Write([]byte(`{"error":"walk_forward_params.min_train_days 必须是正整数"}`))
			}))
			defer srv.Close()

			_, err := corelock.New(srv.URL, "", 0).Sign(context.Background(), lockRequest())
			if err == nil {
				t.Fatal("非 200 必须报错")
			}
			if got := errors.Is(err, corelock.ErrRejected); got != c.rejected {
				t.Fatalf("errors.Is(ErrRejected) = %v, want %v（status %d）", got, c.rejected, c.status)
			}
			var se *corelock.StatusError
			if !errors.As(err, &se) || se.StatusCode != c.status {
				t.Fatalf("err = %v, want *StatusError status=%d", err, c.status)
			}
			if !strings.Contains(se.Body, "min_train_days") {
				t.Fatalf("响应体丢了：%q", se.Body)
			}
		})
	}
}
