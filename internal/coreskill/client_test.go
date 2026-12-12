package coreskill_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"tellurion-orchestration/internal/coreskill"
	"tellurion-orchestration/internal/queue"
)

// 锁定参数刻意带上小数的多余零与空格：逐字节断言才有意义（重新编码会变成 0.0003）。
const verbatimLocked = `{"fill_timing":"next_open", "slippage_rate":0.00030,"commission_rate":0.0001}`

// TestExecuteInjectsLockedParamsVerbatim 钉住「原样下发」：请求体里的
// `locked_params` 与技能行上的**原字节**逐字节相同，且请求对象原样跟在后面。
func TestExecuteInjectsLockedParamsVerbatim(t *testing.T) {
	backtest := `{"strategy_id":"s-1","universe":"600000.SH","start_date":"2026-01-01","initial_capital":100000}`

	var gotBody []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/backtest" {
			t.Errorf("path = %q, want /api/backtest", r.URL.Path)
		}
		body, _ := io.ReadAll(r.Body)
		gotBody = body
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"core-run-9","status":"completed"}`))
	}))
	defer srv.Close()

	client, err := coreskill.New(srv.URL, coreskill.Options{Token: "tok"})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	outcome, err := client.Execute(context.Background(), queue.SkillJob{
		LockedParams: []byte(verbatimLocked),
		RequestJSON:  []byte(backtest),
	})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if outcome.ResultStatus != queue.ResultCompleted || outcome.CoreRunID != "core-run-9" {
		t.Fatalf("outcome = %+v, want completed / core-run-9", outcome)
	}

	want := `{"locked_params":` + verbatimLocked + `,` + backtest[1:]
	if string(gotBody) != want {
		t.Fatalf("request body =\n  %s\nwant\n  %s", gotBody, want)
	}
	// 逐字节包含还不够：整串相等已覆盖，但这条把「原字节」单独钉出来，
	// 断言失败时的报错能直接指向它。
	if !json.Valid(gotBody) {
		t.Fatalf("spliced body is not valid JSON: %s", gotBody)
	}
}

// TestExecuteClassifiesUpstreamFailures 钉住可重试/不可重试的分类与错误码透传。
func TestExecuteClassifiesUpstreamFailures(t *testing.T) {
	cases := []struct {
		name      string
		status    int
		body      string
		retryable bool
		code      string
	}{
		{
			name: "params_unlocked_is_definitive", status: http.StatusBadRequest,
			body:      `{"error":"backtest refused: locked_params is required","code":"params_unlocked"}`,
			retryable: false, code: "params_unlocked",
		},
		{
			name: "locked_params_drift_is_definitive", status: http.StatusBadRequest,
			body:      `{"error":"slippage_rate drifted","code":"locked_params_drift"}`,
			retryable: false, code: "locked_params_drift",
		},
		{
			name: "server_error_is_retryable", status: http.StatusServiceUnavailable,
			body: `{"error":"engine busy"}`, retryable: true, code: "core_status_503",
		},
		{
			name: "rate_limited_is_retryable", status: http.StatusTooManyRequests,
			body: `{"error":"slow down","code":"rate_limited"}`, retryable: true, code: "rate_limited",
		},
		{
			name: "unauthorized_is_not_retryable", status: http.StatusUnauthorized,
			body:      `{"error":"authentication required","code":"unauthenticated"}`,
			retryable: false, code: "unauthenticated",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()

			client, err := coreskill.New(srv.URL)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			_, err = client.Execute(context.Background(), queue.SkillJob{
				LockedParams: []byte(`{}`),
				RequestJSON:  []byte(`{}`),
			})
			var se *queue.SkillExecError
			if !asExecError(err, &se) {
				t.Fatalf("err = %v, want *queue.SkillExecError", err)
			}
			if se.Retryable != tc.retryable {
				t.Fatalf("retryable = %v, want %v", se.Retryable, tc.retryable)
			}
			if se.Code != tc.code {
				t.Fatalf("code = %q, want %q", se.Code, tc.code)
			}
			if se.UpstreamStatus != tc.status {
				t.Fatalf("upstream status = %d, want %d", se.UpstreamStatus, tc.status)
			}
		})
	}
}

// TestExecuteNetworkFailureIsRetryable：对端没起来是传输层失败，可以重试。
func TestExecuteNetworkFailureIsRetryable(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	url := srv.URL
	srv.Close()

	client, err := coreskill.New(url)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	_, err = client.Execute(context.Background(), queue.SkillJob{LockedParams: []byte(`{}`), RequestJSON: []byte(`{}`)})
	var se *queue.SkillExecError
	if !asExecError(err, &se) || !se.Retryable || se.Code != "core_unreachable" {
		t.Fatalf("err = %v, want retryable core_unreachable", err)
	}
}

// TestExecuteAcceptsAsync202JobID 钉住 core 异步腿的真实响应形状（C1）：
// `POST /api/backtest` 的 `strategy_id + universe` 形状回 202 + `job_id`
// （不是同步腿的 `id`）。202 不轮询——job_id = 「已受理」的证据，本仓把它
// 挂成 core_run_id 后即收尾。
func TestExecuteAcceptsAsync202JobID(t *testing.T) {
	var gotBody []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotBody, _ = io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"job_id":"core-job-7","status":"pending","queued":true,"idempotent_replay":false}`))
	}))
	defer srv.Close()

	client, err := coreskill.New(srv.URL)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	backtest := `{"strategy_id":"s-1","universe":"600000.SH","start_date":"2026-01-01"}`
	outcome, err := client.Execute(context.Background(), queue.SkillJob{
		LockedParams: []byte(verbatimLocked),
		RequestJSON:  []byte(backtest),
	})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if outcome.ResultStatus != queue.ResultCompleted || outcome.CoreRunID != "core-job-7" {
		t.Fatalf("outcome = %+v, want completed / core-job-7（202 只算已受理）", outcome)
	}
	// 请求体必须带 core 异步形状的两件套（缺 universe 会被真 core 400）。
	var sent map[string]json.RawMessage
	if err := json.Unmarshal(gotBody, &sent); err != nil {
		t.Fatalf("request body is not JSON: %v (%s)", err, gotBody)
	}
	for _, field := range []string{"strategy_id", "universe"} {
		var s string
		if err := json.Unmarshal(sent[field], &s); err != nil || s == "" {
			t.Fatalf("request body.%s = %s, want non-empty string", field, sent[field])
		}
	}
}

// TestExecuteHonorsTimeoutOption：装配侧覆盖 DefaultTimeout 的旋钮必须真的生效
// （生产装配用 skillSubmitTimeout，见 cmd/orchestrationservice）。
func TestExecuteHonorsTimeoutOption(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(150 * time.Millisecond)
		_, _ = w.Write([]byte(`{"id":"core-run-1","status":"completed"}`))
	}))
	defer srv.Close()

	client, err := coreskill.New(srv.URL, coreskill.Options{Timeout: 20 * time.Millisecond})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	_, err = client.Execute(context.Background(), queue.SkillJob{LockedParams: []byte(`{}`), RequestJSON: []byte(`{}`)})
	var se *queue.SkillExecError
	if !asExecError(err, &se) || !se.Retryable || se.Code != "core_unreachable" {
		t.Fatalf("err = %v, want retryable core_unreachable（注入的 20ms 超时必须生效）", err)
	}
}

// TestExecuteRejectsOutcomeWithoutRunID：2xx 但没有 id 视为不可重试——
// 重试可能再造一个 core run，而这条结论无处可挂（证据缺一维）。
func TestExecuteRejectsOutcomeWithoutRunID(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"status":"completed"}`))
	}))
	defer srv.Close()

	client, err := coreskill.New(srv.URL)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	_, err = client.Execute(context.Background(), queue.SkillJob{LockedParams: []byte(`{}`), RequestJSON: []byte(`{}`)})
	var se *queue.SkillExecError
	if !asExecError(err, &se) || se.Retryable || se.Code != "core_response_invalid" {
		t.Fatalf("err = %v, want non-retryable core_response_invalid", err)
	}
}

// TestNewValidatesBaseURL：装配期拒绝非法地址（不要等第一次执行才发现）。
func TestNewValidatesBaseURL(t *testing.T) {
	for _, base := range []string{"", "   ", "localhost:8089", "ftp://x/y", "http:///nohost"} {
		if _, err := coreskill.New(base); err == nil {
			t.Fatalf("New(%q) = nil error, want assembly failure", base)
		}
	}
	if _, err := coreskill.New("http://127.0.0.1:8080/"); err != nil {
		t.Fatalf("New(valid) = %v, want nil", err)
	}
}

// asExecError 是 errors.As 的薄包装（避免测试文件再引 errors 包并与包内同名符号混淆）。
func asExecError(err error, target **queue.SkillExecError) bool {
	if err == nil {
		return false
	}
	se, ok := err.(*queue.SkillExecError)
	if ok {
		*target = se
	}
	return ok
}
