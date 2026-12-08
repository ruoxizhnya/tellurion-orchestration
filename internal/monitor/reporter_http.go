package monitor

// Reporter 端口的 HTTP 实现（V3 M3b T10）。
//
// 上游是 core T8 的只读端点（`tellurion:cmd/paperday/monitor.go`），wire 约定：
//
//	POST {CORE_PAPER_URL}/api/paper/actual-vs-expected
//	body: {"spec": {…contracts forwardpaper.Spec 原文…},
//	       "tolerance": {…contracts dualrun.Tolerance…},
//	       "period_start": "YYYY-MM-DD", "period_end": "YYYY-MM-DD"}
//	200:  {…contracts monitor.ActualVsExpected…}
//	400 invalid_params / 409 spec_hash_mismatch / baseline_result_unusable /
//	503 paper_store_unavailable / 500 internal_error
//
// 本客户端只搬运、不重算：超时 / 连接失败 / 5xx 折 `ErrReporterUnavailable`（一行证据
// 都不写），4xx 折 `ErrReporterRejected`（请求或口径要改）。错误体截成一行带回，
// 便于部署侧看出是「core 没起」还是「这份 spec 它不收」。

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// Reporter 是 core 只读端点的客户端端口。
type Reporter interface {
	// Report 请求一份五维快照，返回**原始响应字节**（形状由调用方用
	// contracts `monitor.ParseActualVsExpected` 严格解码）。
	Report(ctx context.Context, target Target) ([]byte, error)
}

// HTTPReporter 是 Reporter 的 HTTP 实现。
type HTTPReporter struct {
	baseURL string
	token   string
	client  *http.Client
}

// 编译期断言。
var _ Reporter = (*HTTPReporter)(nil)

// NewHTTPReporter 构造客户端。baseURL 空即拒绝（不猜地址）；装配层在
// `CORE_PAPER_URL` 未配置时根本不构造（Reporter 保持 nil ⇒ POST 503）。
func NewHTTPReporter(baseURL, token string) (*HTTPReporter, error) {
	base := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if base == "" {
		return nil, fmt.Errorf("%w: core paper base url is required", ErrReporterRejected)
	}
	return &HTTPReporter{
		baseURL: base,
		token:   strings.TrimSpace(token),
		client:  &http.Client{Timeout: 60 * time.Second},
	}, nil
}

// Report 见 Reporter 契约。
func (c *HTTPReporter) Report(ctx context.Context, target Target) ([]byte, error) {
	payload, err := json.Marshal(struct {
		Spec        json.RawMessage `json:"spec"`
		Tolerance   json.RawMessage `json:"tolerance"`
		PeriodStart string          `json:"period_start"`
		PeriodEnd   string          `json:"period_end"`
	}{
		Spec:        mustRaw(target.Spec),
		Tolerance:   mustRaw(target.Tolerance),
		PeriodStart: target.PeriodStart,
		PeriodEnd:   target.PeriodEnd,
	})
	if err != nil {
		return nil, fmt.Errorf("%w: encode snapshot request: %v", ErrReporterRejected, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/api/paper/actual-vs-expected", bytes.NewReader(payload))
	if err != nil {
		return nil, fmt.Errorf("%w: build snapshot request: %v", ErrReporterRejected, err)
	}
	req.Header.Set("Content-Type", "application/json")
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%w: POST /api/paper/actual-vs-expected: %v", ErrReporterUnavailable, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return nil, fmt.Errorf("%w: read snapshot response: %v", ErrReporterUnavailable, err)
	}
	switch {
	case resp.StatusCode >= 500:
		return nil, fmt.Errorf("%w: POST /api/paper/actual-vs-expected: %d %s",
			ErrReporterUnavailable, resp.StatusCode, snippet(body))
	case resp.StatusCode >= 400:
		return nil, fmt.Errorf("%w: POST /api/paper/actual-vs-expected: %d %s",
			ErrReporterRejected, resp.StatusCode, snippet(body))
	}
	return body, nil
}

// mustRaw 把契约对象编码成原文字节。契约已经在 target.Validate 里校验过；
// 编码失败只可能是实现错误，按请求错误上抛（不吞）。
func mustRaw(value any) json.RawMessage {
	raw, err := json.Marshal(value)
	if err != nil {
		return json.RawMessage(`null`)
	}
	return raw
}

// snippet 把上游错误体截成可读的一行。
func snippet(body []byte) string {
	const max = 240
	s := strings.TrimSpace(string(body))
	if len(s) > max {
		return s[:max] + "…"
	}
	return s
}
