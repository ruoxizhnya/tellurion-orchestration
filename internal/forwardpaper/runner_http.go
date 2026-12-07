package forwardpaper

// Runner 端口的 HTTP 实现（V3 M2 T7）。
//
// 执行侧在 core T8 的 `cmd/paperday`（尚未落地）：本客户端按下面的 wire 约定打
// `CORE_PAPER_URL`，T8 落地后无需改本仓。约定（runner 端口的 wire，见
// docs/api-schema.md §13）：
//
//	POST {CORE_PAPER_URL}/api/paper/run-day
//	body: {"spec": {…预注册 Spec 原文…}, "trading_day": "YYYY-MM-DD"}
//	200:  {…contracts RunRecord 字段…, "metrics": {"max_drawdown": 0.12, …}}
//
// 本客户端只搬运、不重算：spec 原文由控制面下发（core 侧不持有 spec store），
// metrics 由 core 上报（本仓不推导任何指标）。非 2xx / 解析失败 / 缺 trading_day
// 回显一律 error——控制面不落行，「跑失败」与「跑成功但无成交」必须可区分。

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// Runner 上游的哨兵（HTTP 层折 502 / 503；与 research.HTTPCore 同一条先例）。
var (
	// ErrRunnerUnavailable：连接失败 / 超时 / 5xx —— 依赖不可用。
	ErrRunnerUnavailable = errors.New("forwardpaper: paper day runner is unavailable")
	// ErrRunnerRejected：runner 对本客户端的请求回 4xx —— 接线 / 口径问题。
	ErrRunnerRejected = errors.New("forwardpaper: paper day runner rejected the request")
)

// HTTPRunner 是 Runner 的 HTTP 实现。
type HTTPRunner struct {
	baseURL string
	token   string
	client  *http.Client
}

// 编译期断言。
var _ Runner = (*HTTPRunner)(nil)

// NewHTTPRunner 构造 runner 客户端。baseURL 空即拒绝（不猜地址）；
// 装配层在 `CORE_PAPER_URL` 未配置时根本不构造（Runner 保持 nil ⇒ Start 503）。
func NewHTTPRunner(baseURL, token string) (*HTTPRunner, error) {
	base := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if base == "" {
		return nil, fmt.Errorf("%w: core paper base url is required", ErrRunnerRejected)
	}
	return &HTTPRunner{
		baseURL: base,
		token:   strings.TrimSpace(token),
		client:  &http.Client{Timeout: 60 * time.Second},
	}, nil
}

// RunDay 见 Runner 契约。
func (c *HTTPRunner) RunDay(ctx context.Context, spec Spec, day string) (RunRecord, error) {
	payload, err := json.Marshal(struct {
		Spec       Spec   `json:"spec"`
		TradingDay string `json:"trading_day"`
	}{Spec: spec, TradingDay: day})
	if err != nil {
		return RunRecord{}, fmt.Errorf("%w: encode run-day request: %v", ErrRunnerRejected, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/api/paper/run-day", bytes.NewReader(payload))
	if err != nil {
		return RunRecord{}, fmt.Errorf("%w: build run-day request: %v", ErrRunnerRejected, err)
	}
	req.Header.Set("Content-Type", "application/json")
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return RunRecord{}, fmt.Errorf("%w: POST /api/paper/run-day: %v", ErrRunnerUnavailable, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return RunRecord{}, fmt.Errorf("%w: read run-day response: %v", ErrRunnerUnavailable, err)
	}
	switch {
	case resp.StatusCode >= 500:
		return RunRecord{}, fmt.Errorf("%w: POST /api/paper/run-day: %d %s", ErrRunnerUnavailable, resp.StatusCode, snippet(body))
	case resp.StatusCode >= 400:
		return RunRecord{}, fmt.Errorf("%w: POST /api/paper/run-day: %d %s", ErrRunnerRejected, resp.StatusCode, snippet(body))
	}
	var rec RunRecord
	if err := json.Unmarshal(body, &rec); err != nil {
		return RunRecord{}, fmt.Errorf("%w: decode run-day response: %v", ErrRunnerRejected, err)
	}
	return rec, nil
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
