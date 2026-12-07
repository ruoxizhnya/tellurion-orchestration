package research

// V3 M0-01 C3 · core 读面客户端（真实 replay 的指标来源）。
//
// 设计 §8 顺序表第 4 行：**core 不改代码**。本文件因此只做「按既有端点读」：
//
//   - `GET  /api/backtest/{id}/report`     —— 逐子 run 的结果体（指标 + total_trades）；
//   - `POST /api/walkforward/metrics`      —— 逐窗指标 → `overall_pass` 等汇总（唯一聚合口径）。
//
// 本包**不重算任何指标**、不推导 `overall_pass`、不把 metrics 端点当成交数来源
// （设计 §6.1）。它读不到就返回「读不到」，不按 0 兜底 ——
// `BacktestResponse` 的数值字段全部带 `omitempty`，缺键必须解成 nil，
// 真 0 与「没报」在 wire 上不可区分，所以本实现一律按 nil（读不到）处理。

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// core 读面的哨兵错误（HTTP 层按 docs/api-schema.md §2 的错误码表折状态码）。
var (
	// ErrCoreUnavailable：连接失败 / 超时 / 5xx —— 依赖不可用（结论 environment_failed）。
	ErrCoreUnavailable = errors.New("research: core read surface is unavailable")
	// ErrCoreRejected：core 对本包自己发出的请求回 4xx —— 接线/口径问题，不是「没数据」。
	ErrCoreRejected = errors.New("research: core rejected the request")
	// ErrRunNotReady：core 认识这条 run，但结果还没出来 / 跑失败了（409）。
	ErrRunNotReady = errors.New("research: backtest run is not finished or failed")
	// ErrRunNotFound：core 查不到这条 run（404）—— 账本不一致，不是「零成交」。
	ErrRunNotFound = errors.New("research: backtest run is unknown to core")
)

// CoreRunResult 是一条子 run 在 core 侧的结果快照。
//
// 四个指标一律指针：`nil` = 读不到（wire 缺键），`0` = 明确为 0。
// 消费侧不许把 nil 当 0（nil 会让 metrics 端点拒收，也让成交数变成「读不到」）。
type CoreRunResult struct {
	RunID       string
	Status      string
	SharpeRatio *float64
	TotalReturn *float64
	MaxDrawdown *float64
	TotalTrades *int
}

// Completed 报告该 run 是否已产出可用结果（core 的 result_status = completed）。
func (r CoreRunResult) Completed() bool {
	return strings.EqualFold(strings.TrimSpace(r.Status), "completed")
}

// CoreWindowMetrics 是喂给 core 聚合端点的一窗（四个必填数值，nil 即拒收）。
type CoreWindowMetrics struct {
	TrainSharpe     *float64
	TestSharpe      *float64
	TestReturn      *float64
	TestMaxDrawdown *float64
}

// CoreMetricsReport 是 core 聚合端点的回执。
//
// `Body` 是**原字节**：证据的 `report_hash` 取它的 sha256，读侧可逐字节回读。
// 本包只解释 `overall_pass` / `windows` / `pass_rate` / `avg_test_sharpe` 四个字段
// （报告口径由 core 的 `walkforward.MetricsFor` 独家产出）。
type CoreMetricsReport struct {
	Body          []byte
	Windows       int
	PassRate      float64
	AvgTestSharpe float64
	OverallPass   bool
}

// CoreSource 是 core 读面的 port（真实实现 = HTTPCore；测试 = 桩）。
type CoreSource interface {
	// RunResult 读一条子 run 的结果。404 ⇒ ErrRunNotFound；409 ⇒ ErrRunNotReady；
	// 连接/5xx ⇒ ErrCoreUnavailable；其它 4xx ⇒ ErrCoreRejected。
	RunResult(ctx context.Context, runID string) (*CoreRunResult, error)
	// WindowMetrics 把逐窗指标交给 core 聚合（唯一口径），回执带原字节。
	WindowMetrics(ctx context.Context, windows []CoreWindowMetrics) (*CoreMetricsReport, error)
}

// HTTPCore 是 CoreSource 的 HTTP 实现。
type HTTPCore struct {
	baseURL string
	token   string
	client  *http.Client
}

// 编译期断言：少一个方法就是装配期全红。
var _ CoreSource = (*HTTPCore)(nil)

// coreBodyLimit 是读回 body 的上限（报告体含 portfolio_values / trades，可能很大）。
const coreBodyLimit = 64 << 20

// NewHTTPCore 构造 core 读面客户端。baseURL 空即拒绝（不猜地址）。
func NewHTTPCore(baseURL, token string) (*HTTPCore, error) {
	base := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if base == "" {
		return nil, fmt.Errorf("%w: core base url is required", ErrInvalidInput)
	}
	return &HTTPCore{
		baseURL: base,
		token:   strings.TrimSpace(token),
		client:  &http.Client{Timeout: 60 * time.Second},
	}, nil
}

// RunResult 见 CoreSource。
func (c *HTTPCore) RunResult(ctx context.Context, runID string) (*CoreRunResult, error) {
	id := strings.TrimSpace(runID)
	if id == "" {
		return nil, fmt.Errorf("%w: run_id is required", ErrInvalidInput)
	}
	body, err := c.do(ctx, http.MethodGet, "/api/backtest/"+url.PathEscape(id)+"/report", nil)
	if err != nil {
		return nil, err
	}
	var wire struct {
		ID           string   `json:"id"`
		Status       string   `json:"status"`
		SharpeRatio  *float64 `json:"sharpe_ratio"`
		TotalReturn  *float64 `json:"total_return"`
		MaxDrawdown  *float64 `json:"max_drawdown"`
		TotalTrades  *int     `json:"total_trades"`
		ErrorMessage string   `json:"error"`
	}
	if err := json.Unmarshal(body, &wire); err != nil {
		return nil, fmt.Errorf("%w: decode report of run %s: %v", ErrCoreRejected, id, err)
	}
	return &CoreRunResult{
		RunID:       id,
		Status:      wire.Status,
		SharpeRatio: wire.SharpeRatio,
		TotalReturn: wire.TotalReturn,
		MaxDrawdown: wire.MaxDrawdown,
		TotalTrades: wire.TotalTrades,
	}, nil
}

// WindowMetrics 见 CoreSource。
func (c *HTTPCore) WindowMetrics(ctx context.Context, windows []CoreWindowMetrics) (*CoreMetricsReport, error) {
	if len(windows) == 0 {
		return nil, fmt.Errorf("%w: windows must not be empty", ErrInvalidInput)
	}
	payload := struct {
		Windows []struct {
			TrainSharpe     *float64 `json:"train_sharpe"`
			TestSharpe      *float64 `json:"test_sharpe"`
			TestReturn      *float64 `json:"test_return"`
			TestMaxDrawdown *float64 `json:"test_max_drawdown"`
		} `json:"windows"`
	}{Windows: make([]struct {
		TrainSharpe     *float64 `json:"train_sharpe"`
		TestSharpe      *float64 `json:"test_sharpe"`
		TestReturn      *float64 `json:"test_return"`
		TestMaxDrawdown *float64 `json:"test_max_drawdown"`
	}, 0, len(windows))}
	for _, w := range windows {
		payload.Windows = append(payload.Windows, struct {
			TrainSharpe     *float64 `json:"train_sharpe"`
			TestSharpe      *float64 `json:"test_sharpe"`
			TestReturn      *float64 `json:"test_return"`
			TestMaxDrawdown *float64 `json:"test_max_drawdown"`
		}{w.TrainSharpe, w.TestSharpe, w.TestReturn, w.TestMaxDrawdown})
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("%w: encode windows: %v", ErrInvalidInput, err)
	}
	body, err := c.do(ctx, http.MethodPost, "/api/walkforward/metrics", raw)
	if err != nil {
		return nil, err
	}
	var wire struct {
		Windows       int     `json:"windows"`
		PassRate      float64 `json:"pass_rate"`
		AvgTestSharpe float64 `json:"avg_test_sharpe"`
		OverallPass   bool    `json:"overall_pass"`
	}
	if err := json.Unmarshal(body, &wire); err != nil {
		return nil, fmt.Errorf("%w: decode metrics report: %v", ErrCoreRejected, err)
	}
	return &CoreMetricsReport{
		Body:          body,
		Windows:       wire.Windows,
		PassRate:      wire.PassRate,
		AvgTestSharpe: wire.AvgTestSharpe,
		OverallPass:   wire.OverallPass,
	}, nil
}

// do 发一次请求并把状态码折成哨兵。body 一律读全（证据指纹要原字节）。
func (c *HTTPCore) do(ctx context.Context, method, path string, payload []byte) ([]byte, error) {
	var reader io.Reader
	if payload != nil {
		reader = bytes.NewReader(payload)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, reader)
	if err != nil {
		return nil, fmt.Errorf("%w: build %s %s: %v", ErrInvalidInput, method, path, err)
	}
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%w: %s %s: %v", ErrCoreUnavailable, method, path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, coreBodyLimit))
	if err != nil {
		return nil, fmt.Errorf("%w: read %s %s: %v", ErrCoreUnavailable, method, path, err)
	}
	switch {
	case resp.StatusCode >= 500:
		return nil, fmt.Errorf("%w: %s %s: %d %s", ErrCoreUnavailable, method, path, resp.StatusCode, snippet(body))
	case resp.StatusCode == http.StatusNotFound:
		return nil, fmt.Errorf("%w: %s %s: %d %s", ErrRunNotFound, method, path, resp.StatusCode, snippet(body))
	case resp.StatusCode == http.StatusConflict:
		return nil, fmt.Errorf("%w: %s %s: %d %s", ErrRunNotReady, method, path, resp.StatusCode, snippet(body))
	case resp.StatusCode >= 400:
		return nil, fmt.Errorf("%w: %s %s: %d %s", ErrCoreRejected, method, path, resp.StatusCode, snippet(body))
	}
	return body, nil
}

// snippet 把上游错误体截成可读的一行（避免整份报告进错误信息）。
func snippet(body []byte) string {
	const max = 240
	s := strings.TrimSpace(string(body))
	if len(s) > max {
		return s[:max] + "…"
	}
	return s
}
