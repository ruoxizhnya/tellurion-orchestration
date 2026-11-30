// Package correlation 是 P1c 的上游调用面：analytics 的滚动相关性端点。
//
// 目标契约（ODR-075 D3，落地件在 ANALYTICS-V2-P1C-ROLLING-CORRELATION）：
//
//	POST {analytics}/api/analysis/correlation
//	{"baseline_run_ids":["…"],"candidate_run_id":"…","window":60,"threshold":0.5}
//
// 本包只做两件事：把请求送上去、把响应**原文**带回来。它不解释响应里的结论
// （`rolling` / 判定字段），只提供一个取口径标识 `method_version` 的纯函数——
// 那是证据必备的第五个字段（阈值语义随它变），不是结论。
package correlation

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

// correlationPath 是 analytics 的端点路径（跨仓契约，改它等于改接口）。
const correlationPath = "/api/analysis/correlation"

// maxResponseBytes 是响应体上限：证据存全文，但 1 MiB 之外的东西不是「证据」，
// 而是上游失控（与 httpapi.MaxBodyBytes 同一量级）。
const maxResponseBytes = 1 << 20

// defaultTimeout 是上游调用超时：相关性是只读分析，不该比一次排序慢。
const defaultTimeout = 10 * time.Second

// Request 是滚动相关性的调用坐标（P1c① 的入参形状）。
type Request struct {
	BaselineRunIDs []string `json:"baseline_run_ids"`
	CandidateRunID string   `json:"candidate_run_id"`
	Window         int      `json:"window"`
	Threshold      float64  `json:"threshold"`
}

// Response 是上游响应（非 2xx 也原样带回：状态码 + 原文是证据的一部分）。
type Response struct {
	StatusCode int
	Body       []byte
}

// Options 是 client 的可注入项（零值即可用）。
type Options struct {
	// HTTPClient 覆盖默认客户端（测试注入 / 共享连接池）。
	HTTPClient *http.Client
	// Token 是服务间凭证（非空时以 Bearer 发送）。空 = 部署未开鉴权。
	Token string
}

// Client 调用 analytics 的滚动相关性端点。
type Client struct {
	endpoint string
	token    string
	http     *http.Client
}

// New 构造 client。baseURL 必须是绝对的 http(s) 地址：空串或相对路径直接报错，
// 让装配期就失败，而不是第一次调用才 404。
func New(baseURL string, opts ...Options) (*Client, error) {
	base := strings.TrimSpace(baseURL)
	if base == "" {
		return nil, errors.New("correlation: analytics base URL is required")
	}
	u, err := url.Parse(base)
	if err != nil {
		return nil, fmt.Errorf("correlation: parse analytics base URL: %w", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("correlation: analytics base URL must be http(s), got %q", base)
	}
	if u.Host == "" {
		return nil, fmt.Errorf("correlation: analytics base URL has no host: %q", base)
	}
	var o Options
	if len(opts) > 0 {
		o = opts[0]
	}
	hc := o.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: defaultTimeout}
	}
	return &Client{
		endpoint: strings.TrimRight(base, "/") + correlationPath,
		token:    strings.TrimSpace(o.Token),
		http:     hc,
	}, nil
}

// Correlate 调用一次上游。返回 error 只表示**没拿到响应**（传输层）；
// 4xx/5xx 是 Response 的一部分，由调用方决定怎么记。
func (c *Client) Correlate(ctx context.Context, req Request) (Response, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return Response{}, fmt.Errorf("correlation: encode request: %w", err)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(body))
	if err != nil {
		return Response{}, fmt.Errorf("correlation: build request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if c.token != "" {
		httpReq.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.http.Do(httpReq)
	if err != nil {
		return Response{}, fmt.Errorf("correlation: call analytics: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return Response{}, fmt.Errorf("correlation: read analytics response: %w", err)
	}
	return Response{StatusCode: resp.StatusCode, Body: raw}, nil
}

// MethodVersion 取响应里的 `method_version`（口径标识）。缺失或空串 ⇒ false：
// 调用方据此 fail-closed（没有口径标识的证据无法复现结论）。
func MethodVersion(body []byte) (string, bool) {
	var doc struct {
		MethodVersion string `json:"method_version"`
	}
	if err := json.Unmarshal(body, &doc); err != nil {
		return "", false
	}
	v := strings.TrimSpace(doc.MethodVersion)
	if v == "" {
		return "", false
	}
	return v, true
}

// ErrorCode 取 analytics 错误体的 `code`（best effort：没有就返回空串）。
//
// 只用于把上游码**原样**记进失败报文，不做语义映射——那是 analytics 的词表。
func ErrorCode(body []byte) string {
	var doc struct {
		Code string `json:"code"`
	}
	if err := json.Unmarshal(body, &doc); err != nil {
		return ""
	}
	return strings.TrimSpace(doc.Code)
}
