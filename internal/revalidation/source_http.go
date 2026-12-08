package revalidation

// SourceReader 端口的 HTTP 实现（V3 M3c T13）。
//
// 上游是 core T13 的只读端点（`tellurion:pkg/revalidation/revalidation.go` +
// `cmd/paperday`），wire 约定：
//
//	POST {CORE_PAPER_URL}/api/paper/revalidation-sources
//	body: {"definition_hash": "<64hex>", "observed_at": "<可缺省>", "baseline": {…}}
//	200:  {"definition_hash","observed_at","sources":[恰好 8 条，顺序冻结]}
//	400 invalid_params
//
// 本客户端只搬运、不判判据：超时 / 连接失败 / 5xx 折 `ErrSourceUnavailable`
// （一行证据都不写），4xx 折 `ErrSourceRejected`（请求或口径要改）。响应体严格解码
// （拒未知字段、拒尾部内容）；语义复核（身份 / 条数 / 顺序 / 三态）在 service 里做。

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

// SourceReader 是 core 只读触发源的客户端端口。
type SourceReader interface {
	// Observe 请求一次八类源的观测结论。
	Observe(ctx context.Context, target Target) (Response, error)
}

// HTTPSourceReader 是 SourceReader 的 HTTP 实现。
type HTTPSourceReader struct {
	baseURL string
	token   string
	client  *http.Client
}

// 编译期断言。
var _ SourceReader = (*HTTPSourceReader)(nil)

// NewHTTPSourceReader 构造客户端。baseURL 空即拒绝（不猜地址）；装配层在
// `CORE_PAPER_URL` 未配置时根本不构造（SourceReader 保持 nil ⇒ POST 503）。
func NewHTTPSourceReader(baseURL, token string) (*HTTPSourceReader, error) {
	base := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if base == "" {
		return nil, fmt.Errorf("%w: core paper base url is required", ErrSourceRejected)
	}
	return &HTTPSourceReader{
		baseURL: base,
		token:   strings.TrimSpace(token),
		client:  &http.Client{Timeout: 60 * time.Second},
	}, nil
}

// Observe 见 SourceReader 契约。
func (c *HTTPSourceReader) Observe(ctx context.Context, target Target) (Response, error) {
	payload, err := json.Marshal(target)
	if err != nil {
		return Response{}, fmt.Errorf("%w: encode revalidation request: %v", ErrSourceRejected, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/api/paper/revalidation-sources", bytes.NewReader(payload))
	if err != nil {
		return Response{}, fmt.Errorf("%w: build revalidation request: %v", ErrSourceRejected, err)
	}
	req.Header.Set("Content-Type", "application/json")
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return Response{}, fmt.Errorf("%w: POST /api/paper/revalidation-sources: %v", ErrSourceUnavailable, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return Response{}, fmt.Errorf("%w: read revalidation response: %v", ErrSourceUnavailable, err)
	}
	switch {
	case resp.StatusCode >= 500:
		return Response{}, fmt.Errorf("%w: POST /api/paper/revalidation-sources: %d %s",
			ErrSourceUnavailable, resp.StatusCode, snippet(body))
	case resp.StatusCode >= 400:
		return Response{}, fmt.Errorf("%w: POST /api/paper/revalidation-sources: %d %s",
			ErrSourceRejected, resp.StatusCode, snippet(body))
	}
	var out Response
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&out); err != nil {
		return Response{}, fmt.Errorf("%w: 响应无法解析（未知字段一律拒绝）：%v", ErrSourceMismatch, err)
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return Response{}, fmt.Errorf("%w: 响应尾部有多余内容（必须恰好一份 JSON 对象）", ErrSourceMismatch)
	}
	return out, nil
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
