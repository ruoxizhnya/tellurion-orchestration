// Package strategyclient 是 strategy 定义读面的 HTTP 客户端（V3 M2 T7 生产装配）。
//
// 打 strategy（T4）的 `GET /api/strategy-definitions/{strategy_id}?definition_hash=...`，
// 供 `evidencebundle.DefinitionReader` 端口在生产装配里接线——T2 的
// `strategy_identity` 此前在生产一直如实报 `unavailable + definition_reader_unwired`。
//
// 判据（T4 的读面语义，本包不复算 hash、只比对字符串）：
//   - 200 且响应 JSON 的 `definition_hash` 与请求值**逐字相等** ⇒ 返回该值；
//   - 404 / 409 / 其它 4xx / 网络错 / 5xx / 解析错 / 读到的身份与请求不一致
//     ⇒ error（调用方据此报 `unavailable`，**不降级 absent**）。
//
// `STRATEGY_SERVICE_URL` 未配置 ⇒ 装配层不构造客户端（reader 保持 nil），
// bundle 如实报 `definition_reader_unwired`——「没接」与「读了不一致」是两个
// 不同的三态事实，不得互相冒充。
package strategyclient

import (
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

// 哨兵（bundle 侧不区分错误种类——全部折 unavailable；这里保留分类便于排障）。
var (
	// ErrUnavailable：连接失败 / 超时 / 5xx / 解析失败 —— 读不到。
	ErrUnavailable = errors.New("strategyclient: strategy definition reader is unavailable")
	// ErrRejected：strategy 对请求回 4xx（含 404 未注册 / 409 口径冲突）——读不到，
	// 不降级 absent。
	ErrRejected = errors.New("strategyclient: strategy rejected the definition read")
	// ErrMismatch：读到了但返回的定义身份与请求值不一致。
	ErrMismatch = errors.New("strategyclient: strategy returned a different definition hash")
)

// HTTPDefinitionReader 是 evidencebundle.DefinitionReader 的 HTTP 实现。
type HTTPDefinitionReader struct {
	baseURL string
	token   string
	client  *http.Client
}

// 编译期断言。
var _ interface {
	ReadDefinitionHash(ctx context.Context, strategyRef, definitionHash string) (string, error)
} = (*HTTPDefinitionReader)(nil)

// New 构造定义读面客户端。baseURL 空即拒绝；装配层在 `STRATEGY_SERVICE_URL`
// 未配置时不构造（reader 为 nil，bundle 如实 `definition_reader_unwired`）。
func New(baseURL, token string) (*HTTPDefinitionReader, error) {
	base := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if base == "" {
		return nil, fmt.Errorf("%w: strategy base url is required", ErrUnavailable)
	}
	return &HTTPDefinitionReader{
		baseURL: base,
		token:   strings.TrimSpace(token),
		client:  &http.Client{Timeout: 30 * time.Second},
	}, nil
}

// ReadDefinitionHash 见 evidencebundle.DefinitionReader。
//
// 200 且响应的 `definition_hash` 与请求值逐字相等 ⇒ 返回该值；其余一律 error
// （调用方折 unavailable，不降级 absent）。
func (c *HTTPDefinitionReader) ReadDefinitionHash(ctx context.Context, strategyRef, definitionHash string) (string, error) {
	endpoint := c.baseURL + "/api/strategy-definitions/" + url.PathEscape(strategyRef) +
		"?definition_hash=" + url.QueryEscape(definitionHash)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return "", fmt.Errorf("%w: build request: %v", ErrUnavailable, err)
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return "", fmt.Errorf("%w: GET /api/strategy-definitions/%s: %v", ErrUnavailable, strategyRef, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return "", fmt.Errorf("%w: read response: %v", ErrUnavailable, err)
	}
	switch {
	case resp.StatusCode >= 500:
		return "", fmt.Errorf("%w: GET /api/strategy-definitions/%s: %d %s", ErrUnavailable, strategyRef, resp.StatusCode, snippet(body))
	case resp.StatusCode >= 400:
		return "", fmt.Errorf("%w: GET /api/strategy-definitions/%s: %d %s", ErrRejected, strategyRef, resp.StatusCode, snippet(body))
	}
	var wire struct {
		DefinitionHash string `json:"definition_hash"`
	}
	if err := json.Unmarshal(body, &wire); err != nil {
		return "", fmt.Errorf("%w: decode response: %v", ErrUnavailable, err)
	}
	if wire.DefinitionHash != definitionHash {
		return "", fmt.Errorf("%w: got %q, want %q", ErrMismatch, wire.DefinitionHash, definitionHash)
	}
	return wire.DefinitionHash, nil
}

func snippet(body []byte) string {
	const max = 240
	s := strings.TrimSpace(string(body))
	if len(s) > max {
		return s[:max] + "…"
	}
	return s
}
