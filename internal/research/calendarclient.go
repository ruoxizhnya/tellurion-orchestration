package research

// C1：交易日历的 HTTP 读回门（CalendarSource 的真实实现）。
//
// 来源是 data 的只读兼容端点 `GET /api/v1/trading/calendar?start&end`
// （data 仓 docs/api-schema.md，响应 `{"trading_days":["YYYY-MM-DD",...]}`）。
// 本仓不自造日历、不直连 market（设计边界）；读不到 ⇒ ErrCalendarUnavailable，
// replay fail-closed，不猜交易日。

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// maxCalendarResponseBytes 是日历响应上限（十年日级也远小于 1 MiB）。
const maxCalendarResponseBytes = 1 << 20

// HTTPCalendar 是 CalendarSource 的 HTTP 实现。
type HTTPCalendar struct {
	base   string
	token  string
	client *http.Client
}

// 编译期断言。
var _ CalendarSource = (*HTTPCalendar)(nil)

// NewHTTPCalendar 构造日历读回门。baseURL 为空或非法 ⇒ 装配期报错
// （调用方只在配置了 data 基地址时才构造它）。
func NewHTTPCalendar(baseURL, token string) (*HTTPCalendar, error) {
	base := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	parsed, err := url.Parse(base)
	if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return nil, fmt.Errorf("research: invalid calendar base url %q", baseURL)
	}
	return &HTTPCalendar{
		base:   base,
		token:  strings.TrimSpace(token),
		client: &http.Client{Timeout: 10 * time.Second},
	}, nil
}

// TradingDays 见 CalendarSource 的契约注释。
func (c *HTTPCalendar) TradingDays(ctx context.Context, startDate, endDate string) ([]time.Time, error) {
	if strings.TrimSpace(startDate) == "" || strings.TrimSpace(endDate) == "" {
		return nil, fmt.Errorf("%w: start/end dates are required", ErrInvalidInput)
	}
	endpoint := c.base + "/api/v1/trading/calendar?start=" + url.QueryEscape(startDate) +
		"&end=" + url.QueryEscape(endDate)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("%w: build calendar request: %v", ErrCalendarUnavailable, err)
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCalendarUnavailable, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxCalendarResponseBytes))
	if err != nil {
		return nil, fmt.Errorf("%w: read body: %v", ErrCalendarUnavailable, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return nil, fmt.Errorf("%w: data returned HTTP %d", ErrCalendarUnavailable, resp.StatusCode)
	}
	var body struct {
		TradingDays []string `json:"trading_days"`
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		return nil, fmt.Errorf("%w: calendar payload is not the trading_days shape: %v", ErrCalendarUnavailable, err)
	}
	if len(body.TradingDays) == 0 {
		// 空日历不是「没有交易日」的合法回答：窗口切分需要真实日历，
		// 读回空集一律当依赖不可用（不猜、不降级成自然日）。
		return nil, fmt.Errorf("%w: data returned no trading days for %s..%s", ErrCalendarUnavailable, startDate, endDate)
	}
	days := make([]time.Time, 0, len(body.TradingDays))
	for _, s := range body.TradingDays {
		d, err := time.Parse("2006-01-02", s)
		if err != nil {
			return nil, fmt.Errorf("%w: trading day %q is not YYYY-MM-DD: %v", ErrCalendarUnavailable, s, err)
		}
		days = append(days, d.UTC())
	}
	return days, nil
}
