package research

// owner refs 的 HTTP 读回门（设计 §3.4）：data 的 UniverseSpec、analytics 的 LabelSpec。
//
// 为什么先做 HTTP 客户端而不是编译期依赖：
//   - data / analytics 的不可变版本表与内部端点由各仓自持（设计 §4.2 / §4.3）；
//   - 编排只需要「id + version + content_hash 读得回、且 hash 一致」这一个判据，
//     不需要对方的字段全集（拿全集 = 复制 owner 形状）。
//
// M0 的联调前，测试用 httptest 夹具就是这个客户端的契约级对拍。
// 未配置 URL ⇒ Resolver 为 nil ⇒ 协议登记只做形状校验（不声称「已对拍 owner」）。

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

const (
	// universePath 是 data 的签收点（设计 §7.2 的读回端点）。
	universePath = "/internal/research/universes/"
	// labelPath 是 analytics 的签收点（设计 §7.3）。
	labelPath = "/internal/research/labels/"
	// maxOwnerResponseBytes 是响应体上限：读回只取身份字段。
	maxOwnerResponseBytes = 1 << 20
)

// OwnerHTTPOptions 是两个 owner 端点的装配项。任一 URL 为空 ⇒ 该 kind 不做对拍。
type OwnerHTTPOptions struct {
	UniverseBaseURL string
	LabelBaseURL    string
	Token           string
	Timeout         time.Duration
	Client          *http.Client
}

// HTTPResolver 是 Resolver 的 HTTP 实现。
type HTTPResolver struct {
	universe string
	label    string
	token    string
	client   *http.Client
}

// 编译期断言。
var _ Resolver = (*HTTPResolver)(nil)

// NewOwnerResolver 构造 owner refs 的读回门。
func NewOwnerResolver(opts OwnerHTTPOptions) (*HTTPResolver, error) {
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	client := opts.Client
	if client == nil {
		client = &http.Client{Timeout: timeout}
	}
	r := &HTTPResolver{
		universe: strings.TrimRight(strings.TrimSpace(opts.UniverseBaseURL), "/"),
		label:    strings.TrimRight(strings.TrimSpace(opts.LabelBaseURL), "/"),
		token:    strings.TrimSpace(opts.Token),
		client:   client,
	}
	for _, base := range []string{r.universe, r.label} {
		if base == "" {
			continue
		}
		parsed, err := url.Parse(base)
		if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
			return nil, fmt.Errorf("research: invalid owner base url %q", base)
		}
	}
	return r, nil
}

// Resolve 见 Resolver 的契约注释。
func (r *HTTPResolver) Resolve(ctx context.Context, kind string, ref ObjectRef) error {
	if err := ValidateObjectRef(kind+"_ref", ref); err != nil {
		return err
	}
	base, path := "", ""
	switch kind {
	case OwnerUniverse:
		base, path = r.universe, universePath
	case OwnerLabel:
		base, path = r.label, labelPath
	default:
		return fmt.Errorf("%w: unknown owner kind %q", ErrInvalidInput, kind)
	}
	if base == "" {
		// 该 owner 未配置 ⇒ 不做对拍。这是显式的「未装配」，不是「一致」：
		// 调用方（协议登记）不会因此声称 ref 已对拍；需要强对拍时把 URL 配上。
		return nil
	}
	endpoint := base + path + url.PathEscape(ref.ID) + "/" + url.PathEscape(ref.Version)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return fmt.Errorf("research: build owner request: %w", err)
	}
	if r.token != "" {
		req.Header.Set("Authorization", "Bearer "+r.token)
	}
	resp, err := r.client.Do(req)
	if err != nil {
		// 传输层失败不是「不存在」：归类为 owner 不可达。协议登记必须 fail-closed，
		// 不能因为读不到就放行一个 hash 未核实的引用。
		return fmt.Errorf("%w: %s %s/%s: %v", ErrRefNotFound, kind, ref.ID, ref.Version, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxOwnerResponseBytes))
	if err != nil {
		return fmt.Errorf("%w: %s %s/%s: read body: %v", ErrRefNotFound, kind, ref.ID, ref.Version, err)
	}
	switch {
	case resp.StatusCode == http.StatusNotFound:
		return fmt.Errorf("%w: %s %s/%s", ErrRefNotFound, kind, ref.ID, ref.Version)
	case resp.StatusCode < 200 || resp.StatusCode > 299:
		return fmt.Errorf("%w: %s %s/%s: owner returned HTTP %d", ErrRefNotFound, kind, ref.ID, ref.Version, resp.StatusCode)
	}
	var body struct {
		ID          string `json:"id"`
		Version     string `json:"version"`
		ContentHash string `json:"content_hash"`
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		return fmt.Errorf("%w: %s %s/%s: owner payload is not the reference shape: %v",
			ErrRefNotFound, kind, ref.ID, ref.Version, err)
	}
	if body.ID != ref.ID || body.Version != ref.Version {
		// owner 回了一份别的身份：不许拿它顶替（「最新版本」隐式解析是设计 §3.4 的禁忌）。
		return fmt.Errorf("%w: %s wanted %s/%s, owner returned %s/%s",
			ErrRefNotFound, kind, ref.ID, ref.Version, body.ID, body.Version)
	}
	if got := strings.TrimSpace(body.ContentHash); got != ref.ContentHash {
		return fmt.Errorf("%w: %s %s/%s is %s, got %s",
			ErrRefHashMismatch, kind, ref.ID, ref.Version, got, ref.ContentHash)
	}
	return nil
}
