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
//
// 凭证按 owner 分开（UniverseToken / LabelToken）：data 与 analytics 的
// JWT_SECRET 可以不同；两者都空时退回 Token（单一共享 secret 的部署）。
type OwnerHTTPOptions struct {
	UniverseBaseURL string
	LabelBaseURL    string
	Token           string
	UniverseToken   string
	LabelToken      string
	Timeout         time.Duration
	Client          *http.Client
}

// HTTPResolver 是 Resolver 的 HTTP 实现。
type HTTPResolver struct {
	universe      string
	label         string
	token         string
	universeToken string
	labelToken    string
	client        *http.Client
}

// 编译期断言。
var (
	_ Resolver               = (*HTTPResolver)(nil)
	_ UniverseMemberResolver = (*HTTPResolver)(nil)
)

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
		universe:      strings.TrimRight(strings.TrimSpace(opts.UniverseBaseURL), "/"),
		label:         strings.TrimRight(strings.TrimSpace(opts.LabelBaseURL), "/"),
		token:         strings.TrimSpace(opts.Token),
		universeToken: strings.TrimSpace(opts.UniverseToken),
		labelToken:    strings.TrimSpace(opts.LabelToken),
		client:        client,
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

// tokenFor 取某 owner 的服务凭证：专属优先，退回共享 Token。
func (r *HTTPResolver) tokenFor(kind string) string {
	switch kind {
	case OwnerUniverse:
		if r.universeToken != "" {
			return r.universeToken
		}
	case OwnerLabel:
		if r.labelToken != "" {
			return r.labelToken
		}
	}
	return r.token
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
	if tok := r.tokenFor(kind); tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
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
	// 身份字段按 owner 的真实 wire 取：data 回 `universe_id`、analytics 回
	// `label_id`（C1 联调订正——此前按 `id` 解码，真 owner 一律读成「身份不符」）。
	var body struct {
		UniverseID  string `json:"universe_id"`
		LabelID     string `json:"label_id"`
		Version     string `json:"version"`
		ContentHash string `json:"content_hash"`
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		return fmt.Errorf("%w: %s %s/%s: owner payload is not the reference shape: %v",
			ErrRefNotFound, kind, ref.ID, ref.Version, err)
	}
	gotID := body.UniverseID
	if kind == OwnerLabel {
		gotID = body.LabelID
	}
	if gotID != ref.ID || body.Version != ref.Version {
		// owner 回了一份别的身份：不许拿它顶替（「最新版本」隐式解析是设计 §3.4 的禁忌）。
		return fmt.Errorf("%w: %s wanted %s/%s, owner returned %s/%s",
			ErrRefNotFound, kind, ref.ID, ref.Version, gotID, body.Version)
	}
	if got := strings.TrimSpace(body.ContentHash); got != ref.ContentHash {
		return fmt.Errorf("%w: %s %s/%s is %s, got %s",
			ErrRefHashMismatch, kind, ref.ID, ref.Version, got, ref.ContentHash)
	}
	return nil
}

// ResolveMembers 调 data 的研究解析端点取 as_of 当日的票池成员（C1 第 3 条）。
//
// 与 Resolve 的「未配置 ⇒ 跳过对拍」不同，这里**fail-closed**：universe 基地址
// 为空 ⇒ ErrUniverseResolverUnavailable。成员解析是 replay 的硬前置，跳过它
// 等于拿一个不知道有什么票的票池去跑「样本外」。
//
// 返回的是消费视图原样；研究旗标 / 完整性判据在 service 层
// （validateResearchResolution）做，客户端不替 owner 下结论。
func (r *HTTPResolver) ResolveMembers(ctx context.Context, ref ObjectRef, asOf string) (*UniverseResolution, error) {
	if err := ValidateObjectRef("universe_ref", ref); err != nil {
		return nil, err
	}
	if strings.TrimSpace(asOf) == "" {
		return nil, fmt.Errorf("%w: as_of is required", ErrInvalidInput)
	}
	if r.universe == "" {
		return nil, ErrUniverseResolverUnavailable
	}
	endpoint := r.universe + universePath + url.PathEscape(ref.ID) + "/" + url.PathEscape(ref.Version) + "/resolve"
	payload, err := json.Marshal(map[string]string{"as_of": asOf})
	if err != nil {
		return nil, fmt.Errorf("%w: as_of: %v", ErrInvalidInput, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(string(payload)))
	if err != nil {
		return nil, fmt.Errorf("%w: build resolve request: %v", ErrUniverseResolverUnavailable, err)
	}
	req.Header.Set("Content-Type", "application/json")
	if tok := r.tokenFor(OwnerUniverse); tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	resp, err := r.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%w: universe %s/%s as_of %s: %v",
			ErrUniverseResolverUnavailable, ref.ID, ref.Version, asOf, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxOwnerResponseBytes))
	if err != nil {
		return nil, fmt.Errorf("%w: universe %s/%s: read body: %v",
			ErrUniverseResolverUnavailable, ref.ID, ref.Version, err)
	}
	switch {
	case resp.StatusCode == http.StatusNotFound:
		return nil, fmt.Errorf("%w: universe %s/%s", ErrRefNotFound, ref.ID, ref.Version)
	case resp.StatusCode < 200 || resp.StatusCode > 299:
		return nil, fmt.Errorf("%w: universe %s/%s: owner returned HTTP %d",
			ErrUniverseResolverUnavailable, ref.ID, ref.Version, resp.StatusCode)
	}
	var res UniverseResolution
	if err := json.Unmarshal(raw, &res); err != nil {
		return nil, fmt.Errorf("%w: universe %s/%s: resolve payload is not the resolution shape: %v",
			ErrUniverseResolverUnavailable, ref.ID, ref.Version, err)
	}
	return &res, nil
}
