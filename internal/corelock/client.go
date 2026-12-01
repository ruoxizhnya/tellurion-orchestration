// Package corelock 是编排到 core 窗口锁签发端点的只读客户端（V-27.P3）。
//
// 为什么要有这个包：编排把 walk-forward 父作业拆成 train / test 子 run 自己跑，
// 它**不该自己造一份切窗实现再自己给自己开证明**（切窗的人自己盖的章没有约束力）。
// 锁的唯一签发方是 core（`walkforward.LockTestWindows`），编排只负责：
//
//  1. 把「日历 + 生效窗口参数 + 隔离带」递过去；
//  2. 拿回锁，**逐折对照自己切出来的窗口**（不符即整单拒收，见 parents 包）；
//  3. 把锁原样交给调用方，不自评 `oos_valid`。
//
// 本包不做重试、不做缓存：签发是**确定性纯函数**（同一请求必得同一把锁），
// 重放同一份父作业时重新签发的结果与首次逐字节一致，缓存只会多一条会漂的副本。
package corelock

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

	"github.com/ruoxizhnya/tellurion-contracts/run"
)

// windowLockPath 是 core 分析服务的算法面端点（不对应任何 run）。
const windowLockPath = "/api/walkforward/window-lock"

// defaultTimeout 覆盖 core 那边「加载日历 + 切窗 + 算 digest」的耗时；
// 签发不跑回测，所以不需要回测那条腿的长超时。
const defaultTimeout = 30 * time.Second

// ErrRejected 表示签发方**明确拒收**这份窗计划（HTTP 4xx）。
//
// 它与「连不上 / 5xx」必须分开：前者是调用方的参数语义问题（例如 purge 吃掉
// 训练窗），调用方看得到就能改；后者是依赖不可用，重试或换依赖才有意义。
// 上层据此分别映射 4xx 与 503，不再一律折成 internal 500。
var ErrRejected = errors.New("corelock: window-lock request rejected by issuer")

// StatusError 保留签发方的 HTTP 状态码与响应体，供上层按语义分流。
type StatusError struct {
	StatusCode int
	Body       string
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("corelock: %s returned %d: %s", windowLockPath, e.StatusCode, e.Body)
}

// Is 让 4xx 命中 ErrRejected（5xx 不命中，按依赖不可用处理）。
func (e *StatusError) Is(target error) bool {
	return target == ErrRejected && e.StatusCode >= 400 && e.StatusCode < 500
}

// Client 是签发端点的 HTTP 客户端。
type Client struct {
	baseURL string
	token   string
	http    *http.Client
}

// New 构造客户端。baseURL 空 = 未配置，调用方应据此在装配处决定 fail-closed。
//
// token 走 `Authorization: Bearer`（与 core 其他机机端点同一形状）；空 token
// 不是「免鉴权」，而是让请求被 core 的 401 拒掉 —— 不在这里发明一套降级。
func New(baseURL, token string, timeout time.Duration) *Client {
	if timeout <= 0 {
		timeout = defaultTimeout
	}
	return &Client{
		baseURL: strings.TrimRight(baseURL, "/"),
		token:   token,
		http:    &http.Client{Timeout: timeout},
	}
}

// Sign 请求签发 / 复判：请求里带 `test_window_lock` 即复判，否则签发新锁。
//
// 只接受「锁定且有效」的回执：`oos_status != locked` 或 `oos_valid != true` 一律
// 视为签发失败。理由是本端点的语义就是「给一份窗计划盖章」——回执说没锁上，
// 就等同于没拿到凭证，继续往下跑只会产出又一份不能当样本外证据的报告。
func (c *Client) Sign(ctx context.Context, req run.WindowLockRequest) (run.WindowLockResponse, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return run.WindowLockResponse{}, fmt.Errorf("corelock: encode request: %w", err)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+windowLockPath, bytes.NewReader(body))
	if err != nil {
		return run.WindowLockResponse{}, fmt.Errorf("corelock: build request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if c.token != "" {
		httpReq.Header.Set("Authorization", "Bearer "+c.token)
	}

	resp, err := c.http.Do(httpReq)
	if err != nil {
		return run.WindowLockResponse{}, fmt.Errorf("corelock: call %s: %w", windowLockPath, err)
	}
	defer func() { _ = resp.Body.Close() }()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return run.WindowLockResponse{}, fmt.Errorf("corelock: read response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return run.WindowLockResponse{}, &StatusError{
			StatusCode: resp.StatusCode,
			Body:       strings.TrimSpace(string(raw)),
		}
	}

	var out run.WindowLockResponse
	if err := json.Unmarshal(raw, &out); err != nil {
		return run.WindowLockResponse{}, fmt.Errorf("corelock: decode response: %w", err)
	}
	if out.OOSStatus != "locked" || !out.OOSValid || out.TestWindowLock.Digest == "" {
		return run.WindowLockResponse{}, fmt.Errorf(
			"corelock: 回执不是有效凭证（oos_status=%q oos_valid=%v digest 空=%v）",
			out.OOSStatus, out.OOSValid, out.TestWindowLock.Digest == "")
	}
	return out, nil
}
