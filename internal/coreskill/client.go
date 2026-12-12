// Package coreskill 是技能执行的**执行端**：只经 core 的 `POST /api/backtest` 落地。
//
// 为什么只走 core 的既有 API（ADR 0005）：
//   - 能力已在 core：`POST /api/backtest` 接收 `contracts.BacktestRequest`（冻结面）
//     加 API 层的 `market` 与 `locked_params`，执行前过参数锁定闸门；
//   - contracts 里没有「技能执行」的 wire，本仓也不自造一份再自己消费——那样判据
//     只能证明 mock 的行为；
//   - 因此本包不定义任何新契约：请求体是调用方给的（原样透传），锁定参数是技能行
//     上的**原字节**，两者拼接后发出。
package coreskill

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"tellurion-orchestration/internal/queue"
)

const (
	// DefaultTimeout 是单次执行调用的超时（回测接口自身另有运行预算）。
	DefaultTimeout = 30 * time.Second
	// maxResponseBytes 是响应体读取上限：本包只读 id / status / error / code。
	maxResponseBytes = 1 << 20
	// backtestPath 是 core 的回测入口（tellurion:cmd/analysis 注册的路径）。
	backtestPath = "/api/backtest"

	// idempotencyKeyHeader 是 core 的幂等入口（`cmd/analysis/backtest_idempotency.go`）：
	// 同键 + 同口径 ⇒ 同一个 run；同键 + 不同口径 ⇒ 409 `idempotency_conflict`。
	idempotencyKeyHeader = "Idempotency-Key"
	// idempotentReplayHeader 是「本次响应是重放」的标记（core 两条腿都带）。
	// 同步腿的 body 是冻结契约，只能靠这个头区分「新跑」与「拿到上次结果」。
	idempotentReplayHeader = "Idempotent-Replay"
	// idempotencyKeyPrefix 给技能宿主的键一个用途命名空间，与 core 自己的
	// `core-backtest:<key>` 同一风格：同一个 core 实例还接别的提交方，裸键会互撞。
	idempotencyKeyPrefix = "skill-job:"
	// maxIdempotencyKeyLen 是 core 的键长上限（超长 → 400 `invalid_idempotency_key`）。
	// 本仓的键 = 前缀 10 + 32 位 job id = 42，永远在界内。
	maxIdempotencyKeyLen = 100
)

// Options 是客户端的可注入项。
type Options struct {
	// Token 是调用 core 的 service 凭证（空 = 不带 Authorization）。
	Token string
	// Timeout 覆盖默认超时（<=0 取 DefaultTimeout）。
	Timeout time.Duration
	// Client 覆盖默认 HTTP 客户端（测试注入 transport）。
	Client *http.Client
}

// Client 是 queue.SkillExecutor 的实现。
type Client struct {
	endpoint string
	token    string
	http     *http.Client
}

// 编译期断言：本客户端必须满足宿主要求的执行端口。
var _ queue.SkillExecutor = (*Client)(nil)

// New 构造客户端。baseURL 必须是 http/https 且带主机名。
func New(baseURL string, opts ...Options) (*Client, error) {
	var o Options
	if len(opts) > 0 {
		o = opts[0]
	}
	base := strings.TrimSpace(baseURL)
	if base == "" {
		return nil, fmt.Errorf("coreskill: base url is required")
	}
	parsed, err := url.Parse(base)
	if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return nil, fmt.Errorf("coreskill: invalid base url %q", baseURL)
	}
	timeout := o.Timeout
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	client := o.Client
	if client == nil {
		client = &http.Client{Timeout: timeout}
	}
	return &Client{
		endpoint: strings.TrimRight(base, "/") + backtestPath,
		token:    strings.TrimSpace(o.Token),
		http:     client,
	}, nil
}

// IdempotencyKeyFor 返回一条技能 job 发给 core 的幂等键。
//
// 键的身份是 **job id**，不是调用方声明的 `idempotency_key`：同一个 job 的每一次
// 重试都是同一件事（行不换、锁定参数不换），而调用方的 key 只是提交面去重用。
//
// 前缀 `skill-job:` 与 core 异步腿的 `core-backtest:<key>` 同一风格——core 侧同一
// 实例还接别的提交方，裸键会互撞；core 对键做的是「同键同口径 = 同一个 run」，
// 撞键就是两次无关的执行被判成重放。
func IdempotencyKeyFor(jobID string) string { return idempotencyKeyPrefix + jobID }

// Execute 见 queue.SkillExecutor 的契约注释。
//
// 关键一条：`locked_params` 用技能行上的**原字节**注入，不重新编码。重新编码会
// 把 `0.00030` 写成 `0.0003`、把键序改掉——数值等价，但「原样下发」就不再是
// 可断言的事实（用例 `TestExecuteInjectsLockedParamsVerbatim` 逐字节钉住）。
func (c *Client) Execute(ctx context.Context, job queue.SkillJob) (queue.SkillOutcome, error) {
	body, err := buildRequestBody(job.LockedParams, job.RequestJSON)
	if err != nil {
		// 入队时已校验过两者都是 JSON 对象；走到这里说明行被写坏了，
		// 重试不会修好它。
		return queue.SkillOutcome{}, &queue.SkillExecError{
			Retryable: false,
			Code:      "locked_params_unusable",
			Message:   err.Error(),
		}
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(body))
	if err != nil {
		return queue.SkillOutcome{}, &queue.SkillExecError{Retryable: false, Code: "core_request_build", Message: err.Error()}
	}
	req.Header.Set("Content-Type", "application/json")
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	// 幂等键：让「重试」不等于「重复建 run」。key 由 job id 派生，重试之间恒定
	// （见 IdempotencyKeyFor）。行上没有 id 只可能来自被写坏的行，此时不带键——
	// 与「不带键的旧行为」相比不会更糟，而伪造一个键会把无关执行粘在一起。
	if key := IdempotencyKeyFor(job.ID); job.ID != "" && len(key) <= maxIdempotencyKeyLen {
		req.Header.Set(idempotencyKeyHeader, key)
	}

	resp, err := c.http.Do(req)
	if err != nil {
		// 传输层失败（超时 / 连接被拒）：下一次可能成功。
		return queue.SkillOutcome{}, &queue.SkillExecError{Retryable: true, Code: "core_unreachable", Message: err.Error()}
	}
	defer func() { _ = resp.Body.Close() }()

	raw, readErr := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if readErr != nil {
		return queue.SkillOutcome{}, &queue.SkillExecError{
			Retryable: true, Code: "core_response_read", Message: readErr.Error(), UpstreamStatus: resp.StatusCode,
		}
	}

	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return queue.SkillOutcome{}, upstreamFailure(resp.StatusCode, raw)
	}
	return parseOutcome(resp.StatusCode, raw, isReplay(resp.Header.Get(idempotentReplayHeader)))
}

// isReplay 解析 core 的重放标记（`Idempotent-Replay: true`）。
func isReplay(raw string) bool {
	return strings.EqualFold(strings.TrimSpace(raw), "true")
}

// upstreamFailure 把非 2xx 归成执行失败。可重试 = 408 / 429 / 5xx。
//
// 调用方给的 code 原样保留（如 core 的 `params_unlocked` / `locked_params_invalid`
// / `locked_params_drift`）：这三个是「重试也不会变」的确定拒绝，必须立即落 failed
// 并在行上报出同一个码，而不是本仓另起一套词。
func upstreamFailure(status int, raw []byte) *queue.SkillExecError {
	code, message := upstreamCodeAndMessage(status, raw)
	return &queue.SkillExecError{
		Retryable:      status == http.StatusRequestTimeout || status == http.StatusTooManyRequests || status >= 500,
		Code:           code,
		Message:        message,
		UpstreamStatus: status,
	}
}

// upstreamCodeAndMessage 读 core 的错误体 `{"error": ..., "code": ...}`
// （tellurion-kit 的 httpserver 契约）。缺 code 时用 `core_status_<n>`——
// 不猜、不把 message 当码。
func upstreamCodeAndMessage(status int, raw []byte) (string, string) {
	var env struct {
		Error string `json:"error"`
		Code  string `json:"code"`
	}
	message := strings.TrimSpace(string(raw))
	if err := json.Unmarshal(raw, &env); err == nil {
		if c := strings.TrimSpace(env.Code); c != "" {
			code := c
			if m := strings.TrimSpace(env.Error); m != "" {
				return code, m
			}
			return code, fmt.Sprintf("core returned HTTP %d", status)
		}
		if m := strings.TrimSpace(env.Error); m != "" {
			message = m
		}
	}
	if len(message) > 512 {
		message = message[:512]
	}
	return fmt.Sprintf("core_status_%d", status), message
}

// parseOutcome 解析 2xx 的结论体，覆盖 core 的两种合法形状：
//
//   - 同步腿 200：`{id, status}`（contracts.BacktestResponse）；
//   - 异步腿 202：`{job_id, status:"pending", queued:true, ...}`（CORE-BACKTEST-REQUEST-UNION）。
//
// 202 异步腿**不轮询**（C1 裁决，2026-12-12）：技能执行的结论是「core 已受理并
// 建出 job」，`result_status=completed` 表示这段提交成功，`core_run_id` 指向
// core 的 job，后续跑没跑完由 core 的读面回答——把提交说成「已完成」会伪造
// 一个本仓没有观测过的结论，而在本仓内轮询等于把一次技能执行拉长成整段回测。
//
// 2xx 但两种 id 都没有视为**不可重试**失败：重试可能再造一个 core run，而这条
// 结论又无法挂到任何 run 上（证据缺一维）。
func parseOutcome(status int, raw []byte, replay bool) (queue.SkillOutcome, error) {
	var body struct {
		ID     string `json:"id"`
		JobID  string `json:"job_id"`
		Status string `json:"status"`
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		return queue.SkillOutcome{}, &queue.SkillExecError{
			Retryable: false, Code: "core_response_invalid", Message: err.Error(), UpstreamStatus: status,
		}
	}
	runID := strings.TrimSpace(body.ID)
	if runID == "" {
		runID = strings.TrimSpace(body.JobID)
	}
	if runID == "" {
		return queue.SkillOutcome{}, &queue.SkillExecError{
			Retryable: false, Code: "core_response_invalid",
			Message: "core accepted the request but returned no run id", UpstreamStatus: status,
		}
	}
	switch strings.TrimSpace(body.Status) {
	case "", "completed", "ok":
		return queue.SkillOutcome{ResultStatus: queue.ResultCompleted, CoreRunID: runID, Replayed: replay}, nil
	case "pending", "queued", "running", "accepted":
		// 异步腿的「已受理」：job 已建出，本仓拿到可追的 id 即视为提交成功。
		return queue.SkillOutcome{ResultStatus: queue.ResultCompleted, CoreRunID: runID, Replayed: replay}, nil
	case "invalid":
		return queue.SkillOutcome{ResultStatus: queue.ResultInvalid, CoreRunID: runID, Replayed: replay}, nil
	default:
		// `failed` 等：对端跑完了但结论是失败。重试同一份输入不会改变结论。
		return queue.SkillOutcome{}, &queue.SkillExecError{
			Retryable: false, Code: "core_status_" + strings.TrimSpace(body.Status),
			Message: "core returned status " + body.Status, UpstreamStatus: status,
		}
	}
}

// buildRequestBody 把「锁定参数原字节」与「调用方给的请求对象」拼成 core 的请求体。
//
// 拼接而不是反序列化再序列化：后者的输出由本包的编码器决定（键序、数字文本都会
// 变），「原样下发」就成了口头的。这里只做字节级插入：
//
//	{"locked_params":<原字节>,<请求对象去掉前导 '{'>}
//
// 请求对象是 `{}` 时没有逗号可加。
func buildRequestBody(lockedParams, request json.RawMessage) ([]byte, error) {
	locked := bytes.TrimSpace(lockedParams)
	if len(locked) == 0 || locked[0] != '{' {
		return nil, fmt.Errorf("locked_params must be a JSON object, got %q", snippet(locked))
	}
	body := bytes.TrimSpace(request)
	if len(body) == 0 || body[0] != '{' {
		return nil, fmt.Errorf("backtest request must be a JSON object, got %q", snippet(body))
	}

	var buf bytes.Buffer
	buf.WriteString(`{"locked_params":`)
	buf.Write(locked)
	rest := bytes.TrimSpace(body[1:])
	if len(rest) == 0 || rest[0] != '}' {
		buf.WriteByte(',')
		buf.Write(rest)
	} else {
		buf.WriteByte('}')
	}
	return buf.Bytes(), nil
}

// snippet 只用于报错：把非法入参截断，避免把整段 body 写进错误报文。
func snippet(b []byte) string {
	const max = 64
	if len(b) > max {
		return string(b[:max]) + "..."
	}
	return string(b)
}
