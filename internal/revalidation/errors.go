package revalidation

// 八类再验证触发的具名错误（V3 M3c T13；词表见 docs/api-schema.md §16）。
//
// 每个哨兵对应一个对外承诺的 wire code，HTTP 层按 `errors.Is` 折状态码。
// 三态纪律（设计 §6 / §8.4）：**读不到**（unavailable）与**拒绝**（rejected）不得
// 互相冒充，更不得被折成一条「看起来跑过」的证据。

import "errors"

// ErrInvalidRequest 是调用方请求形状错误（definition_hash / observed_at /
// dormant_after_days 不合法）—— 400 `invalid_params`。
var ErrInvalidRequest = errors.New("revalidation: invalid request")

// ErrSourceUnwired：core 的只读触发源未配置（`CORE_PAPER_URL` 空）—— 503
// `revalidation_source_unwired`。不注册假端点、也不伪造一份「看起来查过」的证据。
var ErrSourceUnwired = errors.New("revalidation: core revalidation-sources reader is not wired")

// ErrSourceUnavailable：连接失败 / 超时 / core 5xx —— 503
// `revalidation_source_unavailable`。这一折**一行证据都不写**。
var ErrSourceUnavailable = errors.New("revalidation: core revalidation-sources reader is unavailable")

// ErrSourceRejected：core 对本次请求回 4xx —— 502 `revalidation_source_rejected`
// （接线 / 口径问题，不是 core 坏了）。
var ErrSourceRejected = errors.New("revalidation: core revalidation-sources reader rejected the request")

// ErrSourceMismatch：core 回了 200 但响应过不了复核（未知字段 / 条数或顺序不符 /
// 身份不一致 / 三态与坐标自相矛盾）—— 502 `revalidation_source_mismatch`。
// **一行都不写**：不得把读不到洗成「看过且没触发」。
var ErrSourceMismatch = errors.New("revalidation: core revalidation sources do not match the requested target")

// ErrEvidenceUnwired：证据账本未装配 —— 503 `revalidation_evidence_unwired`。
var ErrEvidenceUnwired = errors.New("revalidation: evidence ledger is not wired")

// ErrEvidenceUnreadable：既有证据行的载荷读不出来（库里的行坏了）—— 500
// `revalidation_evidence_unreadable`。不猜「它大概说了什么」。
var ErrEvidenceUnreadable = errors.New("revalidation: stored trigger payload is unreadable")
