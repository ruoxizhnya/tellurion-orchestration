package forwardpaper

// ForwardPaper 控制面的具名错误（V3 M2 T7；词表见 docs/api-schema.md §2 / §13）。
//
// 每个哨兵对应一个对外承诺的 wire code，HTTP 层（internal/httpapi classify）按
// `errors.Is` 折状态码——顺序不得被通用兜底吞掉。

import "errors"

// ErrInvalidRequest 是调用方请求形状错误（缺 actor / 日期不合法 / 契约 Validate
// 不过 / runner 回报行不合法）——400 `invalid_params`。
var ErrInvalidRequest = errors.New("forwardpaper: invalid request")

// ErrPaperNotFound：查无此 paper —— 404 `paper_not_found`。
var ErrPaperNotFound = errors.New("forwardpaper: forward paper not found")

// ErrPaperIDConflict：同 `paper_id` 不同载荷。spec 一经 registered 不可改，
// 改 = 新 paper_id —— 409 `paper_id_conflict`。
var ErrPaperIDConflict = errors.New("forwardpaper: paper_id conflict")

// ErrSpecHashConflict：同 `spec_hash` 不同 `paper_id`（同一份预注册指纹只能有
// 一个身份）—— 409 `spec_hash_conflict`。
var ErrSpecHashConflict = errors.New("forwardpaper: spec_hash conflict")

// ErrNotRunning：RunDay 时 paper 不在 running —— 409 `forward_paper_not_running`
// （含「停止条件已触发过」的重复执行：停止只触发一次）。
var ErrNotRunning = errors.New("forwardpaper: forward paper is not running")

// ErrRunnerUnwired：runner 端口未装配（`CORE_PAPER_URL` 未配置）。fail-closed：
// 不启动一个没人执行的 FP，也不跑一个没人执行的日子 —— 503
// `forward_paper_runner_unwired`。
var ErrRunnerUnwired = errors.New("forwardpaper: forward paper runner is not wired")

// ErrInvalidTransition：非法状态迁移（registered 直接 complete / aborted 再
// complete / 终态再 start 等）—— 409 `invalid_transition`（与队列两轴同一档）。
var ErrInvalidTransition = errors.New("forwardpaper: invalid state transition")

// ErrAbortReasonMissing：Abort 缺 reason —— 400 `abort_reason_missing`。
// 「为什么中止」是审计事实，必填不是礼貌。
var ErrAbortReasonMissing = errors.New("forwardpaper: abort reason is required")
