package dualrun

// 双跑控制面的具名错误（V3 M3a T2；词表见 docs/api-schema.md §2 / §14）。
//
// 每个哨兵对应一个对外承诺的 wire code，HTTP 层（internal/httpapi 的 classify）按
// `errors.Is` 折状态码——顺序不得被通用兜底吞掉。

import "errors"

// ErrInvalidRequest 是调用方请求形状错误（缺 actor / 日账不合法 / 链角色未知 /
// 契约 Validate 不过）——400 `invalid_params`。
var ErrInvalidRequest = errors.New("dualrun: invalid request")

// ErrSpecNotFound：查无此双跑 —— 404 `dual_run_not_found`。
var ErrSpecNotFound = errors.New("dualrun: dual run spec not found")

// ErrSpecConflict：同 `dual_run_id` 不同指纹。spec 一经 registered 不可改，
// 改 = 新 `dual_run_id` —— 409 `dual_run_spec_conflict`。
var ErrSpecConflict = errors.New("dualrun: dual_run_id conflict")

// ErrInvalidTransition：非法状态迁移（registered 直接 complete / 终态再 start 等）
// —— 409 `invalid_transition`（与队列、FP 同一档）。
var ErrInvalidTransition = errors.New("dualrun: invalid state transition")

// ErrNotRunning：日账上报时双跑不在 running —— 409 `dual_run_not_running`
// （含「候选链已失败、状态已停」的重复上报：停止只发生一次）。
var ErrNotRunning = errors.New("dualrun: dual run is not running")

// ErrDayOutOfWindow：日账的交易日不落在预注册窗口内 —— 409 `day_outside_window`。
// 窗口是 spec 内容的一部分：窗口外的日行会让「这两链比的是同一段」不再成立。
var ErrDayOutOfWindow = errors.New("dualrun: trading day outside the registered window")

// ErrDayLedgerIncomplete：窗口未走完 / 日账为空就请求 completed ——
// 409 `day_ledger_incomplete`（「零件齐了」不等于「窗口跑完了」）。
var ErrDayLedgerIncomplete = errors.New("dualrun: day ledger is incomplete")

// ErrAgentCannotApprove：`agent:` 前缀身份作切换批准人 —— 400
// `agent_cannot_approve`。agent 只能提出 / 挑战，不得批准权威切换。
var ErrAgentCannotApprove = errors.New("dualrun: agent identity cannot approve an authority switch")

// ErrDualRunNotCompleted：作为依据的双跑还没 completed —— 409
// `dual_run_not_completed`（没跑完的双跑产不出可复核的结论）。
var ErrDualRunNotCompleted = errors.New("dualrun: dual run is not completed")

// ErrConclusionNotAdmissible：最后一日结论不是 `consistent` /
// `inconsistent_attributed`（`inconclusive` / `unavailable` 或没有日账）—— 409
// `conclusion_not_admissible`。容差内不等于批准，但未归因的差异连候选都不算。
var ErrConclusionNotAdmissible = errors.New("dualrun: diff conclusion is not admissible for a switch")

// ErrAuthorityMismatch：切换记录的 `from` / `to` / `from_freeze_id` 与 spec 上的
// 当前权威 / 候选不一致 —— 409 `authority_mismatch`（from 必须是当前权威，to 必须是
// 本轮候选，回退锚点必须是旧链的冻结点）。
var ErrAuthorityMismatch = errors.New("dualrun: authority identity does not match the dual run spec")

// ErrSwitchAlreadyRecorded：该双跑已经产生过一条切换记录 —— 409
// `switch_already_recorded`（一轮双跑只产一次裁决；再换一次就是另一次双跑）。
var ErrSwitchAlreadyRecorded = errors.New("dualrun: an authority switch is already recorded for this dual run")

// ErrSwitchConflict：同 `switch_id` 不同指纹 —— 409 `switch_conflict`。
var ErrSwitchConflict = errors.New("dualrun: switch_id conflict")
