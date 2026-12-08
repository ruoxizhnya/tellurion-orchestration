package monitor

// 五维监控的具名错误（V3 M3b T10；词表见 docs/api-schema.md §15）。
//
// 每个哨兵对应一个对外承诺的 wire code，HTTP 层按 `errors.Is` 折状态码。

import "errors"

// ErrInvalidRequest 是调用方请求形状错误（spec / tolerance / 周期 / 报告坐标不合法）
// —— 400 `invalid_params`。
var ErrInvalidRequest = errors.New("monitor: invalid request")

// ErrSnapshotNotFound：查无该 (definition_hash, period) 的证据 —— 404
// `monitor_snapshot_not_found`。
var ErrSnapshotNotFound = errors.New("monitor: actual-vs-expected snapshot not found")

// ErrReporterUnwired：core 的只读端点未配置（`CORE_PAPER_URL` 空）—— 503
// `monitor_reporter_unwired`。不注册假端点、也不伪造一份「看起来跑过」的证据。
var ErrReporterUnwired = errors.New("monitor: core actual-vs-expected reporter is not wired")

// ErrReporterUnavailable：连接失败 / 超时 / core 5xx —— 503
// `monitor_reporter_unavailable`。这一折**一行证据都不写**。
var ErrReporterUnavailable = errors.New("monitor: core actual-vs-expected reporter is unavailable")

// ErrReporterRejected：core 对本次请求回 4xx —— 502
// `monitor_reporter_rejected`（接线 / 口径问题，不是 core 坏了）。
var ErrReporterRejected = errors.New("monitor: core actual-vs-expected reporter rejected the request")

// ErrSnapshotMismatch：core 回了 200 但快照过不了契约（未知字段 / 指纹不符）或
// 说的不是本次 target（定义 / 周期不一致）—— 502 `monitor_snapshot_mismatch`。
var ErrSnapshotMismatch = errors.New("monitor: core snapshot does not match the requested target")

// ErrEvidenceUnwired：证据账本未装配 —— 503 `monitor_evidence_unwired`。
var ErrEvidenceUnwired = errors.New("monitor: evidence ledger is not wired")

// ErrEvidenceUnreadable：既有证据行的载荷读不出来（库里的行坏了）—— 500
// `monitor_evidence_unreadable`。不猜「它大概说了什么」。
var ErrEvidenceUnreadable = errors.New("monitor: stored evidence payload is unreadable")
