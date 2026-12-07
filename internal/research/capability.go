package research

// EventKernelState 是事件内核在本仓的**唯一**状态出口（设计 §6.3）。
//
// 现状（不得含糊）：core 未注册 `event_kernel` —— `kernel:"event_kernel"` 请求返回
// 400，`registered kernels: [go]`；`pkg/event` 只有 K1 骨架（事件归并 + 摘要，
// 没有撮合、没有组合状态机）。真栈 Event 权威归 M3 / ADR-044 K2–K4。
//
// 这里把「absent」钉成常量与恒 false 的函数，是为了让「absent ≠ pass」能被机械
// 断言：任何把缺失映射成 present / passed 的分支都会与这个出口矛盾。
const EventKernelState = "absent"

// EventKernelReason 是 absent 的稳定理由（读面 / 报告原样引用）。
const EventKernelReason = "core 未注册 event_kernel（registered kernels: [go]）；pkg/event 仅 K1 骨架"

// EventKernelAvailable 恒 false：本仓没有事件引擎，Event 权威不在 M1。
func EventKernelAvailable() bool { return false }
