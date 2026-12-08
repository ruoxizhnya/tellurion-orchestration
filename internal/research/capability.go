package research

// EventKernelState 是事件内核在本仓的**唯一**状态出口（设计 §6.3）。
//
// 现状（不得含糊，2026-12-09）：core **已注册** `event_kernel`（K2 六组制度对拍已过，
// `kernel:"event_kernel"` 不再 400），但 **K3 权威切换未完成** —— 它只支持
// `weight_replay` + signals，产物在 `k3_before` 阶段只能作 reference；事件权威
// 未验证。因此本仓的 `event_kernel` 字段仍为 false（registered ≠ available）。
//
// 这里把状态钉成常量与恒 false 的函数，是为了让「未获权威 ≠ pass」能被机械
// 断言：任何把「已注册」或「缺失」映射成 present / passed 的分支都会与这个出口矛盾。
const EventKernelState = "registered_not_authoritative"

// EventKernelReason 是「未获权威」的稳定理由（读面 / 报告原样引用）。
const EventKernelReason = "core 已注册 event_kernel（K2 六组制度对拍已过，2026-12-09），但 K3 权威切换未完成：" +
	"该内核只支持 strategy=weight_replay + signals，产物只作 reference；事件权威未验证"

// EventKernelAvailable 恒 false：registered ≠ available —— 事件权威不在 M1，也不在
// K3 权威切换之前。
func EventKernelAvailable() bool { return false }
