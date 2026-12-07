// Package forwardpaper 是 ForwardPaper 的**控制面**（V3 M2 T7，2026-12-07；设计
// v3-0-m2-implementation-design §2 C-5 / §3.4 / §6）。
//
// C-5 的裁决：M2 建最小日循环 runner（core 仓 T8 的 `cmd/paperday`），本仓建
// **控制面**并留 runner 端口。分工：
//
//   - 本包：预注册 spec（`run.forward_paper_specs`）与逐日行
//     （`run.forward_paper_runs`）的登记、状态机、幂等、停止条件评估、
//     以及晋级门禁的 FP 读口（`ForwardPaperAdmission`）；
//   - core T8：真正执行某一天的 paper 日循环（`Runner` 端口的实现侧）。
//
// 五条纪律（施工单「必须遵守」）：
//
//  1. **不自动晋级、不自动放量**：FP 的任何状态迁移都不写 promotion 账本；
//     晋级只走 T3 的 `POST /api/promotions/transitions`。本包与 promotion 的
//     关系是单向只读：promotion 通过 `ForwardPaperAdmission` 查 FP 状态。
//  2. **FP 与 Shadow 分开**：不读也不写影子车道；`baseline_ref` 只是坐标。
//  3. **spec 一经 registered 不可改**：改任何一项 = 新 paper_id；同 paper_id
//     换载荷 ⇒ 409 `paper_id_conflict`，同指纹换 id ⇒ 409 `spec_hash_conflict`。
//  4. **run 行只追加式 upsert**：同 `(paper_id, trading_day)` 幂等读回既有行。
//  5. **停止条件评估只消费 runner 上报值**：本仓不重算策略指标；缺测的指标
//     如实「不触发」，不猜、不补默认值。
package forwardpaper
