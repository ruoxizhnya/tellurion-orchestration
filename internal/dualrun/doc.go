// Package dualrun 是策略双跑的控制面（V3 M3a T2，2026-12-08）。
//
// 设计真相源：`tellurion-docs:docs/design/v3-0-m3-implementation-design.md` §3 D-1 /
// D-2、§4.1（形状）、§7（存储与 owner）、§8.1（状态机）、§8.2（切换准入）。
//
// 本包只做三件事：
//
//  1. **预注册与状态机**：spec 登记后 `registered → running → completed`，候选链失败
//     停在 `stopped(candidate_failed)`、旧链不可用回 `aborted`（都必须写原因）；
//  2. **日账落账**：`(dual_run_id, trading_day)` 唯一，重复上报幂等读回既有行，
//     已有行永不覆盖（当日那两行是当时的观测，不是可刷新的缓存）；
//  3. **权威切换记录**：append-only 的单行人类裁决，**不自动触发、不自动执行**。
//
// 四条硬边界：
//
//   - **不重算 core 指标**：两链当日事实、差异结论全部是调用方（core T3）上报的
//     载荷；本包不复算第二套指标，也没有引擎。
//   - **不建第二本账**：身份（`spec_hash` / `day_hash` / `switch_hash`）一律由
//     contracts `dualrun` 派生；证据本体在 `run.run_evidence`（kind `dual_run_diff`，
//     写入面归 core T3）与 analytics 的内容寻址报告里。
//   - **单一权威**：候选链的输出永远带 `authority=candidate` 标注，默认读面只回
//     权威链；候选失败不影响旧链的日账与读面，也不被允许把旧链一起停掉。
//   - **切换必须人类批准**：`agent:` 身份不得作 approver；双跑 `completed` 且最后
//     一日结论为 `consistent` / `inconsistent_attributed` 才可提交；切换只写一条
//     记录，不写 promotion 账本、不改任何状态。
package dualrun
