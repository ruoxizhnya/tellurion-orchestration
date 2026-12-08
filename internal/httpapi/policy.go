package httpapi

import kithttp "github.com/ruoxizhnya/tellurion-kit/auth/httpadapter"

// AuthStatus 是本服务鉴权现状的唯一代码登记（docs/api-schema.md §6）。
//
// "all-endpoints-authenticated" = SVC-ORCH-G1 全量 R5 的**加强版**：本服务是
// **服务间**面，`/api/*` 下每一条路由都要凭证；公开面只有进程入口的
// `/healthz` / `/readyz`（`cmd/orchestrationservice` 的 mux，不进本包）。
//
// 为什么不再叫 "all-endpoints-service"（2026-12-08，V3 M3b T10）：五维监控的
// **读面**（`GET /api/monitor/actual-vs-expected`）允许 viewer / trader / admin，
// 写面（触发一次快照）允许 trader / admin / service —— 口径由任务单钉住
// （`ORCH-V3-M3B-MONITOR-SCHEDULE`）。这不是放开鉴权：无凭证仍是 401，角色不足仍是 403。
// 改这里必须同时改文档与 TASKS。
const AuthStatus = "all-endpoints-authenticated"

// orchestrationPolicy 是「端点 × 最低角色」策略表（全量 R5）。
//
// service 是**服务间**角色：core worker（领取 / 续租 / 上报 / artifact）与
// analytics（父作业提交 / 查询）都用它；不是人角色。真人今天走 core 的入口，
// 不直连本仓。策略表 ≡ 路由表由守卫测试钉住，运行时缺条目恒 fail-closed。
var orchestrationPolicy = kithttp.MustNewPolicy(map[string]kithttp.Rule{
	"POST /api/runs/jobs":        {Roles: []string{"service"}},
	"GET /api/runs/jobs":         {Roles: []string{"service"}},
	"GET /api/runs/jobs/{id}":    {Roles: []string{"service"}},
	"DELETE /api/runs/jobs/{id}": {Roles: []string{"service"}},
	"POST /api/runs/parents":     {Roles: []string{"service"}},
	"GET /api/runs/parents/{id}": {Roles: []string{"service"}},
	// V-27.P3 读面：报告指针 + 指纹的写回（读面服务算完报告后记一笔）。
	"PATCH /api/runs/parents/{id}/report":   {Roles: []string{"service"}},
	"POST /api/runs/grid":                   {Roles: []string{"service"}},
	"POST /api/runs/shadow":                 {Roles: []string{"service"}},
	"POST /api/runs/skills":                 {Roles: []string{"service"}},
	"GET /api/runs/skills/{id}":             {Roles: []string{"service"}},
	"GET /api/runs/skills/{id}/evidence":    {Roles: []string{"service"}},
	"GET /api/runs/{rest...}":               {Roles: []string{"service"}},
	"POST /api/runs/replays":                {Roles: []string{"service"}},
	"POST /api/runs/jobs/{id}/artifacts":    {Roles: []string{"service"}},
	"GET /api/runs/workers":                 {Roles: []string{"service"}},
	"POST /api/runs/workers":                {Roles: []string{"service"}},
	"POST /api/runs/workers/{id}/heartbeat": {Roles: []string{"service"}},
	"POST /api/runs/workers/{id}/claim":     {Roles: []string{"service"}},
	"POST /api/runs/workers/{id}/drain":     {Roles: []string{"service"}},
	"POST /api/runs/jobs/{id}/lease":        {Roles: []string{"service"}},
	"POST /api/runs/jobs/{id}/result":       {Roles: []string{"service"}},
	"POST /api/runs/jobs/{id}/cancel-ack":   {Roles: []string{"service"}},
	// P1c：相关性证据的生产端点（证据读面走 GET /api/runs/{rest...}）。
	"POST /api/runs/jobs/{id}/correlation-evidence": {Roles: []string{"service"}},
	// V3 M0-01：协议主账（登记 / 读回 / replay / trial 计数）；全部 service 角色。
	"POST /api/research/specs":                           {Roles: []string{"service"}},
	"GET /api/research/specs/{id}/{version}":             {Roles: []string{"service"}},
	"POST /api/research/protocols":                       {Roles: []string{"service"}},
	"GET /api/research/protocols/{id}/{version}":         {Roles: []string{"service"}},
	"POST /api/research/protocols/{id}/{version}/replay": {Roles: []string{"service"}},
	"GET /api/research/protocols/{id}/{version}/trials":  {Roles: []string{"service"}},
	"GET /api/research/trials/{trial_id}":                {Roles: []string{"service"}},
	// V3 M2 T2：三类策略级报告证据写入口 + EvidenceBundle 读面。全部 service 角色
	// （生产者 = analytics 读面服务 / e2e 采集腿；消费者 = 迁移门禁与读面）。
	"POST /api/runs/jobs/{id}/batch-event-diff":      {Roles: []string{"service"}},
	"POST /api/runs/jobs/{id}/investment-validation": {Roles: []string{"service"}},
	"POST /api/runs/jobs/{id}/technical-validation":  {Roles: []string{"service"}},
	"GET /api/evidence-bundles/{definition_hash}":    {Roles: []string{"service"}},
	// V3 M2 T3：策略晋级账本（复核声明 / 晋级迁移 / 状态读面）。全部 service 角色
	// （生产者 = 迁移门禁调用方 / 复核录入面；消费者 = 读面与审计）。
	"POST /api/promotions/reviews":          {Roles: []string{"service"}},
	"POST /api/promotions/transitions":      {Roles: []string{"service"}},
	"GET /api/promotions/{definition_hash}": {Roles: []string{"service"}},
	// V3 M2 T7：ForwardPaper 控制面（预注册 / 启停 / 逐日 / 读面）。全部 service
	// 角色（生产者 = FP 控制面调用方；消费者 = 晋级门禁与审计）。
	"POST /api/forward-paper/specs":               {Roles: []string{"service"}},
	"POST /api/forward-paper/{paper_id}/start":    {Roles: []string{"service"}},
	"POST /api/forward-paper/{paper_id}/run-day":  {Roles: []string{"service"}},
	"POST /api/forward-paper/{paper_id}/complete": {Roles: []string{"service"}},
	"POST /api/forward-paper/{paper_id}/abort":    {Roles: []string{"service"}},
	"GET /api/forward-paper/{paper_id}":           {Roles: []string{"service"}},
	// V3 M3a T2：双跑控制面（预注册 / 启停 / 日账 / 读面 / 链读面 / 切换记录）。
	// 全部 service 角色（生产者 = core 双跑 worker 与运维面；消费者 = 晋级门禁与审计）。
	// 注意：切换记录是**人类裁决记录**，不是自动动作——`agent:` 批准人在报文层被拒。
	"POST /api/dual-runs/specs":             {Roles: []string{"service"}},
	"POST /api/dual-runs/{id}/start":        {Roles: []string{"service"}},
	"POST /api/dual-runs/{id}/days":         {Roles: []string{"service"}},
	"POST /api/dual-runs/{id}/complete":     {Roles: []string{"service"}},
	"POST /api/dual-runs/{id}/abort":        {Roles: []string{"service"}},
	"POST /api/dual-runs/{id}/switches":     {Roles: []string{"service"}},
	"GET /api/dual-runs/{id}":               {Roles: []string{"service"}},
	"GET /api/dual-runs/{id}/chains/{role}": {Roles: []string{"service"}},
	// V3 M3b T10：五维「实际 vs 预期」监控。写面（立即触发一次快照 + 落证据）是
	// 研究/运维动作 → trader / admin / service；读面（回读既有证据摘要）→ 再加 viewer。
	// 注意：触发本身**不改任何状态**（不算指标、不判容差、不做归因）。
	"POST /api/monitor/actual-vs-expected": {Roles: []string{"trader", "admin", "service"}},
	"GET /api/monitor/actual-vs-expected":  {Roles: []string{"viewer", "trader", "admin", "service"}},
	// V3 M3c T13：八类再验证触发。写面（立即评估 + 八条入账）是服务间动作 → service；
	// 读面（回读既有触发行）→ viewer / trader / admin / service。
	// 注意：评估**只产事件**，不改任何状态（设计 D-5）。
	"POST /api/revalidation/triggers": {Roles: []string{"service"}},
	"GET /api/revalidation/triggers":  {Roles: []string{"viewer", "trader", "admin", "service"}},
})

// PolicyEntries 返回策略表副本，供守卫测试与路由表对拍。
func PolicyEntries() map[string]kithttp.Rule { return orchestrationPolicy.Entries() }
