package queue

import "errors"

// 领域哨兵。HTTP 层按 docs/api-schema.md §2 映射成 wire code；本包不定义
// wire code（那是 HTTP 层的事）。
var (
	// ErrInvalidInput 是入参不合法（空幂等键、空 worker、lease<=0、
	// 未知枚举值等）。调用方修正后重试。
	ErrInvalidInput = errors.New("queue: invalid input")
	// ErrIdempotencyConflict 是同幂等键但 request_hash 不同。
	ErrIdempotencyConflict = errors.New("queue: idempotency conflict")
	// ErrQueueFull 是 pending 深度达到上限（生产面映射 429）。
	ErrQueueFull = errors.New("queue: queue full")
	// ErrJobNotFound 是 run id 不存在。
	ErrJobNotFound = errors.New("queue: job not found")
	// ErrLeaseLost 是租约已过期 / 别人持有 / 行已终态——worker 必须立即停止。
	ErrLeaseLost = errors.New("queue: lease lost")
	// ErrInvalidTransition 是当前状态下不允许该迁移。
	ErrInvalidTransition = errors.New("queue: invalid transition")
	// ErrWorkerDraining 是**非 active**（draining / offline）的 worker 试图领取
	// 新活。冻结的方法集只有这一个「不配领新活」的哨兵，offline 不另立一个
	// （§9.6：改错误语义 = MAJOR）；报文里带上了实际状态，不靠猜。
	ErrWorkerDraining = errors.New("queue: worker draining")
	// ErrWorkerNotFound 是未知 worker（心跳 / drain 不自动注册）。
	ErrWorkerNotFound = errors.New("queue: worker not found")
	// ErrParentNotFound 是未知 parent_job_id（batch / walkforward 共用一张父表）。
	ErrParentNotFound = errors.New("queue: parent job not found")
	// ErrArtifactNotFound 是 `run.run_artifacts` 里没有这条 run 的留痕（X0）。
	// 它**不直接等于** HTTP 404：读面还要结合 job 的两轴（非终态 → 409
	// provenance_not_ready，终态 completed → 500 provenance_missing），见
	// docs/api-schema.md §2。
	ErrArtifactNotFound = errors.New("queue: run artifacts not found")
	// ErrArtifactConflict 是同 run_id 的留痕身份漂移（三 hash / 指针 / 生效参数
	// 有任何一项不同）。**不覆盖**：覆盖等于把两次 run 的留痕并成一次。
	ErrArtifactConflict = errors.New("queue: run artifacts identity conflict")
	// ErrReuseConflict 是同一求值身份出现了**不一致的结果指纹**（两次 run 同身份
	// 却给出不同 artifact_hash）。这不是「选哪条」的问题，而是引擎对同身份不具
	// 确定性——复用必须拒绝，否则缓存会把不确定的结果当成可复现的结论。
	ErrReuseConflict = errors.New("queue: reuse conflict")
	// ErrShadowLaneFull 是影子车道的 pending 达上限。**不是** ErrQueueFull：
	// 主车道深度不含影子行，所以影子满了不影响主任务提交，反之亦然
	// （docs/adr/0004-shadow-lane-isolation.md）。
	ErrShadowLaneFull = errors.New("queue: shadow lane full")
	// ErrReportConflict 是父作业已指向**另一份**报告（V-27.P3 读面）。
	// **不覆盖**：与 ErrArtifactConflict 同一条纪律——覆盖等于把两份报告并成一份，
	// 读的人再也分不清哪份是当初那份。同值重放不是冲突。
	ErrReportConflict = errors.New("queue: parent report already recorded with a different identity")
)
