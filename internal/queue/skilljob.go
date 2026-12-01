package queue

// 技能宿主执行（I-V40.P3 第一切片）：`run.skill_jobs` 的 DTO、port 与宿主回路。
//
// 为什么是**独立车道**而不是复用 `run.backtest_jobs`：
//   - `JobQueue` 的 10 方法集是冻结面（docs/ARCHITECTURE.md §9.2），加「技能」这一维
//     等于改契约；
//   - `run.backtest_jobs.request_json` 必须是 `contracts.BacktestRequest`（worker 按
//     它执行），技能请求是「技能身份 + 锁定参数 + 对端回测请求体」，塞进去只能伪造
//     一个 run 并绕过 Enqueue 的既有校验。
//
// 因此技能行有**自己的表、自己的领取**，外部 `JobQueue.Claim` 永远看不见这些行
// （docs/adr/0005-skill-host-execution.md）。
//
// 行即证据：`skill_name` / `skill_version`（执行了什么）、`locked_params_raw` +
// `locked_params_hash`（什么口径，原字节可追）、`submitted_by`（谁提交的）、
// `attempts`（几次尝试）、`status` + `result_status` + `error_code` + `failure_kind`
// （终态与错误码）、`core_run_id`（对端落在哪个 run）。少任何一项都不算证据。
//
// 2026-12-01 证据表合并：这七项在收尾时另写一条 `kind=skill` 的 `run_evidence`
// 行（主体 `skill_job:<job_id>`），与回测证据同一张表、同一套字段语义；技能行本身
// 仍保留全部七项（读一行就够，不要求调用方拼两张表）。见 ADR 0005。

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"
)

const (
	// SkillFailureNonRetryable 是「对端明确拒绝」的终态标记：重试不会改变结论
	// （典型是 core 的 400 `params_unlocked` / `locked_params_*`）。
	SkillFailureNonRetryable = "non_retryable"
	// SkillFailureAttemptsExhausted 是「重试预算用尽」的终态标记：对端是可重试
	// 失败（网络 / 5xx），但已没有下一次。
	SkillFailureAttemptsExhausted = "attempts_exhausted"
	// SkillFailureEvidenceNotStored 是「行已收尾但证据没写进去」的告警标记。
	//
	// 它不是行的终态（行仍是 completed）：证据写失败发生在终态之后，不能把跑完
	// 的行退回 running（重跑会重复建 run）。但「证据没落库」必须**能查出来**——
	// 否则它会静默消失。这条告警就是那个出口（同时 host 返回错误、loop 记日志）。
	SkillFailureEvidenceNotStored = "evidence_not_stored"
	// SkillFailureScheduleEnqueue 是调度器入队失败的告警标记（配置漂移 / 库错误）。
	SkillFailureScheduleEnqueue = "schedule_enqueue_failed"

	// skillLockedParamsField 是下发给 core 的字段名（core 侧 wire 的同一字段，
	// 见 tellurion:cmd/analysis/backtest_locked_params.go）。
	skillLockedParamsField = "locked_params"
)

// 技能行的触发来源与车道优先级。
//
// 两条车道共用一张表、一个领取口，靠**保留优先级**分流：调度触发的行落在
// `SkillPriorityScheduled`，永远排在显式提交（`SkillPriorityExplicit`）之后——
// 自动触发不能抢用户显式提交的主任务。这不是进程内变量：优先级在行上，重启、
// 多副本都读到同一个值。
const (
	// SkillTriggerExplicit 是显式提交（`POST /api/runs/skills`）。
	SkillTriggerExplicit = "explicit"
	// SkillTriggerSchedule 是调度触发（本仓 `SkillScheduler`，固定间隔窗口）。
	SkillTriggerSchedule = "schedule"

	// SkillPriorityExplicit 是主车道（显式提交）的优先级：技能提交面不接受
	// 调用方指定优先级，这一维只由触发源决定。
	SkillPriorityExplicit = 0
	// SkillPriorityScheduled 是调度车道的保留优先级（低于任何显式提交）。
	// 取法与影子车道同一条先例（ADR 0004：-1<<20）。
	SkillPriorityScheduled = -1 << 20
)

// SkillJob 是 `run.skill_jobs` 的一行。
//
// `LockedParams` 是**提交方原字节**：本仓不改值、不补默认键、不重排——它就是发给
// core 的那段字节。`LockedParamsHash` 是它的 canonical 指纹，只用于「同一口径」
// 的比对，**不参与下发**。
type SkillJob struct {
	ID               string          `json:"job_id"`
	IdempotencyKey   string          `json:"idempotency_key,omitempty"`
	SkillName        string          `json:"skill_name"`
	SkillVersion     string          `json:"skill_version"`
	LockedParams     json.RawMessage `json:"locked_params"`
	LockedParamsHash string          `json:"locked_params_hash"`
	RequestJSON      json.RawMessage `json:"backtest"`
	RequestHash      string          `json:"request_hash"`
	SubmittedBy      string          `json:"submitted_by"`
	// TriggerKind / Priority 是触发来源与车道：`explicit` / `schedule`。
	// 调度触发的行落在保留低优先级，不抢显式提交。
	TriggerKind  string       `json:"trigger_kind"`
	Priority     int          `json:"priority"`
	Status       RunStatus    `json:"status"`
	ResultStatus ResultStatus `json:"result_status,omitempty"`
	FailureKind  string       `json:"failure_kind,omitempty"`
	Attempts     int          `json:"attempts"`
	MaxAttempts  int          `json:"max_attempts"`
	WorkerID     string       `json:"worker_id,omitempty"`
	LeaseUntil   time.Time    `json:"lease_until,omitempty"`
	CoreRunID    string       `json:"core_run_id,omitempty"`
	ErrorCode    string       `json:"error_code,omitempty"`
	ErrorMessage string       `json:"error_message,omitempty"`
	CreatedAt    time.Time    `json:"created_at"`
	StartedAt    time.Time    `json:"started_at,omitempty"`
	CompletedAt  time.Time    `json:"completed_at,omitempty"`
}

// Terminal 报告该行是否已到终态。
func (j SkillJob) Terminal() bool {
	return j.Status == RunCompleted || j.Status == RunFailed || j.Status == RunCancelled
}

// Clone 深拷贝（两个 RawMessage 都是切片，出库/入参不能共享底层数组）。
func (j SkillJob) Clone() SkillJob {
	out := j
	if j.LockedParams != nil {
		out.LockedParams = append(json.RawMessage(nil), j.LockedParams...)
	}
	if j.RequestJSON != nil {
		out.RequestJSON = append(json.RawMessage(nil), j.RequestJSON...)
	}
	return out
}

// SkillJobInput 是一次技能提交的入参。
//
// SubmittedBy 是鉴权闸放行时的调用方身份（service token 的 sub 或用户名）：
// 「谁提交了这次技能运行」必须在行上，事后才追得到。
type SkillJobInput struct {
	IdempotencyKey string
	SkillName      string
	SkillVersion   string
	LockedParams   json.RawMessage
	Request        json.RawMessage
	SubmittedBy    string
	MaxAttempts    int
	// TriggerKind / Priority 只由触发源填：HTTP 显式提交面不暴露这两维
	// （空 TriggerKind = explicit，Priority 必须为 0）。调度器填 schedule +
	// 保留低优先级，见 SkillScheduler。
	TriggerKind string
	Priority    int
}

// Normalize 把缺省的触发来源补成 explicit（其余字段原样）。
func (in SkillJobInput) Normalize() SkillJobInput {
	if strings.TrimSpace(in.TriggerKind) == "" {
		in.TriggerKind = SkillTriggerExplicit
	}
	return in
}

// Validate 检查技能提交的自洽性。
//
// **只校验锁定参数「是 JSON 对象」，不校验它的键**：三键（`fill_timing` /
// `slippage_rate` / `commission_rate`）的词表与取值范围归 core
// （`tellurion:cmd/analysis/backtest_locked_params.go` 的 `enforceLockedParams`，
// 三种 400 code）。本仓复制一份词表就多一处会漂移的真相：core 加一个键时本仓会
// 拒掉合法请求，core 改语义时本仓还会「放行」而它已经变了。
//
// 判据 `TestSkillValidateDoesNotCheckLockedParamKeys` 钉住这条边界：缺键、多键、
// 值类型不对的锁定块**必须能入队**（由 core 判），但非对象（数组 / 字符串 / null）
// 必须在这里拒绝——那种形状连「原字节下发」都做不到。
func (in SkillJobInput) Validate() error {
	if key := strings.TrimSpace(in.IdempotencyKey); key == "" {
		return fmt.Errorf("%w: idempotency_key is required", ErrInvalidInput)
	} else if len(key) > MaxIdempotencyKeyLen {
		return fmt.Errorf("%w: idempotency_key must be 1..%d bytes", ErrInvalidInput, MaxIdempotencyKeyLen)
	}
	if strings.TrimSpace(in.SkillName) == "" {
		return fmt.Errorf("%w: skill_name is required", ErrInvalidInput)
	}
	if strings.TrimSpace(in.SkillVersion) == "" {
		// 方法版本缺了，事后就分不清「哪一版技能跑出的结论」——与 P1a② 的
		// method_version 同一条纪律：版本是必填坐标，不是可选装饰。
		return fmt.Errorf("%w: skill_version is required", ErrInvalidInput)
	}
	if err := validateJSONObject(skillLockedParamsField, in.LockedParams); err != nil {
		return err
	}
	if err := validateJSONObject("backtest", in.Request); err != nil {
		return err
	}
	// 车道自洽：显式提交只能在主车道（0），调度触发只能在保留低优先级。两维都
	// 由触发源填，调用方无法借这两维把自动任务插到主任务前面（或反之）。
	switch in.Normalize().TriggerKind {
	case SkillTriggerExplicit:
		if in.Priority != SkillPriorityExplicit {
			return fmt.Errorf("%w: explicit skill jobs must use priority %d, got %d",
				ErrInvalidInput, SkillPriorityExplicit, in.Priority)
		}
	case SkillTriggerSchedule:
		if in.Priority != SkillPriorityScheduled {
			return fmt.Errorf("%w: scheduled skill jobs must use the reserved priority %d, got %d",
				ErrInvalidInput, SkillPriorityScheduled, in.Priority)
		}
	default:
		return fmt.Errorf("%w: unknown trigger_kind %q", ErrInvalidInput, in.TriggerKind)
	}
	return nil
}

// validateJSONObject 只判「非空且是 JSON 对象」。
func validateJSONObject(field string, raw json.RawMessage) error {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return fmt.Errorf("%w: %s is required", ErrInvalidInput, field)
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &obj); err != nil || obj == nil {
		return fmt.Errorf("%w: %s must be a JSON object", ErrInvalidInput, field)
	}
	return nil
}

// SkillOutcome 是一次技能执行的成功结论（只带坐标，不带引擎结论）。
type SkillOutcome struct {
	// ResultStatus 只接受 completed / invalid（core 回 `status=invalid` 时是后者：
	// 请求合法但结果被判无效）。
	ResultStatus ResultStatus
	// CoreRunID 是对端 run 的 id——「这次技能执行落在哪个 core run」的答案。
	CoreRunID string
	// Replayed 表示 core 明确回了「本次响应是重放」（`Idempotent-Replay: true`）：
	// 说明**更早的那次尝试**已经建出了这个 run，本次没有再跑一遍。
	//
	// 它不是结论的一部分（结果仍是那次 run 的结果），只用于留痕与排障：行上的
	// `core_run_id` 与上一次尝试相同，就是「重试没有变成重复建 run」的现场。
	Replayed bool
}

// Validate 检查执行结论的可落库性。
func (o SkillOutcome) Validate() error {
	if o.ResultStatus != ResultCompleted && o.ResultStatus != ResultInvalid {
		return fmt.Errorf("%w: result_status must be completed or invalid, got %q", ErrInvalidInput, o.ResultStatus)
	}
	if strings.TrimSpace(o.CoreRunID) == "" {
		return fmt.Errorf("%w: core_run_id is required", ErrInvalidInput)
	}
	return nil
}

// SkillExecutor 是「把一条技能行真正执行掉」的那一层。
//
// 它拿到整行（含 `LockedParams` 原字节）而不是参数包：执行端要下发的就是这行上的
// 字节，中间少一层转换就少一次「改值」的机会。
//
// 失败一律返回 `*SkillExecError`：可重试与不可重试的判定属于执行端（只有它知道
// 是网络断了还是对端明确拒绝），宿主只按 `Retryable` 分派。
type SkillExecutor interface {
	Execute(ctx context.Context, job SkillJob) (SkillOutcome, error)
}

// SkillExecError 是执行端的失败结论。
type SkillExecError struct {
	// Retryable 表示「下一次可能成功」（传输层失败 / 超时 / 429 / 5xx）。
	Retryable bool
	// Code 是具名错误码：对端给了 code 就原样用（如 `params_unlocked`），
	// 否则由执行端给一个稳定的本地码（如 `core_unreachable`）。
	Code string
	// Message 是可读说明（进 `error_message`）。
	Message string
	// UpstreamStatus 是对端 HTTP 状态（0 = 没拿到响应）。
	UpstreamStatus int
}

// Error 实现 error。
func (e *SkillExecError) Error() string {
	if e.Message == "" {
		return e.Code
	}
	return e.Code + ": " + e.Message
}

// SkillAlarm 是技能执行失败的告警出口。
//
// 告警与 `run.skill_jobs.error_*` 是两件事：行上的错误码回答「这次为什么失败」，
// 告警回答「有没有人该被叫醒」。两者都缺一不可——只写行不告警，失败会静静躺着。
type SkillAlarm interface {
	Alarm(ctx context.Context, ev SkillAlarmEvent) error
}

// SkillAlarmFunc 把普通函数适配成 SkillAlarm（测试与轻量装配用）。
type SkillAlarmFunc func(ctx context.Context, ev SkillAlarmEvent) error

// Alarm 实现 SkillAlarm。
func (f SkillAlarmFunc) Alarm(ctx context.Context, ev SkillAlarmEvent) error { return f(ctx, ev) }

// SkillAlarmEvent 是一次告警事件。
type SkillAlarmEvent struct {
	JobID        string
	SkillName    string
	SkillVersion string
	// FailureKind 是 SkillFailureNonRetryable 或 SkillFailureAttemptsExhausted。
	FailureKind string
	Code        string
	Message     string
	Attempts    int
	MaxAttempts int
	SubmittedBy string
}

// SkillQueueDepth 是技能表 pending 行的**分车道**深度。
//
// 「分别计算」不是装饰：调度器靠 Scheduled 判断自动任务是否在堆积（宿主没在跑时
// 不该继续往低优先级车道灌），而 Explicit 回答用户显式提交还排着多少。合成一个
// 数会让「主任务队列深不深」被自动任务掩盖。
type SkillQueueDepth struct {
	Explicit  int `json:"explicit"`
	Scheduled int `json:"scheduled"`
}

// SkillJobStore 是 `run.skill_jobs` 的读写门（独立车道，不并入 JobQueue）。
//
// 错误语义与 JobQueue 同族：入参错 → ErrInvalidInput；同键不同载荷 →
// ErrIdempotencyConflict；未知 id → ErrJobNotFound；非 owner / 租约过期 /
// 终态 → ErrLeaseLost 或 ErrInvalidTransition。
type SkillJobStore interface {
	// EnqueueSkill 幂等入队（新行一律 pending；锁定参数与回测请求体按原字节存）。
	EnqueueSkill(ctx context.Context, in SkillJobInput) (*SkillJob, bool, error)
	// ClaimSkill 原子领取一条可执行的行；无活 → (nil, nil)。
	ClaimSkill(ctx context.Context, workerID string, lease time.Duration) (*SkillJob, error)
	// CompleteSkill 写终态 completed（`result_status` 为 completed / invalid）。
	CompleteSkill(ctx context.Context, id, workerID string, outcome SkillOutcome) error
	// RetrySkill 记一次可重试失败：attempts+1；未超预算 → 回 pending，
	// 超预算 → failed + `attempts_exhausted`。返回更新后的行。
	RetrySkill(ctx context.Context, id, workerID, code, message string) (*SkillJob, error)
	// FailSkill 记一次**不可重试**失败：直接 failed + `non_retryable`。
	FailSkill(ctx context.Context, id, workerID, code, message string) error
	// GetSkill 未知 id → ErrJobNotFound。
	GetSkill(ctx context.Context, id string) (*SkillJob, error)
	// ReapExpiredSkills 把租约过期的 running 行收回（attempts+1；未超预算回
	// pending，超预算 failed + attempts_exhausted），返回本次迁移的行数。
	ReapExpiredSkills(ctx context.Context, now time.Time) (int, error)
	// QueueDepth 返回 pending 行按触发车道的深度（显式 / 调度分开算）。
	QueueDepth(ctx context.Context) (SkillQueueDepth, error)
}

// SkillHostOptions 是技能宿主的可注入项。
type SkillHostOptions struct {
	// WorkerID 是宿主在租约上的身份（默认 DefaultSkillWorkerID）。
	WorkerID string
	// Lease 是领取时写入的租约时长（默认 DefaultSkillLease）。
	Lease time.Duration
	// Alarm 是失败告警出口（nil = 只落行、不告警；生产装配必须提供）。
	Alarm SkillAlarm
	// Evidence 是技能证据的落点（`run.run_evidence`，kind=skill）。nil = 不写证据
	// （只落 `run.skill_jobs` 行）——这是**降级**而不是默认：ADR 0005 合并后，
	// 生产装配必须提供它，否则「技能证据」只剩行上那一份，跨表查询又分家了。
	Evidence EvidenceStore
	// Now 返回当前时间（默认 time.Now，统一 UTC）。
	Now func() time.Time
}

const (
	// DefaultSkillWorkerID 是宿主未指定身份时的取值。它只是租约上的 owner 标记，
	// 不进 worker_registry（技能宿主与回测 worker 是两条车道）。
	DefaultSkillWorkerID = "orch-skill-host"
	// DefaultSkillLease 是默认租约时长：核心客户端单次调用超时 30s，
	// 留足余量让回收不会误杀正在执行的请求。
	DefaultSkillLease = 2 * time.Minute
)

// SkillHost 是「领取 → 执行 → 写回」回路上的技能分支。
//
// 它只做三件事：领一条、交给 executor、按结论落行并（失败时）告警。
// 它**不**解释对端结果、不重算指标、不补默认参数（那是执行端与 core 的事）。
type SkillHost struct {
	store    SkillJobStore
	exec     SkillExecutor
	alarm    SkillAlarm
	evidence EvidenceStore
	worker   string
	lease    time.Duration
	now      func() time.Time
}

// NewSkillHost 构造技能宿主。
//
// store / exec 任一为 nil 直接 panic：没有执行端就领活的宿主会把每一行都判失败，
// 没有存储就没有回路的落点——两种半装配都只会把错误推迟到第一次领取。
func NewSkillHost(store SkillJobStore, exec SkillExecutor, opts ...SkillHostOptions) *SkillHost {
	if store == nil {
		panic("queue: SkillHost requires a SkillJobStore")
	}
	if exec == nil {
		panic("queue: SkillHost requires a SkillExecutor")
	}
	var o SkillHostOptions
	if len(opts) > 0 {
		o = opts[0]
	}
	worker := strings.TrimSpace(o.WorkerID)
	if worker == "" {
		worker = DefaultSkillWorkerID
	}
	lease := o.Lease
	if lease <= 0 {
		lease = DefaultSkillLease
	}
	now := o.Now
	if now == nil {
		now = time.Now
	}
	return &SkillHost{store: store, exec: exec, alarm: o.Alarm, evidence: o.Evidence, worker: worker, lease: lease, now: now}
}

// RunOnce 领一条并执行掉；返回是否真的处理了一行。
//
// 失败分类：
//   - executor 明确给出 `*SkillExecError{Retryable:false}` → 立即 failed（`non_retryable`）
//   - 告警。对端 400 重试一百次也还是 400；
//   - `Retryable:true`（含未知 error，按可重试处理）→ attempts+1；超预算 → failed
//   - 告警（`attempts_exhausted`）；
//   - 写库失败：原样上抛（行还在 running，由租约回收接手——绝不能把「写不回去」
//     当成「执行失败」）。
func (h *SkillHost) RunOnce(ctx context.Context) (bool, error) {
	job, err := h.store.ClaimSkill(ctx, h.worker, h.lease)
	if err != nil {
		return false, err
	}
	if job == nil {
		return false, nil
	}

	outcome, execErr := h.exec.Execute(ctx, job.Clone())
	if execErr == nil {
		if err := outcome.Validate(); err != nil {
			// 执行端「成功」但拿不出 core run id：这条结论不可落库（证据缺一维）。
			execErr = &SkillExecError{Code: "executor_invalid_outcome", Message: err.Error()}
		} else {
			if outcome.Replayed {
				// 上一次尝试其实已经建出了 run（只是没收到响应），本次是重放：
				// 记一行日志，排障时能对上「为什么 attempts>0 却只有一个 core run」。
				log.Printf("skill host: job %s completed from a core replay (run %s)", job.ID, outcome.CoreRunID)
			}
			if err := h.store.CompleteSkill(ctx, job.ID, h.worker, outcome); err != nil {
				return true, err
			}
			// 行先落终态，证据后写：证据写失败不能让一条已经跑完的技能行永远停在
			// running（那会被回收再跑一遍，重复建 run 的风险更大）。写失败原样上抛，
			// 由 Run 的日志面露出来——证据缺失必须看得见，而不是静默吞掉。
			// 同时发一条 `evidence_not_stored` 告警：日志会滚掉，告警是「能查出来」
			// 的那个出口（行仍是 completed，不回 running）。
			if err := h.saveSkillEvidence(ctx, job.ID, outcome.Replayed); err != nil {
				evJob := *job
				evJob.ErrorCode = "evidence_write_failed"
				evJob.ErrorMessage = err.Error()
				h.notify(ctx, evJob, SkillFailureEvidenceNotStored)
				return true, err
			}
			return true, nil
		}
	}

	execFailure := asSkillExecError(execErr)
	if execFailure.Retryable {
		updated, err := h.store.RetrySkill(ctx, job.ID, h.worker, execFailure.Code, execFailure.Message)
		if err != nil {
			return true, err
		}
		if updated.Status == RunFailed {
			return true, h.notify(ctx, *updated, SkillFailureAttemptsExhausted)
		}
		return true, nil
	}
	if err := h.store.FailSkill(ctx, job.ID, h.worker, execFailure.Code, execFailure.Message); err != nil {
		return true, err
	}
	job.Status = RunFailed
	job.FailureKind = SkillFailureNonRetryable
	job.ErrorCode = execFailure.Code
	job.ErrorMessage = execFailure.Message
	return true, h.notify(ctx, *job, SkillFailureNonRetryable)
}

// skillEvidence 是 `kind=skill` 证据的 payload（ADR 0005 的七项坐标）。
//
// `locked_params_raw` 是**字符串**：它承载提交方原字节，写成嵌套对象等于重新编码
// 过（键序与数字文本都会变），「原样下发」的证据当场失效。`error_code` /
// `failure_kind` 在成功证据上是空串——键仍然在，读侧不用猜「没有」与「空」。
type skillEvidence struct {
	SkillName        string `json:"skill_name"`
	SkillVersion     string `json:"skill_version"`
	LockedParamsRaw  string `json:"locked_params_raw"`
	LockedParamsHash string `json:"locked_params_hash"`
	SubmittedBy      string `json:"submitted_by"`
	Attempts         int    `json:"attempts"`
	MaxAttempts      int    `json:"max_attempts"`
	Status           string `json:"status"`
	ResultStatus     string `json:"result_status"`
	FailureKind      string `json:"failure_kind"`
	ErrorCode        string `json:"error_code"`
	CoreRunID        string `json:"core_run_id"`
	Replayed         bool   `json:"replayed"`
}

// saveSkillEvidence 把已收尾的技能行写成一条 `kind=skill` 证据（未装配证据门则跳过）。
//
// 读回刚落的行而不是用领取时那份快照：attempts / status / core_run_id 的唯一真相
// 是行本身，从行上取材才不会出现「证据说 attempts=0、行上写 2」这种分叉。
func (h *SkillHost) saveSkillEvidence(ctx context.Context, jobID string, replayed bool) error {
	if h.evidence == nil {
		return nil
	}
	row, err := h.store.GetSkill(ctx, jobID)
	if err != nil {
		return err
	}
	payload, err := json.Marshal(skillEvidence{
		SkillName:        row.SkillName,
		SkillVersion:     row.SkillVersion,
		LockedParamsRaw:  string(row.LockedParams),
		LockedParamsHash: row.LockedParamsHash,
		SubmittedBy:      row.SubmittedBy,
		Attempts:         row.Attempts,
		MaxAttempts:      row.MaxAttempts,
		Status:           string(row.Status),
		ResultStatus:     string(row.ResultStatus),
		FailureKind:      row.FailureKind,
		ErrorCode:        row.ErrorCode,
		CoreRunID:        row.CoreRunID,
		Replayed:         replayed,
	})
	if err != nil {
		return err
	}
	_, err = h.evidence.SaveEvidence(ctx, &EvidenceRecord{
		Kind:        EvidenceKindSkill,
		SubjectKind: SubjectKindSkillJob,
		SubjectID:   row.ID,
		Payload:     payload,
	})
	return err
}

// Run 周期执行 RunOnce，直到 ctx 结束。
//
// 单轮失败只记日志（返回给调用方去记）——一次数据库抖动不该让宿主退出，
// 下一轮还会再来（与主队列的 reaper 同一条纪律）。
func (h *SkillHost) Run(ctx context.Context, every time.Duration) {
	if every <= 0 {
		every = time.Second
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if _, err := h.RunOnce(ctx); err != nil && ctx.Err() == nil {
				log.Printf("skill host: %v", err)
			}
		}
	}
}

// notify 发出失败告警。告警本身失败不改变「行已落库」的事实，所以只记日志。
func (h *SkillHost) notify(ctx context.Context, job SkillJob, kind string) error {
	if h.alarm == nil {
		return nil
	}
	if err := h.alarm.Alarm(ctx, SkillAlarmEvent{
		JobID:        job.ID,
		SkillName:    job.SkillName,
		SkillVersion: job.SkillVersion,
		FailureKind:  kind,
		Code:         job.ErrorCode,
		Message:      job.ErrorMessage,
		Attempts:     job.Attempts,
		MaxAttempts:  job.MaxAttempts,
		SubmittedBy:  job.SubmittedBy,
	}); err != nil {
		log.Printf("skill host: alarm for %s: %v", job.ID, err)
	}
	return nil
}

// asSkillExecError 把任意 error 归一到 SkillExecError。
//
// 未知 error 按**可重试**处理：执行端没分类时，最可能的来源是传输层（超时、连接
// 断开），而不是一个确定的业务拒绝。代价是「编码 bug 会被重试到预算耗尽」——
// 行上留下 attempts == max_attempts，读得出来。
func asSkillExecError(err error) *SkillExecError {
	var se *SkillExecError
	if err != nil && errors.As(err, &se) {
		return se
	}
	return &SkillExecError{Retryable: true, Code: "executor_error", Message: err.Error()}
}
