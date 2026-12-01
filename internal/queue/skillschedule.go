package queue

// 技能调度触发（ADR 0006，I-V40.P3 自动触发切片）：按**固定间隔窗口**把技能运行
// 排进保留低优先级车道。
//
// 为什么触发源先只做调度：v2 设计只定义了「技能宿主执行」，没有定义事件源与事件
// 去重窗口。事件触发（门禁 / 外部事件）因此**挂起**而不是自己发明语义——重开条件
// 写在 docs/adr/0006-skill-schedule-triggers.md。
//
// 幂等键 = digest(技能名, 版本, 锁定参数 hash, **窗口起点**)：
//   - 同一窗口重复 tick → 同一键 → `EnqueueSkill` 返回既有行（created=false）；
//   - 进程重启 / 多副本 → 键只由时钟与配置算出，不依赖进程内变量，最终落在
//     `run.skill_jobs.idempotency_key` 唯一索引上；
//   - 窗口前进一个间隔 → 新键 → 新的一行（每个窗口恰好一次）。
//
// 键**不含配置名**：「同一 (技能, 版本, 锁定参数 hash, 触发窗口) 只入队一次」是
// 排他判据，两条配置重名不同但身份相同的窗口不能各排一行。配置名只进
// `submitted_by`（`scheduler:<名字>`）供追责；两份配置若回测请求体不同，同键会
// 撞 `ErrIdempotencyConflict` 并告警——那是配置错误，不是两次执行。
//
// 键做摘要而不是拼明文：`MaxIdempotencyKeyLen = 128`，而「名 + 技能 + 版本 + 64 位
// hash + 窗口」很容易超；摘要同时保证长度稳定。

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"strings"
	"time"
)

// DefaultMaxScheduledPending 是调度车道默认的 pending 上限。
//
// 宿主没在跑时，调度器不该每个窗口都往低优先级车道灌一行：到上限就跳过本轮并
// 记日志（不是静默——日志里有窗口与深度）。
const DefaultMaxScheduledPending = 1

// SkillSchedule 是一条调度配置（部署配置项，不落库）。
//
// 配置本身就是「同一技能、同一口径」的声明：`LockedParams` 的原字节会随行落库，
// 调度器不补默认键、不改值（与显式提交同一条纪律）。
type SkillSchedule struct {
	// Name 是配置身份：同一技能可以有多个不同配置，日志与幂等键都按它区分。
	Name         string          `json:"name"`
	SkillName    string          `json:"skill_name"`
	SkillVersion string          `json:"skill_version"`
	LockedParams json.RawMessage `json:"locked_params"`
	Request      json.RawMessage `json:"backtest"`
	// IntervalSeconds 是窗口长度（秒）。窗口 = now.Truncate(interval)。
	IntervalSeconds int `json:"interval_seconds"`
	// MaxAttempts 是这条配置的重试预算（0 = 走部署默认）。
	MaxAttempts int `json:"max_attempts,omitempty"`
}

func (s SkillSchedule) interval() time.Duration {
	return time.Duration(s.IntervalSeconds) * time.Second
}

// Validate 在装配期校验配置（启动即失败，而不是第一个窗口才发现）。
func (s SkillSchedule) Validate() error {
	if strings.TrimSpace(s.Name) == "" {
		return fmt.Errorf("%w: schedule name is required", ErrInvalidInput)
	}
	if s.IntervalSeconds <= 0 {
		return fmt.Errorf("%w: schedule %q interval_seconds must be positive", ErrInvalidInput, s.Name)
	}
	in := SkillJobInput{
		IdempotencyKey: "validate",
		SkillName:      s.SkillName,
		SkillVersion:   s.SkillVersion,
		LockedParams:   s.LockedParams,
		Request:        s.Request,
	}
	return in.Validate()
}

// SkillScheduleWindow 返回 now 所属的窗口起点（UTC、向下取整到 interval）。
func SkillScheduleWindow(now time.Time, interval time.Duration) time.Time {
	return now.UTC().Truncate(interval)
}

// SkillScheduleIdempotencyKey 返回 (技能, 版本, 锁定参数 hash, 窗口) 的摘要键。
//
// 摘要输入用 `|` 分隔并带 window 的 Unix 秒：两个窗口永远不同键；同一窗口在任何
// 进程、任何重启后都得到同一个键。**不含配置名**：「同一 (技能, 版本, 锁定参数
// hash, 触发窗口) 只入队一次」按这条元组排他；配置名只用于 `submitted_by`。
func SkillScheduleIdempotencyKey(sched SkillSchedule, window time.Time) (string, error) {
	_, paramsHash, err := CanonicalWithHash(sched.LockedParams)
	if err != nil {
		return "", err
	}
	identity := strings.Join([]string{
		strings.TrimSpace(sched.SkillName),
		strings.TrimSpace(sched.SkillVersion),
		paramsHash,
		fmt.Sprintf("%d", window.UTC().Unix()),
	}, "|")
	return "skill-schedule:" + hashBytes([]byte(identity)), nil
}

// SkillSchedulerOptions 是调度器的可注入项。
type SkillSchedulerOptions struct {
	// Now 返回当前时间（默认 time.Now；测试固定时钟）。
	Now func() time.Time
	// MaxScheduledPending 是调度车道 pending 上限（<=0 取 DefaultMaxScheduledPending）。
	MaxScheduledPending int
	// Alarm 是入队失败 / 配置漂移的告警出口（nil = 只记日志）。
	Alarm SkillAlarm
}

// SkillScheduler 是固定间隔的调度触发源。
//
// 它只做一件事：每个窗口对每条配置调用一次 `EnqueueSkill`。执行、重试、告警的
// 归属仍是 `SkillHost`——调度器不领活、不看结果。
type SkillScheduler struct {
	store      SkillJobStore
	schedules  []SkillSchedule
	now        func() time.Time
	maxPending int
	alarm      SkillAlarm
}

// NewSkillScheduler 校验全部配置后构造调度器（任一配置非法 ⇒ 启动失败）。
func NewSkillScheduler(store SkillJobStore, schedules []SkillSchedule, opts SkillSchedulerOptions) (*SkillScheduler, error) {
	if store == nil {
		return nil, fmt.Errorf("%w: skill store is required", ErrInvalidInput)
	}
	seen := make(map[string]bool, len(schedules))
	for i, sched := range schedules {
		if err := sched.Validate(); err != nil {
			return nil, fmt.Errorf("schedule #%d: %w", i, err)
		}
		name := strings.TrimSpace(sched.Name)
		if seen[name] {
			return nil, fmt.Errorf("%w: duplicate schedule name %q", ErrInvalidInput, name)
		}
		seen[name] = true
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	maxPending := opts.MaxScheduledPending
	if maxPending <= 0 {
		maxPending = DefaultMaxScheduledPending
	}
	return &SkillScheduler{
		store:      store,
		schedules:  schedules,
		now:        now,
		maxPending: maxPending,
		alarm:      opts.Alarm,
	}, nil
}

// Tick 对每条配置在当前窗口各入队一次，返回**本次新建**的行数。
//
// 已存在同键行（created=false）不算新建：那是调度器重复 tick、进程重启或多副本
// 的正常重放，不是错误。
func (s *SkillScheduler) Tick(ctx context.Context) (int, error) {
	now := s.now().UTC()
	enqueued := 0
	var firstErr error
	for _, sched := range s.schedules {
		window := SkillScheduleWindow(now, sched.interval())
		key, err := SkillScheduleIdempotencyKey(sched, window)
		if err != nil {
			// 配置已在构造期校验过；走到这里说明内存被改坏，按配置错误告警。
			s.report(ctx, sched, window, err)
			if firstErr == nil {
				firstErr = fmt.Errorf("schedule %q: %w", sched.Name, err)
			}
			continue
		}
		depth, err := s.store.QueueDepth(ctx)
		if err != nil {
			s.report(ctx, sched, window, err)
			if firstErr == nil {
				firstErr = fmt.Errorf("schedule %q: %w", sched.Name, err)
			}
			continue
		}
		if depth.Scheduled >= s.maxPending {
			// 背压：调度车道已满（典型是宿主没在跑），跳过本轮、不往里灌。
			log.Printf("skill scheduler: skip %q window %s: scheduled lane depth %d >= %d",
				sched.Name, window.Format(time.RFC3339), depth.Scheduled, s.maxPending)
			continue
		}
		job, created, err := s.store.EnqueueSkill(ctx, SkillJobInput{
			IdempotencyKey: key,
			SkillName:      sched.SkillName,
			SkillVersion:   sched.SkillVersion,
			LockedParams:   append(json.RawMessage(nil), sched.LockedParams...),
			Request:        append(json.RawMessage(nil), sched.Request...),
			SubmittedBy:    "scheduler:" + strings.TrimSpace(sched.Name),
			MaxAttempts:    sched.MaxAttempts,
			TriggerKind:    SkillTriggerSchedule,
			Priority:       SkillPriorityScheduled,
		})
		if err != nil {
			s.report(ctx, sched, window, err)
			if firstErr == nil {
				firstErr = fmt.Errorf("schedule %q: %w", sched.Name, err)
			}
			continue
		}
		if created {
			enqueued++
			log.Printf("skill scheduler: enqueued %s (skill %s@%s, window %s)",
				job.ID, job.SkillName, job.SkillVersion, window.Format(time.RFC3339))
		}
	}
	return enqueued, firstErr
}

// Run 周期 Tick，直到 ctx 结束。单轮失败只记日志（与技能宿主同一条纪律）。
func (s *SkillScheduler) Run(ctx context.Context, every time.Duration) {
	if every <= 0 {
		every = time.Minute
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if _, err := s.Tick(ctx); err != nil && ctx.Err() == nil {
				log.Printf("skill scheduler: %v", err)
			}
		}
	}
}

// report 把调度失败送告警出口（告警本身失败只记日志，不改变「本轮没排上」）。
func (s *SkillScheduler) report(ctx context.Context, sched SkillSchedule, window time.Time, cause error) {
	log.Printf("skill scheduler: %q window %s: %v", sched.Name, window.Format(time.RFC3339), cause)
	if s.alarm == nil {
		return
	}
	if err := s.alarm.Alarm(ctx, SkillAlarmEvent{
		SkillName:    sched.SkillName,
		SkillVersion: sched.SkillVersion,
		FailureKind:  SkillFailureScheduleEnqueue,
		Code:         SkillFailureScheduleEnqueue,
		Message:      cause.Error(),
		SubmittedBy:  "scheduler:" + strings.TrimSpace(sched.Name),
	}); err != nil {
		log.Printf("skill scheduler: alarm for %q: %v", sched.Name, err)
	}
}
