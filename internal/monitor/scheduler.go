package monitor

// 五维监控的调度（V3 M3b T10）：与 `queue.SkillScheduler` 同构的固定间隔 tick。
//
// 为什么不另造第三套范式：技能调度（ADR 0006）已经确立了「窗口对齐 + 幂等键 +
// 逐条错误上报」三件套。本调度只换触发体（调 `Service.Report` 而不是入队技能行），
// 窗口对齐与错误上报沿用同一写法（`time.Truncate` + 逐条 `report`）。
//
// 窗口（window）两态：
//   - `daily`：周期 = tick 当天的 UTC 日期（`period_start = period_end = YYYY-MM-DD`），
//     一个自然日恰好一个周期，重复 tick 撞同一把幂等键；
//   - `explicit`：周期固定为配置里的 `[start, end]`（一次性窗口，例如回看一段）；
//     它天然只有一个窗口，重复 tick 同样幂等。
//
// 幂等**不靠 tick 频率**：`Service.Report` 先按 (definition_hash, period_start,
// period_end) 查既有行，命中就不调 core、不写第二行。所以进程重启 / 多副本 /
// 人工重放都不会写出重复证据（并发首写是已知边界，见 service.go 的 Report 注释）。
//
// 容差为什么内联在配置里：v1 控制面**没有容差表存储**（双跑的 `tolerance_ref` 指向
// 的是 spec 里的引用，没有落表）；在编排侧凭空造一张容差表就是第二本账。配置因此
// 直接内联契约对象 `dualrun.Tolerance`（含 `content_hash`），启动期 `Validate` 复算。

import (
	"context"
	"fmt"
	"log"
	"strings"
	"time"

	cdualrun "github.com/ruoxizhnya/tellurion-contracts/dualrun"
	cfp "github.com/ruoxizhnya/tellurion-contracts/forwardpaper"
)

// 窗口模式（两值闭集）。
const (
	// WindowDaily：周期 = tick 当天（UTC 日期）。
	WindowDaily = "daily"
	// WindowExplicit：周期 = 配置里的 `[start, end]` 闭区间。
	WindowExplicit = "explicit"
)

// MonitorWindow 是调度窗口配置。
type MonitorWindow struct {
	// Mode 是窗口模式（daily / explicit）。
	Mode string `json:"mode"`
	// Start / End 只在 explicit 下使用（`YYYY-MM-DD`，闭区间）。
	Start string `json:"start,omitempty"`
	End   string `json:"end,omitempty"`
}

// Validate 校验窗口配置（启动期一次判定，而不是第一个窗口才发现）。
func (w MonitorWindow) Validate() error {
	switch strings.TrimSpace(w.Mode) {
	case WindowDaily:
		if strings.TrimSpace(w.Start) != "" || strings.TrimSpace(w.End) != "" {
			return fmt.Errorf("%w: window.mode=daily 时不得带 start / end（周期由 tick 当天决定）", ErrInvalidRequest)
		}
		return nil
	case WindowExplicit:
		start, err := parseDate("window.start", w.Start)
		if err != nil {
			return err
		}
		end, err := parseDate("window.end", w.End)
		if err != nil {
			return err
		}
		if end.Before(start) {
			return fmt.Errorf("%w: window.end=%q 早于 window.start=%q", ErrInvalidRequest, w.End, w.Start)
		}
		return nil
	default:
		return fmt.Errorf("%w: window.mode=%q 不在两值内（%s / %s）", ErrInvalidRequest, w.Mode, WindowDaily, WindowExplicit)
	}
}

// period 返回本次 tick 的周期（闭区间两端）。
func (w MonitorWindow) period(now time.Time) (string, string, error) {
	if err := w.Validate(); err != nil {
		return "", "", err
	}
	if strings.TrimSpace(w.Mode) == WindowExplicit {
		return w.Start, w.End, nil
	}
	day := now.UTC().Format(dateLayout)
	return day, day, nil
}

// MonitorSchedule 是一条监控调度配置（部署配置项，不落库）。
//
// `DefinitionHash` / `PaperID` 是**配置身份**：它们必须与内联 `Spec` 上的同名字段
// 一致——两份说法不一致时启动即失败，而不是让一个 schedule 用另一个策略的 spec 去跑。
type MonitorSchedule struct {
	// Name 是配置身份（日志与错误上报按它区分）。
	Name string `json:"name"`
	// DefinitionHash 是被监控的策略定义身份（= Spec.DefinitionHash）。
	DefinitionHash string `json:"definition_hash"`
	// PaperID 是被监控的前瞻 Paper（= Spec.PaperID）。
	PaperID string `json:"paper_id"`
	// Spec 是预注册 spec 原文（core 只读端点按它取预期侧）。
	Spec cfp.Spec `json:"spec"`
	// Tolerance 是内联容差表（v1 没有容差表存储，见文件头）。
	Tolerance cdualrun.Tolerance `json:"tolerance"`
	// Window 是周期口径（daily / explicit）。
	Window MonitorWindow `json:"window"`
	// IntervalSeconds 是调度 tick 的窗口长度（秒）；周期由 Window 决定，
	// interval 只影响 tick 频率（去重靠幂等键，不靠频率）。
	IntervalSeconds int `json:"interval_seconds"`
	// Enabled 为 false 时 Tick 跳过该条（默认关闭 = 不改既有行为）。
	Enabled bool `json:"enabled"`
}

// interval 返回 tick 窗口长度（默认 1 天；<=0 视为配置错误，由 Validate 拒）。
func (s MonitorSchedule) interval() time.Duration {
	return time.Duration(s.IntervalSeconds) * time.Second
}

// Validate 在装配期校验配置。
func (s MonitorSchedule) Validate() error {
	if strings.TrimSpace(s.Name) == "" {
		return fmt.Errorf("%w: monitor schedule name is required", ErrInvalidRequest)
	}
	if s.IntervalSeconds <= 0 {
		return fmt.Errorf("%w: monitor schedule %q interval_seconds must be positive", ErrInvalidRequest, s.Name)
	}
	if err := s.Window.Validate(); err != nil {
		return fmt.Errorf("monitor schedule %q window: %w", s.Name, err)
	}
	if err := s.Spec.Validate(); err != nil {
		return fmt.Errorf("monitor schedule %q spec: %w", s.Name, err)
	}
	if err := s.Tolerance.Validate(); err != nil {
		return fmt.Errorf("monitor schedule %q tolerance: %w", s.Name, err)
	}
	if strings.TrimSpace(s.DefinitionHash) != s.Spec.DefinitionHash {
		return fmt.Errorf("%w: monitor schedule %q definition_hash=%q 与 spec.definition_hash=%q 不一致",
			ErrInvalidRequest, s.Name, s.DefinitionHash, s.Spec.DefinitionHash)
	}
	if strings.TrimSpace(s.PaperID) != s.Spec.PaperID {
		return fmt.Errorf("%w: monitor schedule %q paper_id=%q 与 spec.paper_id=%q 不一致",
			ErrInvalidRequest, s.Name, s.PaperID, s.Spec.PaperID)
	}
	return nil
}

// SchedulerOptions 是可注入项。
type SchedulerOptions struct {
	// Now 返回当前时间（默认 time.Now；测试固定时钟）。
	Now func() time.Time
	// OnError 是逐条失败的上报出口（nil = 只记日志）。调度失败**不得**静默：
	// 失败可见性用例就靠这个出口 + Tick 的返回值两条腿。
	OnError func(schedule string, err error)
}

// Scheduler 是固定间隔的监控调度触发源。
type Scheduler struct {
	svc       *Service
	schedules []MonitorSchedule
	now       func() time.Time
	onError   func(string, error)
}

// NewScheduler 校验全部配置后构造（任一配置非法 ⇒ 启动失败）。
func NewScheduler(svc *Service, schedules []MonitorSchedule, opts SchedulerOptions) (*Scheduler, error) {
	if svc == nil {
		return nil, fmt.Errorf("%w: monitor service is required", ErrInvalidRequest)
	}
	seen := make(map[string]bool, len(schedules))
	for i, schedule := range schedules {
		if err := schedule.Validate(); err != nil {
			return nil, fmt.Errorf("schedule #%d: %w", i, err)
		}
		name := strings.TrimSpace(schedule.Name)
		if seen[name] {
			return nil, fmt.Errorf("%w: duplicate monitor schedule name %q", ErrInvalidRequest, name)
		}
		seen[name] = true
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	return &Scheduler{svc: svc, schedules: schedules, now: now, onError: opts.OnError}, nil
}

// Tick 对每条启用的配置在当前窗口各触发一次，返回**本次新建**的证据行数。
//
// 已存在同 (definition, period) 的证据（created=false）不算新建：那是重复 tick、
// 进程重启或多副本的正常幂等。任何一条失败都**不中断其余配置**，但会被逐条上报
// （`OnError` + 日志）并作为返回值交给调用方——吞掉失败等于把「监控没跑」伪装成
// 「监控没问题」。
func (s *Scheduler) Tick(ctx context.Context) (int, error) {
	now := s.now().UTC()
	created := 0
	var firstErr error
	for _, schedule := range s.schedules {
		if !schedule.Enabled {
			continue
		}
		start, end, err := schedule.Window.period(now)
		if err != nil {
			s.report(ctx, schedule, err)
			if firstErr == nil {
				firstErr = fmt.Errorf("schedule %q: %w", schedule.Name, err)
			}
			continue
		}
		result, err := s.svc.Report(ctx, Target{
			Spec:        schedule.Spec,
			Tolerance:   schedule.Tolerance,
			PeriodStart: start,
			PeriodEnd:   end,
		})
		if err != nil {
			s.report(ctx, schedule, err)
			if firstErr == nil {
				firstErr = fmt.Errorf("schedule %q: %w", schedule.Name, err)
			}
			continue
		}
		if result.Created {
			created++
			log.Printf("monitor scheduler: recorded %s (%s %s..%s coverage=%s)",
				result.EvidenceID, schedule.Name, start, end, result.Evidence.Coverage)
		}
	}
	return created, firstErr
}

// Run 周期 Tick，直到 ctx 结束。单轮失败只记日志（与技能调度同一条纪律：
// 退出会把一次数据库抖动放大成「监控永久停摆」）。
func (s *Scheduler) Run(ctx context.Context, every time.Duration) {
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
				log.Printf("monitor scheduler: %v", err)
			}
		}
	}
}

// report 把一条调度失败送到上报出口（出口本身失败只记日志，不改变「这条没跑成」）。
func (s *Scheduler) report(_ context.Context, schedule MonitorSchedule, cause error) {
	log.Printf("monitor scheduler: %q: %v", schedule.Name, cause)
	if s.onError == nil {
		return
	}
	s.onError(schedule.Name, cause)
}
