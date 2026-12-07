package forwardpaper

// ForwardPaper 控制面的服务层（V3 M2 T7，2026-12-07）。
//
// 状态机（五值闭集，contracts forwardpaper.State）：
//
//	registered → running →（停止条件触发）→ stopped → completed / aborted
//	                          └→ running → completed（end_date 已到由 runner 侧自然停）
//	任意非终态 → aborted（人工中止，reason 必填）
//
// 三条硬边界：
//   - **不自动晋级**：本包不写 promotion 账本；晋级只走 T3 端点。promotion 通过
//     `ForwardPaperAdmission`（只读）问 FP 状态。
//   - **不重算指标**：停止条件评估只消费 runner 上报的 metrics；缺测 = 不触发，
//     判词如实点名。
//   - **runner 未装配 = 不开跑**：Start / RunDay 在端口缺席时 fail-closed。

import (
	"context"
	"fmt"
	"strings"
	"time"

	cfp "github.com/ruoxizhnya/tellurion-contracts/forwardpaper"
)

// Deps 是控制面的端口。Store 必填；Runner 未装配 ⇒ Start / RunDay 503
// `forward_paper_runner_unwired`（fail-closed，不启动一个没人执行的 FP）。
type Deps struct {
	Store  Store
	Runner Runner
	// Now 是时钟（服务层当前只用于判词留痕；registered_at 由调用方给——
	// 它是 spec 内容的一部分，进 spec_hash）。nil = time.Now。
	Now func() time.Time
}

// Service 是 ForwardPaper 的控制面服务。
type Service struct {
	store  Store
	runner Runner
	now    func() time.Time
}

// New 构造控制面（Runner 可为 nil：装配层据此回 503，不在构造期 panic）。
func New(deps Deps) *Service {
	now := deps.Now
	if now == nil {
		now = time.Now
	}
	return &Service{store: deps.Store, runner: deps.Runner, now: now}
}

// RegisterSpec 登记一份预注册 spec（幂等）。
//
// 顺序即判据：spec_hash 服务端复算（调用方传值与复算不一致即拒；空则补上）→
// contracts Spec.Validate（含 stop_conditions ≥1、指纹复算自检）→ 写侧冲突判定：
// 同 paper_id 同载荷（同指纹）幂等返回既有行；同 paper_id 不同载荷 ⇒
// ErrPaperIDConflict；同指纹不同 id ⇒ ErrSpecHashConflict。
func (s *Service) RegisterSpec(ctx context.Context, in Spec) (Spec, bool, error) {
	if s.store == nil {
		return Spec{}, false, fmt.Errorf("%w: forward paper store is required", ErrInvalidRequest)
	}
	in.PaperID = strings.TrimSpace(in.PaperID)
	computed, err := in.ComputeSpecHash()
	if err != nil {
		return Spec{}, false, fmt.Errorf("%w: spec_hash 无法复算：%v", ErrInvalidRequest, err)
	}
	if strings.TrimSpace(in.SpecHash) != "" && in.SpecHash != computed {
		return Spec{}, false, fmt.Errorf("%w: 调用方 spec_hash %q 与复算值 %q 不一致（指纹由内容派生，本仓不复写调用方的自报值）",
			ErrInvalidRequest, in.SpecHash, computed)
	}
	in.SpecHash = computed
	if err := in.Validate(); err != nil {
		return Spec{}, false, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	created, err := s.store.SaveSpec(ctx, in)
	if err != nil {
		return Spec{}, false, err
	}
	row, err := s.store.GetSpec(ctx, in.PaperID)
	if err != nil {
		return Spec{}, false, err
	}
	return row.Spec, created, nil
}

// Start 把 paper 从 registered 开到 running。
//
// 判定顺序：runner 未装配 ⇒ 503（装配期问题优先于业务状态，fail-closed）→
// 未注册 ⇒ 404 → 已在 running / 其它态 ⇒ 409 invalid_transition → CAS 迁移。
func (s *Service) Start(ctx context.Context, paperID, actor string) (State, error) {
	if strings.TrimSpace(actor) == "" {
		return "", fmt.Errorf("%w: actor 必填（谁启动的）", ErrInvalidRequest)
	}
	if s.runner == nil {
		return "", ErrRunnerUnwired
	}
	row, err := s.store.GetSpec(ctx, paperID)
	if err != nil {
		return "", err
	}
	if row.State != cfp.StateRegistered {
		return "", fmt.Errorf("%w: paper %s 当前态是 %s（只有 registered 可 start）",
			ErrInvalidTransition, paperID, row.State)
	}
	if err := s.store.SetState(ctx, paperID, cfp.StateRegistered, cfp.StateRunning,
		"started by "+strings.TrimSpace(actor)); err != nil {
		return "", err
	}
	return cfp.StateRunning, nil
}

// RunDay 执行一个交易日（幂等）。
//
// 判定顺序：日期形状 → runner 未装配 ⇒ 503 → 未注册 ⇒ 404 → 非 running ⇒
// 409 `forward_paper_not_running`（含「停止条件已触发过」：停止只触发一次）→
// 该日已有行 ⇒ 幂等读回（不重跑、不追加）→ 调 runner → 停止条件评估 → 落行
// →（触发时）running→stopped。
func (s *Service) RunDay(ctx context.Context, paperID, tradingDay string) (RunRecord, bool, error) {
	if err := validateDay(tradingDay); err != nil {
		return RunRecord{}, false, err
	}
	if s.runner == nil {
		return RunRecord{}, false, ErrRunnerUnwired
	}
	row, err := s.store.GetSpec(ctx, paperID)
	if err != nil {
		return RunRecord{}, false, err
	}
	if row.State != cfp.StateRunning {
		return RunRecord{}, false, fmt.Errorf("%w: paper %s 当前态是 %s（RunDay 只在 running 执行；停止条件触发后不重跑）",
			ErrNotRunning, paperID, row.State)
	}
	existing, err := s.store.ListRuns(ctx, paperID)
	if err != nil {
		return RunRecord{}, false, err
	}
	for _, prev := range existing {
		if prev.TradingDay == tradingDay {
			return prev, false, nil
		}
	}
	rec, err := s.runner.RunDay(ctx, row.Spec, tradingDay)
	if err != nil {
		return RunRecord{}, false, fmt.Errorf("forwardpaper: runner run-day %s of %s: %w", tradingDay, paperID, err)
	}
	rec.PaperID = paperID
	rec.TradingDay = tradingDay
	if rec.State == "" {
		rec.State = cfp.StateRunning
	}
	triggered, verdict := evaluateStopConditions(row.Spec, rec)
	if triggered {
		rec.State = cfp.StateStopped
		rec.ErrorCode = "stop_condition"
		rec.ErrorMessage = verdict
	}
	if err := rec.Validate(); err != nil {
		return RunRecord{}, false, fmt.Errorf("%w: runner 回报的日循环行不合法：%v", ErrInvalidRequest, err)
	}
	saved, _, err := s.store.SaveRun(ctx, rec)
	if err != nil {
		return RunRecord{}, false, err
	}
	if triggered {
		// 停止条件触发 ⇒ paper running→stopped（CAS；停止只触发一次）。
		if err := s.store.SetState(ctx, paperID, cfp.StateRunning, cfp.StateStopped, verdict); err != nil {
			return saved, true, err
		}
	}
	return saved, true, nil
}

// Complete 把 paper 收到 completed：stopped→completed（人工确认按预注册停止的
// 结果）或 running→completed（end_date 已到由 runner 侧自然停）。aborted 不可
// complete；registered（从未开跑）也不可 complete。
func (s *Service) Complete(ctx context.Context, paperID, actor string) (State, error) {
	if strings.TrimSpace(actor) == "" {
		return "", fmt.Errorf("%w: actor 必填（谁确认完成的）", ErrInvalidRequest)
	}
	row, err := s.store.GetSpec(ctx, paperID)
	if err != nil {
		return "", err
	}
	switch row.State {
	case cfp.StateStopped, cfp.StateRunning:
	case cfp.StateAborted:
		return "", fmt.Errorf("%w: paper %s 已 aborted，不得 complete（中止的结果不走完成通道）",
			ErrInvalidTransition, paperID)
	default:
		return "", fmt.Errorf("%w: paper %s 当前态是 %s，不得 complete（只有 running / stopped 可完成）",
			ErrInvalidTransition, paperID, row.State)
	}
	if err := s.store.SetState(ctx, paperID, row.State, cfp.StateCompleted,
		"completed by "+strings.TrimSpace(actor)); err != nil {
		return "", err
	}
	return cfp.StateCompleted, nil
}

// Abort 把任意**非终态**（registered / running / stopped）收到 aborted。
// reason 必填（缺 ⇒ 400 abort_reason_missing）；终态（completed / aborted）
// 不可再中止。
func (s *Service) Abort(ctx context.Context, paperID, actor, reason string) (State, error) {
	if strings.TrimSpace(reason) == "" {
		return "", ErrAbortReasonMissing
	}
	if strings.TrimSpace(actor) == "" {
		return "", fmt.Errorf("%w: actor 必填（谁中止的）", ErrInvalidRequest)
	}
	row, err := s.store.GetSpec(ctx, paperID)
	if err != nil {
		return "", err
	}
	switch row.State {
	case cfp.StateRegistered, cfp.StateRunning, cfp.StateStopped:
	case cfp.StateAborted:
		return "", fmt.Errorf("%w: paper %s 已 aborted，不重复中止", ErrInvalidTransition, paperID)
	default:
		return "", fmt.Errorf("%w: paper %s 已 completed，不得中止（已完成是历史事实）",
			ErrInvalidTransition, paperID)
	}
	verdict := "aborted by " + strings.TrimSpace(actor) + ": " + strings.TrimSpace(reason)
	if err := s.store.SetState(ctx, paperID, row.State, cfp.StateAborted, verdict); err != nil {
		return "", err
	}
	return cfp.StateAborted, nil
}

// View 是读面回执：spec + 全部日循环行 + 当前态（含终态留痕）。
type View struct {
	Spec        Spec        `json:"spec"`
	State       State       `json:"state"`
	StateReason string      `json:"state_reason,omitempty"`
	Runs        []RunRecord `json:"runs"`
}

// StateOf 读一个 paper 的完整状态（spec + 全部 run 行 + 当前态）。
func (s *Service) StateOf(ctx context.Context, paperID string) (View, error) {
	row, err := s.store.GetSpec(ctx, paperID)
	if err != nil {
		return View{}, err
	}
	runs, err := s.store.ListRuns(ctx, paperID)
	if err != nil {
		return View{}, err
	}
	if runs == nil {
		runs = []RunRecord{}
	}
	return View{Spec: row.Spec, State: row.State, StateReason: row.Reason, Runs: runs}, nil
}

// ForwardPaperAdmission 是晋级门禁的 FP 读口（V3 M2 T7 接线；promotion 只读，
// 不经过它写任何东西）。
//
//   - active = 存在 definition_hash 相符且 state ∈ {registered, running} 的 spec
//     （→forward_paper 的放行判据）；
//   - latest = 该定义**最新**（registered_at 最大，同刻取 paper_id 字典序大者）spec
//     的状态（→champion_candidate 的判据：completed / stopped 才算 finished）；
//     无 spec 时 latest = ""。
func (s *Service) ForwardPaperAdmission(ctx context.Context, definitionHash string) (active bool, latest State, err error) {
	if s.store == nil {
		return false, "", fmt.Errorf("%w: forward paper store is required", ErrInvalidRequest)
	}
	rows, err := s.store.ListSpecsByDefinition(ctx, definitionHash)
	if err != nil {
		return false, "", fmt.Errorf("forwardpaper: list specs of definition: %w", err)
	}
	var newest SpecRow
	var newestAt time.Time
	for _, row := range rows {
		if row.State == cfp.StateRegistered || row.State == cfp.StateRunning {
			active = true
		}
		at, perr := time.Parse(time.RFC3339, row.Spec.RegisteredAt)
		if perr != nil {
			at = time.Time{}
		}
		if newest.Spec.PaperID == "" ||
			at.After(newestAt) ||
			(at.Equal(newestAt) && row.Spec.PaperID > newest.Spec.PaperID) {
			newest, newestAt = row, at
		}
	}
	if newest.Spec.PaperID != "" {
		latest = newest.State
	}
	return active, latest, nil
}

// evaluateStopConditions 把 runner 上报的 metrics 逐条对预注册停止条件。
//
// 口径（施工单）：只评估四个有数值量纲的类别（max_drawdown / tracking_error /
// cost_drift 是比率，超过阈值即触发；data_gap_days 是天数，达到阈值即触发）；
// 缺测的指标**如实不触发**并在判词里点名；manual / max_calendar_days 不由控制面
// 评估（前者是人工停止无阈值，后者由 runner 侧按 end_date 自然停）。
//
// 返回 (是否触发, 判词)。判词逐条点名 kind + threshold + 实测值（触发时写进
// run 行 error_message 与 paper 的 state_reason，可审计）。
func evaluateStopConditions(spec Spec, rec RunRecord) (bool, string) {
	var notes []string
	triggered := false
	for _, cond := range spec.StopConditions {
		switch cond.Kind {
		case cfp.StopMaxDrawdown, cfp.StopTrackingError, cfp.StopCostDrift, cfp.StopDataGapDays:
			observed, ok := rec.Metrics[string(cond.Kind)]
			if !ok {
				notes = append(notes, fmt.Sprintf("%s 未触发（指标缺测，如实不评）", cond.Kind))
				continue
			}
			// 比率类是「超过」阈值；天数类是「达到」阈值。
			hit := observed > cond.Threshold
			if cond.Kind == cfp.StopDataGapDays {
				hit = observed >= cond.Threshold
			}
			if hit {
				triggered = true
				notes = append(notes, fmt.Sprintf("%s 触发：阈值 %v，实测 %v", cond.Kind, cond.Threshold, observed))
			} else {
				notes = append(notes, fmt.Sprintf("%s 未触发：阈值 %v，实测 %v", cond.Kind, cond.Threshold, observed))
			}
		case cfp.StopManual:
			notes = append(notes, "manual 不由控制面评估（人工停止无阈值）")
		default:
			notes = append(notes, fmt.Sprintf("%s 不由控制面评估（由 runner 侧按预注册窗口处理）", cond.Kind))
		}
	}
	return triggered, strings.Join(notes, "；")
}

// validateDay 校验 `YYYY-MM-DD`（与 contracts 同一口径：不接受时区、非规范写法）。
func validateDay(day string) error {
	if strings.TrimSpace(day) == "" {
		return fmt.Errorf("%w: trading_day 必填", ErrInvalidRequest)
	}
	parsed, err := time.Parse("2006-01-02", day)
	if err != nil {
		return fmt.Errorf("%w: trading_day=%q 必须是 YYYY-MM-DD 日期：%v", ErrInvalidRequest, day, err)
	}
	if parsed.Format("2006-01-02") != day {
		return fmt.Errorf("%w: trading_day=%q 不是规范写法（应写成 %q）", ErrInvalidRequest, day, parsed.Format("2006-01-02"))
	}
	return nil
}
