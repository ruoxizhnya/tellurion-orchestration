package dualrun

// 双跑控制面的服务层（V3 M3a T2，2026-12-08）。
//
// 状态机（五值闭集，设计 §8.1）：
//
//	registered → running → completed
//	                     ↘ stopped（candidate_failed：候选链当日失败，旧链继续）
//	                     ↘ aborted（旧链不可用 / 人工中止，原因必写）
//
// 四条硬边界：
//   - **候选失败不牵连旧链**：候选链当日失败只把**本轮双跑**停在
//     `stopped(candidate_failed)`；旧链的日账、结论与读面一个字都不动。
//   - **旧链不可用即 aborted**：权威链当日读不到时继续产出对照就是把「缺输入」
//     当成「比较过了」，所以直接回 aborted 并如实写原因。
//   - **不重算指标**：日账、结论全部是调用方（core T3）上报的载荷；本包只判形状、
//     幂等与状态。
//   - **不自动切换**：`SubmitSwitch` 只写一条记录；它不改任何状态、不写 promotion
//     账本、不触发任何下游动作（设计 D-2 / §8.2）。

import (
	"context"
	"fmt"
	"strings"
)

// Service 是双跑控制面服务。
type Service struct {
	store Store
}

// New 构造控制面。store 为 nil 时所有方法回 ErrInvalidRequest（装配层据此不注册
// 路由，而不是构造期 panic）。
func New(store Store) *Service { return &Service{store: store} }

// RegisterSpec 登记一份预注册 spec（幂等）。
//
// 判据顺序：store 就位 → contracts `Spec.Validate`（含 `spec_hash` 复算自检、
// 冻结点 / 容差 / 两链引用的身份校验）→ 写侧冲突判定。**服务端不替调用方补
// `spec_hash`**：指纹由内容派生是契约层的硬判据（`dualrun.ParseSpec` 同一口径），
// 这里再"帮忙算一次"会让「调用方自报的 hash」与「实际注册的 hash」出现两条来源。
func (s *Service) RegisterSpec(ctx context.Context, spec Spec) (Spec, bool, error) {
	if s.store == nil {
		return Spec{}, false, fmt.Errorf("%w: dualrun store is required", ErrInvalidRequest)
	}
	if err := spec.Validate(); err != nil {
		return Spec{}, false, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	created, err := s.store.SaveSpec(ctx, spec)
	if err != nil {
		return Spec{}, false, err
	}
	row, err := s.store.GetSpec(ctx, spec.DualRunID)
	if err != nil {
		return Spec{}, false, err
	}
	return row.Spec, created, nil
}

// Start 把双跑从 registered 开到 running。
//
// 判定顺序：actor 必填 → 未注册 404 → 非 registered 409 `invalid_transition`
// → CAS 迁移。spec 在注册时已通过 `Validate`（含 `tolerance_ref` /
// `authority_freeze_id` / 两链引用），所以这里不重复判「能不能开跑」。
func (s *Service) Start(ctx context.Context, dualRunID, actor string) (State, error) {
	if s.store == nil {
		return "", fmt.Errorf("%w: dualrun store is required", ErrInvalidRequest)
	}
	if strings.TrimSpace(actor) == "" {
		return "", fmt.Errorf("%w: actor 必填（谁启动的）", ErrInvalidRequest)
	}
	row, err := s.store.GetSpec(ctx, dualRunID)
	if err != nil {
		return "", err
	}
	if row.State != StateRegistered {
		return "", fmt.Errorf("%w: dual run %s 当前态是 %s（只有 registered 可 start）",
			ErrInvalidTransition, dualRunID, row.State)
	}
	if err := s.store.SetState(ctx, dualRunID, StateRegistered, StateRunning,
		"started by "+strings.TrimSpace(actor)); err != nil {
		return "", err
	}
	return StateRunning, nil
}

// RecordDay 落一行日账（幂等），并在**新行**上评估状态迁移。
//
// 判定顺序：contracts 形状（`DailyRecord.Validate`，含「任一链非 ok ⇒ 结论必须
// unavailable」）→ 未注册 404 → 非 running 409 `dual_run_not_running` → 交易日
// 越窗 409 `day_outside_window` → 幂等读回（已有行 ⇒ 不重判、不追加）→ 落行
// →（新行）状态评估。
//
// 状态评估（只在 created 时做：重复上报同一日不得二次触发迁移）：
//   - 权威链非 ok ⇒ `aborted(authority_unavailable: …)`；
//   - 候选链 failed ⇒ `stopped(candidate_failed: …)`；
//   - 候选链 unavailable ⇒ 保持 running（当日结论如实是 unavailable，缺口允许次日
//     补齐；把它当失败会掩盖「数据没到」与「策略跑挂了」的区别）。
func (s *Service) RecordDay(ctx context.Context, rec DailyRecord) (DayRow, bool, error) {
	if s.store == nil {
		return DayRow{}, false, fmt.Errorf("%w: dualrun store is required", ErrInvalidRequest)
	}
	if err := rec.Validate(); err != nil {
		return DayRow{}, false, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	row, err := s.store.GetSpec(ctx, rec.DualRunID)
	if err != nil {
		return DayRow{}, false, err
	}
	if row.State != StateRunning {
		return DayRow{}, false, fmt.Errorf("%w: dual run %s 当前态是 %s（日账只在 running 收；候选链停过就不再收）",
			ErrNotRunning, rec.DualRunID, row.State)
	}
	if rec.TradingDay < row.Spec.WindowStart || rec.TradingDay > row.Spec.WindowEnd {
		return DayRow{}, false, fmt.Errorf("%w: trading_day %s 不在预注册窗口 [%s, %s] 内",
			ErrDayOutOfWindow, rec.TradingDay, row.Spec.WindowStart, row.Spec.WindowEnd)
	}
	hash, err := rec.ComputeHash()
	if err != nil {
		return DayRow{}, false, fmt.Errorf("%w: 日账行指纹无法派生：%v", ErrInvalidRequest, err)
	}
	saved, created, err := s.store.SaveDay(ctx, rec, hash)
	if err != nil {
		return DayRow{}, false, err
	}
	if !created {
		// 同日重放：读回既有行，不重判状态（停止只发生一次）。
		return saved, false, nil
	}
	if rec.Authority.Status != ChainStatusOK {
		reason := fmt.Sprintf("%s: day=%s reason=%s", ReasonAuthorityUnavailable, rec.TradingDay, rec.Authority.Reason)
		if err := s.store.SetState(ctx, rec.DualRunID, StateRunning, StateAborted, reason); err != nil {
			return saved, true, err
		}
		return saved, true, nil
	}
	if rec.Candidate.Status == ChainStatusFailed {
		reason := fmt.Sprintf("%s: day=%s reason=%s", ReasonCandidateFailed, rec.TradingDay, rec.Candidate.Reason)
		if err := s.store.SetState(ctx, rec.DualRunID, StateRunning, StateStopped, reason); err != nil {
			return saved, true, err
		}
	}
	return saved, true, nil
}

// Complete 把双跑收到 completed（人工确认窗口走完）。
//
// 判据：state == running（stopped 的候选链已停，不得判完成；aborted 不可完成）→
// 日账非空 → 最后一日 = `window_end`（窗口末端已到）→ CAS。
//
// **已知边界（如实登记）**：窗口内的**逐日缺口**检测依赖交易日历（owner 是 data
// 仓的 `GET /api/v1/trading/calendar`），本单不接日历，因此只判「末端已到 + 无越窗
// 行」，不判「窗口内每个交易日都有行」。缺日检测留待 M3a T3 接入日历后补（TASKS）。
func (s *Service) Complete(ctx context.Context, dualRunID, actor string) (State, error) {
	if s.store == nil {
		return "", fmt.Errorf("%w: dualrun store is required", ErrInvalidRequest)
	}
	actor = strings.TrimSpace(actor)
	if actor == "" {
		return "", fmt.Errorf("%w: actor 必填（谁确认完成的）", ErrInvalidRequest)
	}
	row, err := s.store.GetSpec(ctx, dualRunID)
	if err != nil {
		return "", err
	}
	switch row.State {
	case StateRunning:
	case StateStopped:
		return "", fmt.Errorf("%w: dual run %s 已 stopped（%s），不得 complete —— 候选链停过就不是跑完的窗口",
			ErrInvalidTransition, dualRunID, row.Reason)
	default:
		return "", fmt.Errorf("%w: dual run %s 当前态是 %s，不得 complete（只有 running 可完成）",
			ErrInvalidTransition, dualRunID, row.State)
	}
	days, err := s.store.ListDays(ctx, dualRunID)
	if err != nil {
		return "", err
	}
	if len(days) == 0 {
		return "", fmt.Errorf("%w: dual run %s 没有任何日账，不得 completed（窗口没跑过不等于跑完了）",
			ErrDayLedgerIncomplete, dualRunID)
	}
	last := days[len(days)-1].Record.TradingDay
	if last != row.Spec.WindowEnd {
		return "", fmt.Errorf("%w: 最后一行日账是 %s，窗口末端是 %s（窗口没走完不得 completed）",
			ErrDayLedgerIncomplete, last, row.Spec.WindowEnd)
	}
	reason := fmt.Sprintf("completed by %s（日账 %d 天，窗口 %s..%s）", actor, len(days), row.Spec.WindowStart, row.Spec.WindowEnd)
	if err := s.store.SetState(ctx, dualRunID, StateRunning, StateCompleted, reason); err != nil {
		return "", err
	}
	return StateCompleted, nil
}

// Abort 把任意**非终态**（registered / running / stopped）收到 aborted。
// reason 必填（缺 ⇒ 400 `abort_reason_missing` 由 HTTP 层折）；终态不可再中止。
func (s *Service) Abort(ctx context.Context, dualRunID, actor, reason string) (State, error) {
	if s.store == nil {
		return "", fmt.Errorf("%w: dualrun store is required", ErrInvalidRequest)
	}
	reason = strings.TrimSpace(reason)
	actor = strings.TrimSpace(actor)
	if reason == "" {
		return "", fmt.Errorf("%w: reason 必填（为什么中止）", ErrInvalidRequest)
	}
	if actor == "" {
		return "", fmt.Errorf("%w: actor 必填（谁中止的）", ErrInvalidRequest)
	}
	row, err := s.store.GetSpec(ctx, dualRunID)
	if err != nil {
		return "", err
	}
	switch row.State {
	case StateRegistered, StateRunning, StateStopped:
	case StateAborted:
		return "", fmt.Errorf("%w: dual run %s 已 aborted，不重复中止", ErrInvalidTransition, dualRunID)
	default:
		return "", fmt.Errorf("%w: dual run %s 已 completed，不得中止（已完成是历史事实）",
			ErrInvalidTransition, dualRunID)
	}
	verdict := fmt.Sprintf("%s by %s: %s", ReasonManual, actor, reason)
	if err := s.store.SetState(ctx, dualRunID, row.State, StateAborted, verdict); err != nil {
		return "", err
	}
	return StateAborted, nil
}

// ChainDayView 是读面的一行：某条链在某交易日的事实 + 角色标注 + 当日结论。
//
// `Authority` 是**角色**而不是身份：候选链的每一行都必须带 `candidate`，让下游无法
// 把候选数据当成权威读数（设计 D-1「core 候选链输出必须带 authority=candidate」）。
type ChainDayView struct {
	TradingDay string     `json:"trading_day"`
	Authority  ChainRole  `json:"authority"`
	Chain      ChainDay   `json:"chain"`
	Conclusion Conclusion `json:"diff_conclusion"`
	DiffReason string     `json:"diff_reason,omitempty"`
}

// ChainView 是一条链的读面（默认读面只回权威链）。
type ChainView struct {
	DualRunID string         `json:"dual_run_id"`
	Authority ChainRole      `json:"authority"`
	ChainID   string         `json:"chain_id"`
	Days      []ChainDayView `json:"days"`
}

// View 是一个双跑的完整读面：spec + 当前态 + **权威链**的日账 + 切换记录。
//
// 候选链**不在**这里：要看候选数据必须显式请求候选读面，且每一行自带
// `authority: "candidate"`（这条隔离是设计 D-1 的硬判据，不是排版偏好）。
type View struct {
	DualRunID   string            `json:"dual_run_id"`
	State       State             `json:"state"`
	StateReason string            `json:"state_reason,omitempty"`
	Spec        Spec              `json:"spec"`
	Chain       ChainView         `json:"authority_chain"`
	Switches    []AuthoritySwitch `json:"authority_switches"`
}

// StateOf 读一个双跑的完整状态（默认只回权威链）。
func (s *Service) StateOf(ctx context.Context, dualRunID string) (View, error) {
	if s.store == nil {
		return View{}, fmt.Errorf("%w: dualrun store is required", ErrInvalidRequest)
	}
	row, err := s.store.GetSpec(ctx, dualRunID)
	if err != nil {
		return View{}, err
	}
	chain, err := s.Chain(ctx, dualRunID, RoleAuthority)
	if err != nil {
		return View{}, err
	}
	switches, err := s.store.ListSwitches(ctx, dualRunID)
	if err != nil {
		return View{}, err
	}
	if switches == nil {
		switches = []AuthoritySwitch{}
	}
	return View{
		DualRunID:   row.Spec.DualRunID,
		State:       row.State,
		StateReason: row.Reason,
		Spec:        row.Spec,
		Chain:       chain,
		Switches:    switches,
	}, nil
}

// Chain 读一条链的日账。role 为空按权威链处理（默认读面）；未知角色 400。
//
// 隔离判据：`authority` 链只取每行的 `authority` 一半，`candidate` 链只取
// `candidate` 一半且逐行标注角色——两个分支各取各的列，形状上不存在「混一份」。
func (s *Service) Chain(ctx context.Context, dualRunID string, role ChainRole) (ChainView, error) {
	if s.store == nil {
		return ChainView{}, fmt.Errorf("%w: dualrun store is required", ErrInvalidRequest)
	}
	role = ChainRole(strings.TrimSpace(string(role)))
	if role == "" {
		role = RoleAuthority
	}
	if !role.Valid() {
		return ChainView{}, fmt.Errorf("%w: 链角色 %q 不在两值内（%s / %s）",
			ErrInvalidRequest, role, RoleAuthority, RoleCandidate)
	}
	// 先确认双跑存在：未知 id 必须回 404，而不是「这条链还没有日账」。
	if _, err := s.store.GetSpec(ctx, dualRunID); err != nil {
		return ChainView{}, err
	}
	days, err := s.store.ListDays(ctx, dualRunID)
	if err != nil {
		return ChainView{}, err
	}
	view := ChainView{DualRunID: dualRunID, Authority: role, Days: make([]ChainDayView, 0, len(days))}
	for _, day := range days {
		item := ChainDayView{
			TradingDay: day.Record.TradingDay,
			Authority:  role,
			Conclusion: day.Record.Diff.Conclusion,
			DiffReason: day.Record.Diff.Reason,
		}
		if role == RoleCandidate {
			item.Chain = day.Record.Candidate
		} else {
			item.Chain = day.Record.Authority
		}
		if view.ChainID == "" {
			view.ChainID = item.Chain.ChainID
		}
		view.Days = append(view.Days, item)
	}
	return view, nil
}

// SubmitSwitch 提交一条权威切换记录（append-only，**不自动执行**）。
//
// 判据顺序（顺序即优先级，先拒的错更具体）：
//  1. 批准人不得是 `agent:` 身份（agent 只能提出 / 挑战）；
//  2. contracts `Validate`（形状 + `rollback_to == from_freeze_id` +
//     `from != to` + `switch_hash` 复算）；
//  3. 双跑必须存在（404）且 `completed`；
//  4. `from` 必须是 spec 上的当前权威、`to` 必须是本轮候选、`from_freeze_id` 必须
//     是旧链的冻结点；
//  5. 最后一日的结论必须是 `consistent` / `inconsistent_attributed`；
//  6. 该双跑还没有切换记录（一轮双跑只产一次裁决）。
//
// 写完之后**什么都不做**：不迁移状态、不写 promotion 账本、不通知任何人
// （§8.2「禁止：双跑完成事件直接写 switch；容差内不等于批准」）。
func (s *Service) SubmitSwitch(ctx context.Context, sw AuthoritySwitch) (AuthoritySwitch, bool, error) {
	if s.store == nil {
		return AuthoritySwitch{}, false, fmt.Errorf("%w: dualrun store is required", ErrInvalidRequest)
	}
	if strings.HasPrefix(strings.TrimSpace(sw.Approver), "agent:") {
		return AuthoritySwitch{}, false, fmt.Errorf("%w: approver=%q 是 agent 身份",
			ErrAgentCannotApprove, sw.Approver)
	}
	if err := sw.Validate(); err != nil {
		return AuthoritySwitch{}, false, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	row, err := s.store.GetSpec(ctx, sw.DualRunID)
	if err != nil {
		return AuthoritySwitch{}, false, err
	}
	if row.State != StateCompleted {
		return AuthoritySwitch{}, false, fmt.Errorf("%w: dual run %s 当前态是 %s（切换依据必须是 completed 的双跑）",
			ErrDualRunNotCompleted, sw.DualRunID, row.State)
	}
	if sw.FromDefinitionHash != row.Spec.AuthorityDefinitionHash ||
		sw.ToDefinitionHash != row.Spec.CandidateDefinitionHash ||
		sw.FromFreezeID != row.Spec.AuthorityFreezeID {
		return AuthoritySwitch{}, false, fmt.Errorf(
			"%w: 切换 %s→%s（旧冻结 %s）与 spec 的当前权威 %s→候选 %s（旧冻结 %s）不一致",
			ErrAuthorityMismatch,
			sw.FromDefinitionHash, sw.ToDefinitionHash, sw.FromFreezeID,
			row.Spec.AuthorityDefinitionHash, row.Spec.CandidateDefinitionHash, row.Spec.AuthorityFreezeID)
	}
	days, err := s.store.ListDays(ctx, sw.DualRunID)
	if err != nil {
		return AuthoritySwitch{}, false, err
	}
	if len(days) == 0 {
		return AuthoritySwitch{}, false, fmt.Errorf("%w: dual run %s 没有日账（completed 的双跑不可能没有日账，行可能被外部改过）",
			ErrConclusionNotAdmissible, sw.DualRunID)
	}
	last := days[len(days)-1].Record
	switch last.Diff.Conclusion {
	case ConclusionConsistent, ConclusionInconsistentAttributed:
	default:
		return AuthoritySwitch{}, false, fmt.Errorf(
			"%w: 最后一日 %s 的结论是 %s（只有 consistent / inconsistent_attributed 可进入切换）",
			ErrConclusionNotAdmissible, last.TradingDay, last.Diff.Conclusion)
	}
	existing, err := s.store.ListSwitches(ctx, sw.DualRunID)
	if err != nil {
		return AuthoritySwitch{}, false, err
	}
	for _, prev := range existing {
		if prev.SwitchID != sw.SwitchID {
			return AuthoritySwitch{}, false, fmt.Errorf("%w: dual run %s 已有切换记录 %s",
				ErrSwitchAlreadyRecorded, sw.DualRunID, prev.SwitchID)
		}
	}
	created, err := s.store.SaveSwitch(ctx, sw)
	if err != nil {
		return AuthoritySwitch{}, false, err
	}
	return sw, created, nil
}
