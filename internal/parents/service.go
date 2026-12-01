// Package parents 是父计划（batch / walkforward）的提交与汇总入口（裁-13，X5b）。
//
// 它只做四件事：
//   - 提交：把父请求交给 `internal/plan` 展开成完整子 run 计划，算出
//     `plan_canonical` / `plan_hash`，写一条 `run.parent_jobs`；
//   - 入队：把展开后的子 run 逐条写进 `run.backtest_jobs`，填 `parent_job_id`
//     （这一列的唯一写入方），幂等键由父记录 id + 计划序号派生；
//   - 汇总：把子 run 的 K9 结论交给 `internal/plan` 的三值汇总，写回计数与父状态；
//   - 拒绝：kind 不符、计数不自洽、漏报子 run —— 全部 fail-loud。
//
// 不做的：不执行 run（引擎在 core）、不存结果内容（只存汇总 JSON 与指针）。
package parents

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/ruoxizhnya/tellurion-contracts/domain"
	"github.com/ruoxizhnya/tellurion-contracts/run"

	"tellurion-orchestration/internal/corelock"
	"tellurion-orchestration/internal/plan"
	"tellurion-orchestration/internal/queue"
)

// Options 是 service 的可注入项（零值即可用）。
type Options struct {
	// Now 返回当前时间（默认 time.Now）。所有时间戳统一取 UTC。
	Now func() time.Time
	// Reuse 是网格结果复用的查询门（I-V24.P6）；nil = 不复用，全部重算。
	Reuse queue.ReuseIndex
	// Evidence 是证据门。装配了 Reuse 就必须同时装配它：命中与冲突都要落证，
	// 没有证据门就没有「同值」可言（构造函数直接拒绝半装配）。
	Evidence queue.EvidenceStore
	// WindowLock 是测试窗锁的签发门（V-27.P3）：walk-forward 父作业在入队前必须
	// 拿到 core 签发的窗锁。nil = 未装配 ⇒ walk-forward 提交 fail-closed
	// （`ErrWindowLockUnavailable`），批量不受影响。
	//
	// 为什么要强制：没有锁的滚动前向报告不能当样本外证据。允许「没装就跳过签发」，
	// 等于允许一条静默产出不可采信证据的路径 —— 那正是这轮要堵的缺口。
	WindowLock WindowLockSigner
}

// WindowLockSigner 是 core 算法面端点（`POST /api/walkforward/window-lock`）的接口。
//
// 只收「签发或复判成功」的回执；失败由实现返回 error，service 不吞、不降级。
// 生产实现是 `internal/corelock.Client`，测试用桩。
type WindowLockSigner interface {
	Sign(ctx context.Context, req run.WindowLockRequest) (run.WindowLockResponse, error)
}

// 窗锁相关的三类失败：装配缺失、签发方不可用/回执不可采信、以及「签发方切窗与
// 本地不一致」。
//
// 最后一类是**版本/口径漂移**信号，不是调用方请求问题：core 与编排对同一份日历切出
// 不同的折，说明两侧切窗实现已经分叉，继续跑只会产出锁不覆盖的结果。
//
// ErrWindowLockRejected 是 core 明确拒绝这份计划（4xx）：那是调用方的参数语义问题
// （例如 purge 吃掉训练窗），必须按 4xx 透传给调用方，不能折成 internal 500。
var (
	ErrWindowLockUnavailable = errors.New("parents: window lock is unavailable (signer not configured, issuer unreachable, or the reply is not a usable credential)")
	ErrWindowLockRejected    = errors.New("parents: core rejected the walk-forward window-lock request")
	ErrWindowLockMismatch    = errors.New("parents: core-issued window lock does not cover the locally split windows")
)

// Service 是父计划的提交 / 汇总入口。
type Service struct {
	store    queue.ParentStore
	jobs     queue.JobQueue
	reuse    queue.ReuseIndex
	evidence queue.EvidenceStore
	lock     WindowLockSigner
	now      func() time.Time
}

// New 构造 service。store / jobs 任一为 nil 直接 panic：每次调用都会 nil deref，
// 但装配期就能发现的错误不该拖到第一次提交；返回一个可用但会 fail 的 service
// 没有意义，所以直接要求非 nil。
//
// Reuse 与 Evidence 成对：只给复用不给证据，命中就成了一段无主结论。
func New(store queue.ParentStore, jobs queue.JobQueue, opts ...Options) *Service {
	if store == nil {
		panic("parents: ParentStore is required")
	}
	if jobs == nil {
		panic("parents: JobQueue is required")
	}
	var o Options
	if len(opts) > 0 {
		o = opts[0]
	}
	if o.Reuse != nil && o.Evidence == nil {
		panic("parents: Reuse requires Evidence (cache hits and conflicts must be recorded)")
	}
	now := o.Now
	if now == nil {
		now = time.Now
	}
	return &Service{store: store, jobs: jobs, reuse: o.Reuse, evidence: o.Evidence, lock: o.WindowLock, now: now}
}

// SubmitBatch 展开网格 → 写父记录 → 逐条入队子 run。返回 (parent, created, err)：
// 同幂等键同 plan_hash → 原行 + created=false；同键不同计划 → ErrIdempotencyConflict。
// 子 run 入队失败时父行保留，重放同一请求可幂等补齐（见 enqueueChildren）。
func (s *Service) SubmitBatch(ctx context.Context, idempotencyKey string, req plan.BatchRequest) (*queue.ParentRecord, bool, error) {
	pp, err := plan.BuildBatchPlan(req)
	if err != nil {
		return nil, false, err
	}
	parent, created, _, err := s.submit(ctx, idempotencyKey, pp, nil)
	return parent, created, err
}

// SubmitWalkForward 切窗口 → **取 core 签发的窗锁** → 写父记录 → 逐条入队子 run
// （每窗 train / test 两条）。
//
// days 是交易日历，由调用方提供（core QT-67 的只读端点可作来源）；本仓不自己
// 造日历，也不直连 `market.*`。
//
// 锁与判据落在**父记录里**（`test_window_lock` / `oos_status` / `oos_valid`），
// 与父行同一条 INSERT —— 不只在提交回执里活一次：异步路径跑完之后，读的人要能
// 事后问「这份报告锁没锁、锁的是哪组折」，而一次 HTTP 响应不是可复核的证据。
//
// 顺序是刻意的：**先签发、再落库入队**。反过来的话，签发失败会留下一个「父行与
// 子 run 都在、却没有任何锁覆盖它们」的父作业，读的人只能看到 running，跑完才发现
// 证据不可采信。签发是纯函数，重放同一份父作业会得到同一把锁（digest 逐字节一致），
// 所以幂等重放也会重新签发一次，结果不变。
func (s *Service) SubmitWalkForward(ctx context.Context, idempotencyKey string, base json.RawMessage, cfg plan.WindowConfig, days []time.Time) (*queue.ParentRecord, bool, error) {
	// 先把「未提供」的默认值解析成生效值，再用**同一份** cfg 做计划、切窗与
	// 签发：`min_train_days` 省略时是 0，签发端点对显式 0 按 AD-5 拒收；
	// 若只把 0 交给签发方、自己用 Normalize 后的值切窗，父作业会在提交这一步
	// 被 core 400 挡住（锁要盖的必须是即将执行的那组参数）。
	normalized, err := cfg.Normalize()
	if err != nil {
		return nil, false, err
	}
	cfg = normalized

	pp, err := plan.BuildWalkForwardPlan(base, cfg, days)
	if err != nil {
		return nil, false, err
	}
	// 与 pp 用同一份输入再切一次，专门用来与签发方对账（不重新解析请求、
	// 不另算一遍默认值）：两次不一致就是 plan 包自己漂了，那也该在这里炸出来。
	windows, err := plan.SplitWindows(days, cfg)
	if err != nil {
		return nil, false, err
	}
	lock, err := s.lockWindows(ctx, cfg, windows, days)
	if err != nil {
		return nil, false, err
	}
	parent, created, _, err := s.submit(ctx, idempotencyKey, pp, &lock)
	return parent, created, err
}

// lockWindows 调签发方拿锁，并**逐折对照本地切出来的窗口**。
//
// 对账为什么不可省：core 与我们各有一份切窗实现（它 `buildWindowsWithGap`、
// 我们 `SplitWindows`）。两份实现今天同口径，但没有任何机制保证永远同口径；
// 只要有一天分叉，「锁覆盖 A 折、我们跑了 B 折」就会静默成立 —— 报告上的
// `locked` 印章与真相无关。对账把它变成一次响亮的失败。
//
// 发给签发方的是**解析后的生效值**（不是原始 `*int`）：锁要盖的正是即将执行的
// 那组参数，nil 与显式默认值在切窗上等价、指纹也应等价。
func (s *Service) lockWindows(ctx context.Context, cfg plan.WindowConfig, windows []plan.Window, days []time.Time) (run.OOSLock, error) {
	if s.lock == nil {
		return run.OOSLock{}, ErrWindowLockUnavailable
	}
	trainDays, testDays, stepDays, minTrainDays := cfg.TrainDays, cfg.TestDays, cfg.StepDays, cfg.MinTrainDays
	req := run.WindowLockRequest{
		TradingDays: formatDays(days),
		WalkForwardParams: domain.WalkForwardParams{
			TrainDays:    &trainDays,
			TestDays:     &testDays,
			StepDays:     &stepDays,
			MinTrainDays: &minTrainDays,
		},
		PurgeEmbargo: &run.PurgeEmbargoSpec{PurgeDays: cfg.PurgeDays, EmbargoDays: cfg.EmbargoDays},
	}
	resp, err := s.lock.Sign(ctx, req)
	if err != nil {
		// core 的 4xx 是「这份计划它不收」：按调用方可修的请求错误透传。
		// 其余（连不上、5xx、回执解不开）是签发不可用，按依赖不可用处理；
		// 两者都不该退化成 internal 500 —— 那让排查者分不清是谁的错。
		if errors.Is(err, corelock.ErrRejected) {
			return run.OOSLock{}, fmt.Errorf("%w: %v", ErrWindowLockRejected, err)
		}
		return run.OOSLock{}, fmt.Errorf("%w: %v", ErrWindowLockUnavailable, err)
	}
	if err := coversWindows(resp.TestWindowLock, windows); err != nil {
		return run.OOSLock{}, fmt.Errorf("%w: %v", ErrWindowLockMismatch, err)
	}
	return resp.TestWindowLock, nil
}

// coversWindows 判断签发回来的折是否与本地窗口逐折一致（折号、四个边界日期）。
func coversWindows(lock run.OOSLock, windows []plan.Window) error {
	if len(lock.Folds) != len(windows) {
		return fmt.Errorf("signed %d folds, locally split %d windows", len(lock.Folds), len(windows))
	}
	for i, w := range windows {
		got := lock.Folds[i]
		want := run.LockedFold{
			Fold:       w.Index,
			TrainStart: w.TrainStart.Format(plan.DateLayout),
			TrainEnd:   w.TrainEnd.Format(plan.DateLayout),
			TestStart:  w.TestStart.Format(plan.DateLayout),
			TestEnd:    w.TestEnd.Format(plan.DateLayout),
		}
		if got != want {
			return fmt.Errorf("fold %d: signed %+v, locally %+v", i+1, got, want)
		}
	}
	return nil
}

// formatDays 把日历转成 wire 形状（`YYYY-MM-DD`，与 `plan.DateLayout` 同形）。
func formatDays(days []time.Time) []string {
	out := make([]string, len(days))
	for i, d := range days {
		out[i] = d.Format(plan.DateLayout)
	}
	return out
}

func (s *Service) submit(ctx context.Context, idempotencyKey string, pp plan.ParentPlan, lock *run.OOSLock) (*queue.ParentRecord, bool, map[int]*queue.RunRecord, error) {
	canonical, err := pp.Canonical()
	if err != nil {
		return nil, false, nil, err
	}
	hash, err := pp.Hash()
	if err != nil {
		return nil, false, nil, err
	}
	counts := pp.PendingCounts()
	status, err := plan.ResolveStatus(counts)
	if err != nil {
		return nil, false, nil, err
	}
	rec := &queue.ParentRecord{
		IdempotencyKey: idempotencyKey,
		Kind:           pp.Kind,
		PlanCanonical:  string(canonical),
		PlanHash:       hash,
		Status:         status,
		Total:          counts.Total,
	}
	if lock != nil {
		// 锁与判据**与父行同一条 INSERT** 落库（不是提交后补写）：补写会在两步之间
		// 留下「父作业已存在、却没有任何锁覆盖它」的窗口，而那正是读的人会撞上的
		// 那一刻。判据由签发方写入，这里只搬运。
		raw, err := json.Marshal(*lock)
		if err != nil {
			return nil, false, nil, fmt.Errorf("parents: encode test window lock: %w", err)
		}
		rec.TestWindowLock = raw
		rec.OOSStatus = queue.ParentOOSLocked
		rec.OOSValid = true
	}
	parent, created, err := s.store.EnqueueParent(ctx, rec)
	if err != nil {
		return nil, false, nil, err
	}
	if parent.ID == "" {
		// 空 id 会让 `parent_job_id` 与派生幂等键同时失去身份（不同计划会撞成
		// `parent::1`）。这是 store 违约，不是调用方请求问题——按内部错误报。
		return nil, false, nil, fmt.Errorf("parents: ParentStore returned a parent without an id")
	}
	// 父行先落、再入队子 run：`parent_job_id` 的 FK 要求父行存在。两步不在一个
	// 事务里（两张表、两个 store），失败时父行保留、子 run 可能只入了一部分——
	// 恢复口径是「重放同一请求」：父行按 plan_hash 返回原行，子 run 按派生键
	// 逐条幂等补齐（见 enqueueChildren）。
	children, err := s.enqueueChildren(ctx, parent, pp)
	if err != nil {
		return nil, false, nil, err
	}
	return parent, created, children, nil
}

// ChildIdempotencyKey 是子 run 幂等键的派生规则（stable；改规则 = MAJOR，
// 见 docs/ARCHITECTURE.md §9.6）。
//
// 形状：`parent:<parent_job_id>:<child_index>`。父 id 是计划身份（plan_hash）
// 在库里的行 id——同一份计划（即使换幂等键提交）拿到同一个父 id，因此重放
// 派生出同一批键；不同计划必然不同父 id，不会串键。`parent:` 是保留前缀：
// 调用方自己的幂等键不应使用它，否则可能与某个子 run 撞键。
func ChildIdempotencyKey(parentID string, childIndex int) string {
	return "parent:" + parentID + ":" + strconv.Itoa(childIndex)
}

// enqueueChildren 把展开后的子 run 逐条入队（`parent_job_id` 的写入方），返回
// 计划序号 → 行的映射（网格复用要按序号找子 run，顺序由计划决定，不靠猜）。
//
// 幂等：键由父记录 id + 计划序号派生（ChildIdempotencyKey）。同一份计划重放
// （哪怕换了幂等键）都落回同一批子 run；因此「父行已写、子 run 没入完」可以
// 靠重放同一请求补齐，不需要跨两张表的事务。
//
// 顺序：子 run 的 created_at 按计划序号递增 1µs（PG 的时间精度是微秒）。
// 这不是装饰：ListChildren 的排序键是 created_at → id，同一提交内的行若时间
// 戳相同，顺序会退化成 id 的字典序，与计划的子 run 顺序不一致。
func (s *Service) enqueueChildren(ctx context.Context, parent *queue.ParentRecord, pp plan.ParentPlan) (map[int]*queue.RunRecord, error) {
	base := s.now().UTC()
	out := make(map[int]*queue.RunRecord, len(pp.Children))
	for i, child := range pp.Children {
		rec := &queue.RunRecord{
			IdempotencyKey: ChildIdempotencyKey(parent.ID, child.Index),
			ParentJobID:    parent.ID,
			RequestJSON:    child.Request,
			CreatedAt:      base.Add(time.Duration(i) * time.Microsecond),
		}
		job, _, err := s.jobs.Enqueue(ctx, rec)
		if err != nil {
			return nil, fmt.Errorf("parents: enqueue child %d/%d of parent %s: %w",
				child.Index, len(pp.Children), parent.ID, err)
		}
		out[child.Index] = job
	}
	return out, nil
}

// SubmitGrid 提交一次**预算受限的网格搜索**（I-V24.P6）。
//
// 与 SubmitBatch 的差别只有两件：预算硬闸（超了整单不排）与结果复用（命中既有
// 结论的子 run 入队后立刻按结论收尾，并落一条证据）。计划身份仍由整张网格决定，
// 所以同一请求重放拿回同一个父记录、同一批子 run。
//
// 装配前置：复用 / 冲突一旦出现，队列必须支持 `CacheCompleter`、证据门必须装配
// ——都在入队**之前**校验。否则会留下「父行与子 run 都落了，却收不了尾」的半截
// 状态，子 run 真去跑一遍，预算与复用同时失守。
func (s *Service) SubmitGrid(ctx context.Context, idempotencyKey string, req plan.GridPlanRequest) (*queue.ParentRecord, plan.BudgetReport, bool, error) {
	grid, err := plan.PlanGrid(ctx, req, s.reuse)
	if err != nil {
		return nil, budgetReportOf(err), false, err
	}
	if len(grid.Reused) > 0 || len(grid.Conflicts) > 0 {
		if _, ok := s.jobs.(queue.CacheCompleter); !ok {
			return nil, grid.Report, false,
				fmt.Errorf("parents: JobQueue %T cannot complete cached runs (queue.CacheCompleter)", s.jobs)
		}
	}

	parent, created, children, err := s.submit(ctx, idempotencyKey, grid.Plan, nil)
	if err != nil {
		return nil, grid.Report, false, err
	}
	if err := s.applyReuse(ctx, children, grid); err != nil {
		return nil, grid.Report, false, err
	}
	if len(grid.Reused) > 0 {
		// 复用把子 run 直接推到 completed：父汇总要跟着动，否则父记录会停在
		// 「全部 pending」直到有人来 SyncSummary（读的人会以为一个都没跑完）。
		if _, err := s.SyncSummary(ctx, parent.ID); err != nil {
			return nil, grid.Report, false, err
		}
	}
	return parent, grid.Report, created, nil
}

// budgetReportOf 从超预算错误里取回判决（其余错误返回零值）。
func budgetReportOf(err error) plan.BudgetReport {
	var exceeded *plan.BudgetExceededError
	if errors.As(err, &exceeded) {
		return exceeded.Report
	}
	return plan.BudgetReport{}
}

// applyReuse 把复用结论落到队列与证据账本。
//
//   - 命中：`CompleteFromCache` 把子 run 按既有结果收尾；只有真的发生了迁移
//     （applied=true）才写 `kind=reuse` 证据——重放时不再重复留痕；
//   - 冲突：**不复用**（子 run 照常重算），但把全部来源与指纹写成
//     `kind=reuse_conflict` 证据（这是事后定位不确定性的唯一凭据）。
func (s *Service) applyReuse(ctx context.Context, children map[int]*queue.RunRecord, grid plan.GridPlan) error {
	completer, _ := s.jobs.(queue.CacheCompleter)
	for _, reused := range grid.Reused {
		row, ok := children[reused.Child.Index]
		if !ok || row == nil {
			return fmt.Errorf("parents: reused child %d has no queued run", reused.Child.Index)
		}
		applied, err := completer.CompleteFromCache(ctx, row.ID, reused.Evidence)
		if err != nil {
			return fmt.Errorf("parents: complete child %d from cache: %w", reused.Child.Index, err)
		}
		if !applied {
			continue
		}
		if err := s.ensureEvidence(ctx, row.ID, queue.EvidenceKindReuse, plan.ReuseEvidencePayload(reused.Evidence)); err != nil {
			return err
		}
	}
	for _, conflict := range grid.Conflicts {
		row, ok := children[conflict.Child.Index]
		if !ok || row == nil {
			return fmt.Errorf("parents: conflicted child %d has no queued run", conflict.Child.Index)
		}
		if err := s.ensureEvidence(ctx, row.ID, queue.EvidenceKindReuseConflict, plan.ReuseConflictPayload(conflict.Conflict)); err != nil {
			return err
		}
	}
	return nil
}

// ensureEvidence 追加一条证据；同一 run 上已有**同 kind 同 canonical 载荷**的行时
// 跳过（幂等重放不该把同一份留痕写两遍）。
func (s *Service) ensureEvidence(ctx context.Context, runID string, kind queue.EvidenceKind, payload json.RawMessage) error {
	canonical, err := queue.Canonicalize(payload)
	if err != nil {
		return fmt.Errorf("parents: canonicalize %s evidence for run %s: %w", kind, runID, err)
	}
	existing, err := s.evidence.ListEvidence(ctx, runID)
	if err != nil {
		return fmt.Errorf("parents: list evidence for run %s: %w", runID, err)
	}
	for _, row := range existing {
		if row.Kind == kind && bytes.Equal(row.Payload, canonical) {
			return nil
		}
	}
	if _, err := s.evidence.SaveEvidence(ctx, &queue.EvidenceRecord{Kind: kind, RunID: runID, Payload: canonical}); err != nil {
		return fmt.Errorf("parents: save %s evidence for run %s: %w", kind, runID, err)
	}
	return nil
}

// Get 读一条父记录（GET /api/runs/parents/{id} 用）。未知 id →
// queue.ErrParentNotFound；父状态与三值计数是已落库的值，不在读路径重算
// （重算会让「还没汇总」看起来像「已经汇总成另一种状态」）。
func (s *Service) Get(ctx context.Context, parentID string) (*queue.ParentRecord, error) {
	return s.store.GetParent(ctx, parentID)
}

// SetReport 记录父作业产出报告的指针与内容指纹（V-27.P3 读面）。
//
// 本仓**不存指标内容**：逐窗 / 汇总指标的唯一实现在 core（读面端点
// `POST /api/walkforward/metrics` 复用同一对函数），这里只记「哪一份、指纹多少」。
// 存内容就是第二份口径，而两份口径迟早会给出两个 overfit_score。
//
// 校验与「不覆盖」都在 store 层（queue.ValidateReportPointer / ErrReportConflict），
// 本方法只做一层早失败：指针与指纹必须同时给。
func (s *Service) SetReport(ctx context.Context, parentID, ref, hash string) (*queue.ParentRecord, error) {
	if err := queue.ValidateReportPointer(ref, hash); err != nil {
		return nil, err
	}
	if ref == "" {
		return nil, fmt.Errorf("%w: report_ref and report_hash are required", queue.ErrInvalidInput)
	}
	return s.store.SetParentReport(ctx, parentID, ref, hash)
}

// ApplyBatchSummary 把批量子 run 的结论汇总并写回父记录。
//
// 调用方必须为**每个**子 run 交一条 outcome（未回报的用空 ResultStatus）；
// 少交一条即拒绝（plan.AggregateBatch 的判据）——漏报不得被当成全部完成。
func (s *Service) ApplyBatchSummary(ctx context.Context, parentID string, outcomes []plan.TaskOutcome) (*queue.ParentRecord, error) {
	parent, err := s.load(ctx, parentID, queue.ParentBatch)
	if err != nil {
		return nil, err
	}
	summary, err := plan.AggregateBatch(outcomes, parent.Total)
	if err != nil {
		return nil, err
	}
	detail, err := json.Marshal(summary)
	if err != nil {
		return nil, fmt.Errorf("parents: marshal batch summary: %w", err)
	}
	return s.store.SaveParentSummary(ctx, parentID, s.summaryOf(summary.Counts, summary.Status, detail))
}

// ApplyWalkForwardSummary 把逐段结论汇总成逐窗结论并写回父记录。
func (s *Service) ApplyWalkForwardSummary(ctx context.Context, parentID string, legs []plan.LegOutcome) (*queue.ParentRecord, error) {
	parent, err := s.load(ctx, parentID, queue.ParentWalkForward)
	if err != nil {
		return nil, err
	}
	summary, err := plan.AggregateWalkForward(legs, parent.Total)
	if err != nil {
		return nil, err
	}
	detail, err := json.Marshal(summary)
	if err != nil {
		return nil, fmt.Errorf("parents: marshal walkforward summary: %w", err)
	}
	return s.store.SaveParentSummary(ctx, parentID, s.summaryOf(summary.Counts, summary.Status, detail))
}

func (s *Service) load(ctx context.Context, parentID string, want queue.ParentKind) (*queue.ParentRecord, error) {
	parent, err := s.store.GetParent(ctx, parentID)
	if err != nil {
		return nil, err
	}
	if parent.Kind != want {
		return nil, fmt.Errorf("%w: parent %s is %q, want %q", queue.ErrInvalidInput, parentID, parent.Kind, want)
	}
	return parent, nil
}

// SyncSummary 从**已入队**的子 run 重算父汇总并写回（worker 上报结论后由
// HTTP 层调用，X5b 的「真实写回」）。
//
// 与 ApplyBatchSummary 的区别：后者要调用方逐条交结论；这里直接读子 run 的
// 两轴（生命周期 + K9），因为 worker 已经通过 JobQueue 把结论写进了
// `run.backtest_jobs`。**不解析结果内容**，Score 一律为空（排名不在这里猜）。
//
// 三条判据：
//   - 子 run 必须齐全：少一条即拒绝（漏报不得被当成已完成）；
//   - `cancelled` 是终态但不是 K9 结论：按 failed 计入父汇总（否则父记录会
//     永远停在 running——子 run 不会再上报第二次）。不新增第四态；
//   - 已终态且计数 / 明细未变的父记录不重写：重复上报同一条子 run 不得刷新
//     `completed_at`。
func (s *Service) SyncSummary(ctx context.Context, parentID string) (*queue.ParentRecord, error) {
	parent, err := s.store.GetParent(ctx, parentID)
	if err != nil {
		return nil, err
	}
	lister, ok := s.jobs.(queue.ParentChildLister)
	if !ok {
		return nil, fmt.Errorf("parents: JobQueue %T cannot list children (ParentChildLister)", s.jobs)
	}
	rows, err := lister.ListChildren(ctx, parentID)
	if err != nil {
		return nil, err
	}

	var (
		counts plan.Counts
		status plan.ParentStatus
		detail []byte
	)
	switch parent.Kind {
	case queue.ParentBatch:
		outcomes, err := batchOutcomes(parent, rows)
		if err != nil {
			return nil, err
		}
		summary, err := plan.AggregateBatch(outcomes, parent.Total)
		if err != nil {
			return nil, err
		}
		counts, status = summary.Counts, summary.Status
		detail, err = json.Marshal(summary)
		if err != nil {
			return nil, fmt.Errorf("parents: marshal batch summary: %w", err)
		}
	case queue.ParentWalkForward:
		legs, err := walkForwardLegs(parent, rows)
		if err != nil {
			return nil, err
		}
		summary, err := plan.AggregateWalkForward(legs, parent.Total)
		if err != nil {
			return nil, err
		}
		counts, status = summary.Counts, summary.Status
		detail, err = json.Marshal(summary)
		if err != nil {
			return nil, fmt.Errorf("parents: marshal walkforward summary: %w", err)
		}
	default:
		return nil, fmt.Errorf("%w: parent %s has unknown kind %q", queue.ErrInvalidInput, parentID, parent.Kind)
	}

	if parent.Terminal() && parent.Status == status &&
		parent.Completed == counts.Completed && parent.Invalid == counts.Invalid &&
		parent.Failed == counts.Failed && len(parent.SummaryJSON) > 0 {
		return parent, nil
	}
	return s.store.SaveParentSummary(ctx, parentID, s.summaryOf(counts, status, detail))
}

func batchOutcomes(parent *queue.ParentRecord, rows []*queue.RunRecord) ([]plan.TaskOutcome, error) {
	if len(rows) != parent.Total {
		return nil, fmt.Errorf("parents: parent %s has %d queued children for %d planned tasks",
			parent.ID, len(rows), parent.Total)
	}
	out := make([]plan.TaskOutcome, len(rows))
	for i, row := range rows {
		out[i] = taskOutcomeOf(row)
	}
	return out, nil
}

// parentPlanShape 只解析 plan_canonical 里「子 run 顺序 → 窗口 / 段」的映射。
// 它是父计划身份的一部分（提交时已冻结），不是第二份真相。
type parentPlanShape struct {
	Children []struct {
		Kind   string `json:"kind"`
		Index  int    `json:"index"`
		Window *struct {
			Index int `json:"index"`
		} `json:"window"`
	} `json:"children"`
}

func walkForwardLegs(parent *queue.ParentRecord, rows []*queue.RunRecord) ([]plan.LegOutcome, error) {
	var shape parentPlanShape
	if err := json.Unmarshal([]byte(parent.PlanCanonical), &shape); err != nil {
		return nil, fmt.Errorf("parents: parent %s plan_canonical is not decodable: %w", parent.ID, err)
	}
	if len(shape.Children) != parent.Total*2 {
		return nil, fmt.Errorf("parents: parent %s plan has %d children for %d windows",
			parent.ID, len(shape.Children), parent.Total)
	}
	if len(rows) != len(shape.Children) {
		return nil, fmt.Errorf("parents: parent %s has %d queued children for %d planned legs",
			parent.ID, len(rows), len(shape.Children))
	}
	legs := make([]plan.LegOutcome, len(rows))
	for i, row := range rows {
		child := shape.Children[i]
		if child.Index != i+1 {
			return nil, fmt.Errorf("parents: parent %s child %d has plan index %d (order mismatch)",
				parent.ID, i+1, child.Index)
		}
		if child.Window == nil || child.Window.Index < 1 {
			return nil, fmt.Errorf("parents: parent %s child %d has no window", parent.ID, i+1)
		}
		kind := plan.LegKind(child.Kind)
		if kind != plan.LegTrain && kind != plan.LegTest {
			return nil, fmt.Errorf("parents: parent %s child %d has unknown leg %q", parent.ID, i+1, child.Kind)
		}
		outcome := taskOutcomeOf(row)
		legs[i] = plan.LegOutcome{
			Window:       child.Window.Index,
			Kind:         kind,
			RunID:        outcome.RunID,
			ResultStatus: outcome.ResultStatus,
			Error:        outcome.Error,
			DurationMs:   outcome.DurationMs,
		}
	}
	return legs, nil
}

// taskOutcomeOf 把一行子 run 折成汇总输入。
//
// 两轴不合并：ResultStatus 只在有 K9 结论时才有值。`cancelled` / 无结论的
// `failed` 都是终态，按 failed 计入（否则父汇总永远等一个不会来的回报）。
func taskOutcomeOf(row *queue.RunRecord) plan.TaskOutcome {
	status := row.ResultStatus
	errMsg := row.ErrorMessage
	if status == "" {
		switch row.Status {
		case queue.RunCancelled:
			status = queue.ResultFailed
			if errMsg == "" {
				errMsg = "cancelled"
			}
		case queue.RunFailed:
			status = queue.ResultFailed
		}
	}
	var ms int64
	if !row.StartedAt.IsZero() && row.CompletedAt.After(row.StartedAt) {
		ms = row.CompletedAt.Sub(row.StartedAt).Milliseconds()
	}
	return plan.TaskOutcome{
		RunID:        row.ID,
		ResultStatus: status,
		Error:        errMsg,
		DurationMs:   ms,
	}
}

// summaryOf 把 plan.Counts / ParentStatus 映射成落库形状（唯一映射点）。
func (s *Service) summaryOf(counts plan.Counts, status plan.ParentStatus, detail json.RawMessage) queue.ParentSummary {
	out := queue.ParentSummary{
		Status:      status,
		Total:       counts.Total,
		Completed:   counts.Completed,
		Invalid:     counts.Invalid,
		Failed:      counts.Failed,
		SummaryJSON: detail,
	}
	if status != plan.ParentRunning {
		out.CompletedAt = s.now().UTC()
	}
	return out
}
