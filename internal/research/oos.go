package research

// V3 M0-01 C3 · OOS 证据的**生产者**（真实 replay 的回写腿）。
//
// 此前 `kind=oos` 只有写入口（`POST /api/runs/jobs/{id}/oos-evidence`，调用方自报），
// 没有任何生产者——ADR-0007 登记的缺口就是它。本文件补上生产者，纪律三条：
//
//  1. **不复制切窗**：折边界一律取父记录上 core 签发的 `test_window_lock`
//     （`run.parent_jobs.test_window_lock`），子 run 只按日期对号入座；
//  2. **不重算指标**：逐窗四指标从 core 的 `GET /api/backtest/{id}/report` 读，
//     `overall_pass` 从 core 的 `POST /api/walkforward/metrics` 读（设计 §6.1 / §8）；
//  3. **不伪造身份**：`candidate_run_id` 必须是承载证据的那条真实子 run，
//     `candidate_version_hash` 取该 run 的 `run.run_artifacts.version_hash`，
//     缺了就拒绝入账（不拿空串或别人的 hash 顶替）。
//
// 锚定在**第一折样本外子 run**（确定性、且它确实在样本外区间里跑过）。
// 报告坐标 `core://walkforward/metrics/<parent_job_id>` 指向父级聚合报告，
// 指纹是 core 响应**原字节**的 sha256 —— 坐标说「在哪」，hash 说「是哪一份」。

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/ruoxizhnya/tellurion-contracts/evidence"
	ctrrun "github.com/ruoxizhnya/tellurion-contracts/run"

	"tellurion-orchestration/internal/queue"
)

// 生产者侧的哨兵错误（HTTP 层折状态码见 docs/api-schema.md §2）。
var (
	// ErrOOSProducerUnavailable：未装配生产者（缺 core 基地址等）。
	ErrOOSProducerUnavailable = errors.New("research: oos evidence producer is not configured")
	// ErrWindowLockIncomplete：父记录没有锁 / 锁未复判通过 —— 没有隔离带的样本外报告不是结论。
	ErrWindowLockIncomplete = errors.New("research: test window lock is absent or not validated")
	// ErrReplayNotReady：子 run 还没跑完 / 跑失败 / 折与子 run 对不上号。
	ErrReplayNotReady = errors.New("research: walk-forward children are not all completed")
	// ErrVersionHashUnavailable：承载证据的子 run 没有 `run_artifacts.version_hash`。
	ErrVersionHashUnavailable = errors.New("research: candidate version hash is unavailable")
)

// ChildLister 是 `queue.ParentChildLister` 的最小切片（`pgstore.Queue` 已满足）。
type ChildLister interface {
	ListChildren(ctx context.Context, parentID string) ([]*queue.RunRecord, error)
}

// OOSLocator 按父作业定位「承载 OOS 证据的那条 run」。
//
// 结论读取需要它：trial 行**不写** run_id（replay 只知道父作业），而证据必须挂在
// 真实 run 上。定位不到 ⇒ 空串（条目级 absent ⇒ inconclusive）；读失败 ⇒ error
// （依赖故障 ⇒ environment_failed，优先级在证据缺失之前）。
type OOSLocator interface {
	LocateOOSRun(ctx context.Context, parentJobID string) (string, error)
}

// OOSProducer 按父作业**产出**一条 `kind=oos` 证据行（幂等）。
//
// 返回 `(记录, 是否新建, error)`：同载荷重放不追加第二行（`created=false`），
// 载荷变了由账本侧按 `subject_kind/subject_id` 身份漂移拒绝——生产者不负责覆盖。
// 这是 C3 补上的**写侧**：此前只有 `POST /api/runs/jobs/{id}/oos-evidence`
// 这个自报入口，没有任何生产者。
type OOSProducer interface {
	Collect(ctx context.Context, parentJobID string) (*queue.EvidenceRecord, bool, error)
}

// OOSCollector 同时实现 `TradeCountSource` 与 `OOSLocator`，并提供 `Collect`。
type OOSCollector struct {
	parents   ParentLookup
	children  ChildLister
	core      CoreSource
	evidence  queue.EvidenceStore
	artifacts queue.ArtifactStore
}

// 编译期断言：三张脸少一张就是装配期红。
var (
	_ TradeCountSource = (*OOSCollector)(nil)
	_ OOSLocator       = (*OOSCollector)(nil)
	_ OOSProducer      = (*OOSCollector)(nil)
)

// NewOOSCollector 构造生产者。任一依赖为 nil 即拒绝（fail-closed，装配期就报）。
func NewOOSCollector(parents ParentLookup, children ChildLister, core CoreSource,
	evid queue.EvidenceStore, artifacts queue.ArtifactStore) (*OOSCollector, error) {
	switch {
	case parents == nil:
		return nil, fmt.Errorf("%w: parent lookup is required", ErrOOSProducerUnavailable)
	case children == nil:
		return nil, fmt.Errorf("%w: child lister is required", ErrOOSProducerUnavailable)
	case core == nil:
		return nil, fmt.Errorf("%w: core source is required", ErrOOSProducerUnavailable)
	case evid == nil:
		return nil, fmt.Errorf("%w: evidence store is required", ErrOOSProducerUnavailable)
	case artifacts == nil:
		return nil, fmt.Errorf("%w: artifact store is required", ErrOOSProducerUnavailable)
	}
	return &OOSCollector{parents: parents, children: children, core: core, evidence: evid, artifacts: artifacts}, nil
}

// foldRuns 是一折对应的两条子 run（训练段 + 样本外段）。
type foldRuns struct {
	Fold  ctrrun.LockedFold
	Train *queue.RunRecord
	Test  *queue.RunRecord
}

// resolveLock 读父记录并解析 core 签发的窗锁（不碰子 run）。
//
// 拆出来是因为两条调用方的错误优先级不同：生产者（Collect）要先判「锁复判过没过」
// 再谈子 run；成交数（TradeCount）遇到锁残缺应判「本次读不到」而不是依赖故障。
func (c *OOSCollector) resolveLock(ctx context.Context, parentJobID string) (*queue.ParentRecord, ctrrun.OOSLock, error) {
	var zero ctrrun.OOSLock
	id := strings.TrimSpace(parentJobID)
	if id == "" {
		return nil, zero, fmt.Errorf("%w: parent_job_id is required", ErrInvalidInput)
	}
	parent, err := c.parents.GetParent(ctx, id)
	if err != nil {
		if errors.Is(err, queue.ErrParentNotFound) {
			return nil, zero, fmt.Errorf("%w: parent %s", ErrNotFound, id)
		}
		return nil, zero, fmt.Errorf("research: read parent %s: %w", id, err)
	}
	if parent == nil {
		return nil, zero, fmt.Errorf("%w: parent %s", ErrNotFound, id)
	}
	if len(bytes.TrimSpace(parent.TestWindowLock)) == 0 {
		return nil, zero, fmt.Errorf("%w: parent %s has no test_window_lock", ErrWindowLockIncomplete, id)
	}
	var lock ctrrun.OOSLock
	if err := json.Unmarshal(parent.TestWindowLock, &lock); err != nil {
		return nil, zero, fmt.Errorf("%w: parent %s lock: %v", ErrWindowLockIncomplete, id, err)
	}
	if len(lock.Folds) == 0 {
		return nil, zero, fmt.Errorf("%w: parent %s lock has no folds", ErrWindowLockIncomplete, id)
	}
	return parent, lock, nil
}

// matchFolds 把锁里的每一折对到子 run 上。
//
// 对号方式是**日期全等**（`start_date|end_date`）：锁是 core 签发的折边界，
// 子 run 的请求体里就是这两个键，既不重签发也不复制切窗算法。
func (c *OOSCollector) matchFolds(ctx context.Context, parentJobID string, lock ctrrun.OOSLock) ([]foldRuns, error) {
	children, err := c.children.ListChildren(ctx, parentJobID)
	if err != nil {
		return nil, fmt.Errorf("research: list children of %s: %w", parentJobID, err)
	}
	index := make(map[string]*queue.RunRecord, len(children))
	for _, child := range children {
		if child == nil {
			continue
		}
		start, end, ok := childWindow(child.RequestJSON)
		if !ok {
			continue
		}
		index[start+"|"+end] = child
	}
	out := make([]foldRuns, 0, len(lock.Folds))
	for _, fold := range lock.Folds {
		train := index[fold.TrainStart+"|"+fold.TrainEnd]
		test := index[fold.TestStart+"|"+fold.TestEnd]
		if train == nil || test == nil {
			return nil, fmt.Errorf("%w: fold %d (%s..%s / %s..%s) has no matching child run",
				ErrReplayNotReady, fold.Fold, fold.TrainStart, fold.TrainEnd, fold.TestStart, fold.TestEnd)
		}
		out = append(out, foldRuns{Fold: fold, Train: train, Test: test})
	}
	return out, nil
}

// childWindow 从子 run 请求体里取 `start_date` / `end_date`（worker 信封的同一对键）。
func childWindow(raw json.RawMessage) (string, string, bool) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return "", "", false
	}
	var wire struct {
		StartDate string `json:"start_date"`
		EndDate   string `json:"end_date"`
	}
	if err := json.Unmarshal(raw, &wire); err != nil {
		return "", "", false
	}
	start, end := strings.TrimSpace(wire.StartDate), strings.TrimSpace(wire.EndDate)
	if start == "" || end == "" {
		return "", "", false
	}
	return start, end, true
}

// TradeCount 实现 TradeCountSource：逐折**样本外**子 run 的 `total_trades` 合计。
//
// 三态纪律（设计 §6.1）：
//   - 依赖故障（父记录读失败 / core 不可达 / core 拒绝）⇒ error（⇒ environment_failed）；
//   - 「本次读不到」一律 `(nil, nil)`（⇒ inconclusive，**不**升级成环境失败）：
//     锁缺或未复判、折与子 run 对不上号、子 run 没跑完、core 还不认识这条 run、
//     `total_trades` 缺键（core 的数值字段带 omitempty，0 与「没报」不可区分）。
//   - 读到明确的 0 ⇒ `(0, nil)`（零成交，结论 inconclusive / no_out_of_sample_trades）。
//
// 为什么锁残缺也返回「读不到」而不是 error：结论侧本来就独立读父记录的
// `oos_status` / `oos_valid` 并映射成 `inconclusive/window_lock_incomplete`；在这里
// 抛错会把「这份证据不能当结论」误报成「环境坏了」，抢占依赖故障的优先级。
func (c *OOSCollector) TradeCount(ctx context.Context, parentJobID string) (*int, error) {
	parent, lock, err := c.resolveLock(ctx, parentJobID)
	if err != nil {
		if errors.Is(err, ErrWindowLockIncomplete) {
			return nil, nil
		}
		return nil, err
	}
	if !lockIsValidated(parent) {
		return nil, nil
	}
	folds, err := c.matchFolds(ctx, parent.ID, lock)
	if err != nil {
		if errors.Is(err, ErrReplayNotReady) {
			return nil, nil
		}
		return nil, err
	}
	total := 0
	for _, f := range folds {
		res, err := c.core.RunResult(ctx, f.Test.ID)
		if err != nil {
			if errors.Is(err, ErrRunNotReady) || errors.Is(err, ErrRunNotFound) {
				return nil, nil
			}
			return nil, err
		}
		if res == nil || !res.Completed() || res.TotalTrades == nil {
			return nil, nil
		}
		total += *res.TotalTrades
	}
	return &total, nil
}

// lockIsValidated 报告父记录的窗锁是否已被签发方复判通过。
func lockIsValidated(parent *queue.ParentRecord) bool {
	return parent != nil &&
		strings.EqualFold(strings.TrimSpace(parent.OOSStatus), queue.ParentOOSLocked) &&
		parent.OOSValid
}

// LocateOOSRun 实现 OOSLocator：按子 run 顺序找第一条带 `kind=oos` 证据的 run。
//
// 找不到返回空串（不是 error）——「这条父作业下还没有 OOS 证据」是条目级 absent，
// 结论应为 inconclusive；账本读失败才是依赖故障。
func (c *OOSCollector) LocateOOSRun(ctx context.Context, parentJobID string) (string, error) {
	id := strings.TrimSpace(parentJobID)
	if id == "" {
		return "", nil
	}
	children, err := c.children.ListChildren(ctx, id)
	if err != nil {
		return "", fmt.Errorf("research: list children of %s: %w", id, err)
	}
	for _, child := range children {
		if child == nil {
			continue
		}
		rows, err := c.evidence.ListEvidence(ctx, child.ID)
		if err != nil {
			return "", fmt.Errorf("research: list evidence of run %s: %w", child.ID, err)
		}
		for _, row := range rows {
			if row != nil && row.Kind == queue.EvidenceKindOOS {
				return child.ID, nil
			}
		}
	}
	return "", nil
}

// Collect 按父作业产出一条 `kind=oos` 证据行（幂等：同载荷不追加第二行）。
func (c *OOSCollector) Collect(ctx context.Context, parentJobID string) (*queue.EvidenceRecord, bool, error) {
	// 锁先判：锁没复判通过的父作业，哪怕子 run 全跑完也不得产出样本外证据
	//（契约侧同样要求 gap ≥ 1）。顺序不能反——否则「锁不合格」会被「子 run 还没跑完」
	// 盖掉，调用方拿到一个 409 却不知道真正的原因是隔离带不成立。
	parent, lock, err := c.resolveLock(ctx, parentJobID)
	if err != nil {
		return nil, false, err
	}
	if !lockIsValidated(parent) {
		return nil, false, fmt.Errorf("%w: parent %s oos_status=%q oos_valid=%t",
			ErrWindowLockIncomplete, parent.ID, parent.OOSStatus, parent.OOSValid)
	}
	folds, err := c.matchFolds(ctx, parent.ID, lock)
	if err != nil {
		return nil, false, err
	}

	windows := make([]CoreWindowMetrics, 0, len(folds))
	for _, f := range folds {
		train, err := c.core.RunResult(ctx, f.Train.ID)
		if err != nil {
			return nil, false, wrapChildRead(f.Fold.Fold, "train", f.Train.ID, err)
		}
		test, err := c.core.RunResult(ctx, f.Test.ID)
		if err != nil {
			return nil, false, wrapChildRead(f.Fold.Fold, "test", f.Test.ID, err)
		}
		if train == nil || test == nil || !train.Completed() || !test.Completed() {
			return nil, false, fmt.Errorf("%w: fold %d is not completed (train=%v test=%v)",
				ErrReplayNotReady, f.Fold.Fold, completedOf(train), completedOf(test))
		}
		if train.SharpeRatio == nil || test.SharpeRatio == nil || test.TotalReturn == nil || test.MaxDrawdown == nil {
			return nil, false, fmt.Errorf("%w: fold %d report lacks one of train_sharpe/test_sharpe/test_return/test_max_drawdown "+
				"（缺键不按 0 兜底：那会静默改写 pass_rate 与 overfit_score）", ErrCoreRejected, f.Fold.Fold)
		}
		windows = append(windows, CoreWindowMetrics{
			TrainSharpe:     train.SharpeRatio,
			TestSharpe:      test.SharpeRatio,
			TestReturn:      test.TotalReturn,
			TestMaxDrawdown: test.MaxDrawdown,
		})
	}

	report, err := c.core.WindowMetrics(ctx, windows)
	if err != nil {
		return nil, false, err
	}

	// 证据主体：按折序取第一条带 version_hash 的**样本外**子 run。
	subject, versionHash, err := c.subjectRun(ctx, folds)
	if err != nil {
		return nil, false, err
	}

	payload := evidence.OOSPayload{
		CandidateRunID:       subject,
		CandidateVersionHash: versionHash,
		Basis:                evidence.BasisOutOfSample,
		ReportRef:            "core://walkforward/metrics/" + parent.ID,
		ReportHash:           hashBytesHex(report.Body),
		Completed:            true,
		Passed:               report.OverallPass,
		Windows:              len(folds),
		// 隔离带与窗口参数一律取**锁档里的生效值**（core 签发、默认值已折进来），
		// 不从协议请求或子 run 请求体反推。
		IsolationGapDays: lock.Gap.Gap(),
		TrainDays:        lock.Params.TrainDays,
		TestDays:         lock.Params.TestDays,
		StepDays:         lock.Params.StepDays,
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, false, fmt.Errorf("%w: encode oos payload: %v", ErrInvalidInput, err)
	}
	saved, created, err := queue.RecordReportEvidence(ctx, c.evidence, subject, queue.EvidenceKindOOS, raw)
	if err != nil {
		return nil, false, err
	}
	return saved, created, nil
}

// subjectRun 选证据主体并取它的策略版本 hash。
//
// 逐折取**样本外**子 run；某条没有 `run_artifacts` 行（`ErrArtifactNotFound`）就换下一折，
// 全部没有 ⇒ ErrVersionHashUnavailable。其它错误（库故障）原样上抛，不吞。
func (c *OOSCollector) subjectRun(ctx context.Context, folds []foldRuns) (string, string, error) {
	for _, f := range folds {
		rec, err := c.artifacts.GetArtifact(ctx, f.Test.ID)
		if err != nil {
			if errors.Is(err, queue.ErrArtifactNotFound) {
				continue
			}
			return "", "", fmt.Errorf("research: read artifact of run %s: %w", f.Test.ID, err)
		}
		if rec == nil || strings.TrimSpace(rec.VersionHash) == "" {
			continue
		}
		return f.Test.ID, strings.TrimSpace(rec.VersionHash), nil
	}
	return "", "", fmt.Errorf("%w: no out-of-sample child run carries run_artifacts.version_hash", ErrVersionHashUnavailable)
}

// wrapChildRead 把 core 读子 run 的错误归一成「这次 replay 还没产出可用结果」。
//
// `ErrRunNotReady` / `ErrRunNotFound` 都意味着「证据现在写不出来」（409）；
// 依赖故障（`ErrCoreUnavailable`）与接线错误（`ErrCoreRejected`）保持原哨兵上抛。
func wrapChildRead(fold int, role, runID string, err error) error {
	switch {
	case errors.Is(err, ErrRunNotReady), errors.Is(err, ErrRunNotFound):
		return fmt.Errorf("%w: fold %d %s run %s: %v", ErrReplayNotReady, fold, role, runID, err)
	default:
		return fmt.Errorf("research: read fold %d %s run %s: %w", fold, role, runID, err)
	}
}

func completedOf(r *CoreRunResult) string {
	if r == nil {
		return "missing"
	}
	return r.Status
}

func hashBytesHex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// EvidenceRuns 返回一个 trial 关联的证据 run 坐标（策略级证据聚合用）。
//
// 设计口径（v3-0-m0 §4.1）：`trial.run_id` 可空——replay 在提交时只知道父作业，
// 子 run 靠 `parent_job_id` 定位；为空时用「父作业 + 既有父作业汇总」找到承载
// 证据的子 run，**不伪造 run 身份**。
//
//   - `run_id` 非空 ⇒ 就这一条；
//   - 为空但有 `parent_job_id` ⇒ 该父作业的全部子 run（逐折训练 / 样本外）；
//   - 都没有 / 父作业还没有子 run / 读面未装配 / 读失败 ⇒ error（调用方记为
//     「定位不了」，不得降级成 absent）。
//
// 返回的坐标可能跨多个子 run：证据（影子 / 样本外 / 各类复核报告）挂在真实 run 上，
// 由调用方按类取最新一行。
func EvidenceRuns(ctx context.Context, children ChildLister, t Trial) ([]string, error) {
	if runID := strings.TrimSpace(t.RunID); runID != "" {
		return []string{runID}, nil
	}
	parent := strings.TrimSpace(t.ParentJobID)
	if parent == "" {
		return nil, fmt.Errorf("trial %s 无 run_id 也无 parent_job_id（无法定位证据）", t.TrialID)
	}
	if children == nil {
		return nil, fmt.Errorf("trial %s 还没有 run_id（replay 未落地；未装配父作业子 run 读面）", t.TrialID)
	}
	kids, err := children.ListChildren(ctx, parent)
	if err != nil {
		return nil, fmt.Errorf("trial %s 的父作业 %s 子 run 读不到：%w", t.TrialID, parent, err)
	}
	ids := make([]string, 0, len(kids))
	for _, kid := range kids {
		if kid == nil {
			continue
		}
		if id := strings.TrimSpace(kid.ID); id != "" {
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return nil, fmt.Errorf("trial %s 的父作业 %s 还没有子 run（replay 未落地）", t.TrialID, parent)
	}
	return ids, nil
}
