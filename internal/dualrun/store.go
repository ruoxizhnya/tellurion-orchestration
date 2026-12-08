package dualrun

// Store 是 `run.dual_run_specs` + `run.dual_run_days` + `run.authority_switches`
// 的读写门（V3 M3a T2）。两个实现：MemoryStore（进程内 / 测试）与
// pgstore.DualRun。
//
// 纪律：
//   - spec 只插不改：冲突语义（同 id 不同指纹 / 同指纹不同 id）在写侧判定，
//     库侧由 `dual_run_id` 主键 + `spec_hash` 唯一索引兜底；
//   - 日行只追加：同 `(dual_run_id, trading_day)` 永远读回既有行，已落地的行不被
//     覆盖；
//   - state 是**物化的运行态**（与晋级账本的「派生不物化」相反：双跑是运行态），
//     SetState 用 CAS（from = 当前态）判定迁移合法性，竞争失败回
//     ErrInvalidTransition，不静默覆盖；
//   - 切换记录只追加：没有任何 UPDATE / DELETE 方法。

import (
	"context"

	cdr "github.com/ruoxizhnya/tellurion-contracts/dualrun"
)

// Wire 形状全部别名 contracts（本包不复制第二份 wire；Validate / Parse* /
// Compute*Hash 的实现都在契约里）。
type (
	Spec            = cdr.Spec
	Tolerance       = cdr.Tolerance
	ToleranceItem   = cdr.ToleranceItem
	DailyRecord     = cdr.DailyRecord
	ChainDay        = cdr.ChainDay
	ChainStatus     = cdr.ChainStatus
	DiffConclusion  = cdr.DiffConclusion
	ExceedItem      = cdr.ExceedItem
	Conclusion      = cdr.Conclusion
	Attribution     = cdr.Attribution
	Dimension       = cdr.Dimension
	AuthoritySwitch = cdr.AuthoritySwitch
)

// 链状态 / 结论 / 归因 / 维度的词表别名（调用方免再 import contracts）。
const (
	ChainStatusOK          = cdr.ChainStatusOK
	ChainStatusFailed      = cdr.ChainStatusFailed
	ChainStatusUnavailable = cdr.ChainStatusUnavailable

	ConclusionConsistent             = cdr.ConclusionConsistent
	ConclusionInconsistentAttributed = cdr.ConclusionInconsistentAttributed
	ConclusionInconclusive           = cdr.ConclusionInconclusive
	ConclusionUnavailable            = cdr.ConclusionUnavailable

	AttributionCost          = cdr.AttributionCost
	AttributionTiming        = cdr.AttributionTiming
	AttributionConstraint    = cdr.AttributionConstraint
	AttributionApproximation = cdr.AttributionApproximation

	DimensionReturns   = cdr.DimensionReturns
	DimensionExposure  = cdr.DimensionExposure
	DimensionFills     = cdr.DimensionFills
	DimensionRisk      = cdr.DimensionRisk
	DimensionStability = cdr.DimensionStability
)

// 严格解码入口从 contracts 转发（含 `DisallowUnknownFields` + 尾部检查 +
// `Validate` + hash 复算比对）：形状判据只有一份实现，本包不再写第二份解码。
var (
	// ParseSpec 严格解码并校验 Spec（含 `spec_hash` 复算比对）。
	ParseSpec = cdr.ParseSpec
	// ParseTolerance 严格解码并校验 Tolerance（含 `content_hash` 复算比对）。
	ParseTolerance = cdr.ParseTolerance
	// ParseDailyRecord 严格解码并校验 DailyRecord（日账行不自带 hash）。
	ParseDailyRecord = cdr.ParseDailyRecord
	// ParseAuthoritySwitch 严格解码并校验 AuthoritySwitch（含 `switch_hash` 复算比对）。
	ParseAuthoritySwitch = cdr.ParseAuthoritySwitch
)

// State 是双跑 spec 的物化运行态（五值闭集，设计 §8.1）。
//
// 终态：`completed` / `aborted`。`stopped` 不是终态——候选链停了以后旧链还在跑，
// 一轮双跑仍可被人工中止或收尾（但不再接受新的日账）。
type State string

const (
	// StateRegistered：已注册、未开跑。
	StateRegistered State = "registered"
	// StateRunning：跑窗口中。
	StateRunning State = "running"
	// StateCompleted：窗口走完且日账到窗口末端（人工确认收尾）。
	StateCompleted State = "completed"
	// StateStopped：候选链失败（`candidate_failed`）——旧链继续，但本轮双跑不再
	// 收日账。
	StateStopped State = "stopped"
	// StateAborted：旧链不可用 / 人工中止，原因必写。
	StateAborted State = "aborted"
)

// 停止 / 中止判词的类别前缀（落 `state_reason`，可被运维按前缀筛）。
const (
	// ReasonCandidateFailed：候选链当日失败 ⇒ `stopped`。
	ReasonCandidateFailed = "candidate_failed"
	// ReasonAuthorityUnavailable：旧链（权威链）当日不可用 ⇒ `aborted`。
	ReasonAuthorityUnavailable = "authority_unavailable"
	// ReasonManual：人工中止 ⇒ `aborted`。
	ReasonManual = "manual"
)

// ChainRole 是读面的链角色（两值闭集）。
type ChainRole string

const (
	// RoleAuthority 是权威链（默认读面唯一可见的链）。
	RoleAuthority ChainRole = "authority"
	// RoleCandidate 是候选链：只产对照证据，输出必须自带 `authority=candidate` 标注。
	RoleCandidate ChainRole = "candidate"
)

// Valid 报告角色是否在两值内（零值 `""` 由服务层解释成默认 = 权威）。
func (r ChainRole) Valid() bool { return r == RoleAuthority || r == RoleCandidate }

// SpecRow 是 spec 行 + 物化运行态（+ 终态留痕）。
type SpecRow struct {
	Spec   Spec
	State  State
	Reason string // state_reason：停止 / 中止 / 完成的判词；registered 为空
}

// DayRow 是日账一行 + 落库的内容指纹。
//
// Hash 是 `DailyRecord.ComputeHash` 的产物（域标签 `tellurion.dualrun.daily/v1`）。
// 读面**不复算**它：JSONB 会规范化数字文本，拿读回的载荷复算会把同一行判成两行
// （与 `backtest_jobs.request_canonical` 同一条教训）。指纹以列为准。
type DayRow struct {
	Record DailyRecord
	Hash   string
}

// Store 是三张双跑表的读写门。
type Store interface {
	// SaveSpec 登记一份预注册 spec（state 落 registered）。
	// 同 dual_run_id 同指纹 ⇒ (false, nil)；同 id 不同指纹 ⇒ ErrSpecConflict；
	// 同指纹不同 id ⇒ ErrSpecConflict。
	SaveSpec(ctx context.Context, spec Spec) (bool, error)
	// GetSpec 读一行 spec + 当前态；没有 ⇒ ErrSpecNotFound。
	GetSpec(ctx context.Context, dualRunID string) (SpecRow, error)
	// SetState 把双跑状态从 from CAS 到 to 并写 state_reason。
	// 行不存在 ⇒ ErrSpecNotFound；当前态 ≠ from ⇒ ErrInvalidTransition。
	SetState(ctx context.Context, dualRunID string, from, to State, reason string) error
	// SaveDay 追加一行日账（hash 由服务层按内容派生后传入）。
	// 同 `(dual_run_id, trading_day)` 已存在 ⇒ 读回既有行 (created=false)——
	// 已落地的行不被覆盖。
	SaveDay(ctx context.Context, rec DailyRecord, hash string) (DayRow, bool, error)
	// ListDays 返回该双跑的全部日账，按 trading_day 升序。
	ListDays(ctx context.Context, dualRunID string) ([]DayRow, error)
	// SaveSwitch 追加一条权威切换记录。同 switch_id 同指纹 ⇒ (false, nil)；
	// 同 switch_id 不同指纹 ⇒ ErrSwitchConflict。没有 UPDATE / DELETE。
	SaveSwitch(ctx context.Context, sw AuthoritySwitch) (bool, error)
	// ListSwitches 返回该双跑的全部切换记录，按 created_at（= 追加顺序）升序。
	ListSwitches(ctx context.Context, dualRunID string) ([]AuthoritySwitch, error)
}
