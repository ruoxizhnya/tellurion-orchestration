package forwardpaper

// Store 是 `run.forward_paper_specs` + `run.forward_paper_runs` 的读写门
// （V3 M2 T7）。两个实现：MemoryStore（进程内 / 测试）与 pgstore.ForwardPaper。
//
// 纪律：
//   - spec 只插不改：SaveSpec 的冲突语义（同 id 换载荷 / 同指纹换 id）在写侧判定，
//     库侧由 paper_id 主键 + spec_hash 唯一索引兜底；
//   - run 行只追加式 upsert：同 `(paper_id, trading_day)` 永远读回既有行，
//     已落地的行不被覆盖；
//   - state 是 FP 的物化运行态，SetState 用 CAS（from=当前态）判定迁移合法性，
//     竞争失败回 ErrInvalidTransition，不静默覆盖。

import (
	"context"

	cfp "github.com/ruoxizhnya/tellurion-contracts/forwardpaper"
)

// Spec / State / StopCondition / StopKind 直接别名 contracts 的形状（本包不复制
// 第二份 wire；Spec 的 Validate / ComputeSpecHash 与停止条件词表全部由契约实现）。
type (
	Spec          = cfp.Spec
	State         = cfp.State
	StopCondition = cfp.StopCondition
	StopKind      = cfp.StopKind
)

// 停止条件类别词表（contracts 别名，本包调用方免再 import contracts）。
const (
	StopMaxDrawdown     = cfp.StopMaxDrawdown
	StopTrackingError   = cfp.StopTrackingError
	StopDataGapDays     = cfp.StopDataGapDays
	StopCostDrift       = cfp.StopCostDrift
	StopMaxCalendarDays = cfp.StopMaxCalendarDays
	StopManual          = cfp.StopManual

	// 五态词表（contracts 别名）。
	StateRegistered = cfp.StateRegistered
	StateRunning    = cfp.StateRunning
	StateStopped    = cfp.StateStopped
	StateCompleted  = cfp.StateCompleted
	StateAborted    = cfp.StateAborted
)

// RunRecord 是服务层的日循环一行：contracts wire 形状（身份 / 状态 / 计数 /
// 错误，`Validate` 由契约实现）+ runner 上报的 `metrics`（停止条件评估的**唯一**
// 消费来源，本仓不重算）。JSON 编码时 contracts 字段内联、metrics 是兄弟键。
type RunRecord struct {
	cfp.RunRecord
	// Metrics 是 runner 上报的当日指标（`max_drawdown` / `tracking_error` /
	// `data_gap_days` / `cost_drift` 等数值）。缺测的键 = 该停止条件如实不触发。
	Metrics map[string]float64 `json:"metrics,omitempty"`
}

// SpecRow 是 spec 行 + 物化运行态（+ 终态留痕）。
type SpecRow struct {
	Spec   Spec
	State  State
	Reason string // state_reason：中止原因 / 停止条件判词 / 完成留痕；registered 为空
}

// Store 是两张 FP 表的读写门。
type Store interface {
	// SaveSpec 登记一份预注册 spec（state 落 registered）。
	// 同 paper_id 同指纹 ⇒ (false, nil)；同 paper_id 不同指纹 ⇒ ErrPaperIDConflict；
	// 同指纹不同 paper_id ⇒ ErrSpecHashConflict。
	SaveSpec(ctx context.Context, spec Spec) (bool, error)
	// GetSpec 读一行 spec + 当前态；没有 ⇒ ErrPaperNotFound。
	GetSpec(ctx context.Context, paperID string) (SpecRow, error)
	// ListSpecsByDefinition 返回该定义身份的全部 spec 行（晋级门禁的读口）。
	ListSpecsByDefinition(ctx context.Context, definitionHash string) ([]SpecRow, error)
	// SetState 把 paper 状态从 from CAS 到 to 并写 state_reason。
	// 行不存在 ⇒ ErrPaperNotFound；当前态 ≠ from ⇒ ErrInvalidTransition。
	SetState(ctx context.Context, paperID string, from, to State, reason string) error
	// SaveRun 追加一行日循环记录。同 `(paper_id, trading_day)` 已存在 ⇒
	// 读回既有行 (created=false)——已落地的行不被覆盖。
	SaveRun(ctx context.Context, rec RunRecord) (RunRecord, bool, error)
	// ListRuns 返回该 paper 的全部日循环行，按 trading_day 升序。
	ListRuns(ctx context.Context, paperID string) ([]RunRecord, error)
}

// Runner 是日循环执行端口（**实现侧归 core T8**：`cmd/paperday`）。
//
// 本仓只定义端口与 HTTP 客户端（HTTPRunner，打 `CORE_PAPER_URL`）；端口未装配
// ⇒ Start / RunDay fail-closed（ErrRunnerUnwired），绝不启动一个没人执行的 FP。
type Runner interface {
	// RunDay 执行某个 paper 的某个交易日：输入是预注册 spec + 交易日，输出是
	// 当日的行（含 runner 上报的 metrics）。执行失败 / 上游不可达 ⇒ error，
	// 控制面不落行（「跑失败」与「跑成功但没有成交」必须可区分）。
	RunDay(ctx context.Context, spec Spec, day string) (RunRecord, error)
}
