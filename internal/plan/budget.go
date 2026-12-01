package plan

// 参数网格搜索的**预算硬闸**与**结果复用**（I-V24.P6 / E-V24-2）。
//
// 两件事的分工：
//   - 预算是**硬闸**：一次网格搜索最多算多少个点，必须在入队**之前**判定。超了
//     整单不排（返回零计划 + `ErrBudgetExceeded`），不是「先排再报」。返回零计划
//     是刻意的——调用方拿不到子 run，就没有「照排」这条错路可走；
//   - 复用只影响**预算口径**与**入队后的收尾**，不改计划身份。`plan_canonical` /
//     `plan_hash` 恒按整个网格算：若把命中项从计划里删掉，同一请求重放会因为缓存
//     变暖而算出另一个 plan_hash，幂等补齐（docs/dataflow.md §3 第 6 步）就断了。
//
// 复用的判决全在 `internal/queue`（身份、指纹、冲突）；本层只负责「问」与「记账」。

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"tellurion-orchestration/internal/queue"
)

// ErrBudgetExceeded 是超预算的哨兵。HTTP 层映射 422 `budget_exceeded`
// （docs/api-schema.md §2）；错误体里带完整判决（required / budget / reused）。
var ErrBudgetExceeded = errors.New("plan: search budget exceeded")

// SearchBudget 是一次网格搜索的硬预算（评估次数上限）。
//
// **必须显式声明**（<=0 拒绝）：没有预算就没有闸门，那等于把「不设上限」伪装成
// 「已经控住了」。
type SearchBudget struct {
	MaxEvaluations int `json:"max_evaluations"`
}

// Validate 检查预算已声明。
func (b SearchBudget) Validate() error {
	if b.MaxEvaluations <= 0 {
		return invalidf("budget.max_evaluations must be a positive integer")
	}
	return nil
}

// EvaluationCaliber 是**调用方声明**的评估口径：数据集快照 + 引擎版本。
//
// 为什么必须由调用方声明：这两项都不在 RunSpec 里（core 运行时才从 data 侧
// resolve 数据集快照、引擎版本是部署事实），orch 无法自行推导。声明的风险
// （写错就会挑错源）与可视化路径见 docs/adr/0003-grid-budget-and-result-reuse.md。
type EvaluationCaliber struct {
	DatasetSnapshotHash string `json:"dataset_snapshot_hash"`
	EngineVersion       string `json:"engine_version"`
}

// IdentityOf 把「子 run 的请求身份 + 声明口径」折成完整求值身份。
func (c EvaluationCaliber) IdentityOf(requestHash string) queue.EvaluationIdentity {
	return queue.EvaluationIdentity{
		RequestHash:         requestHash,
		DatasetSnapshotHash: c.DatasetSnapshotHash,
		EngineVersion:       c.EngineVersion,
	}
}

// ReusedChild 是一条「已由既有结论覆盖」的子 run。
type ReusedChild struct {
	Child    Child
	Evidence queue.ReuseEvidence
}

// ReuseConflictRecord 是一条「同身份多指纹」的冲突留证（入队后写成证据）。
type ReuseConflictRecord struct {
	Child    Child
	Conflict queue.ReuseConflict
}

// BudgetReport 是预算判决的完整回报（通过与否都返回）。
type BudgetReport struct {
	// Planned 是网格展开出的子 run 数（= 汇总单元数）。
	Planned int `json:"planned"`
	// Reused 是命中既有结论、无需重算的格子数。
	Reused int `json:"reused"`
	// Required 是真正要排的评估数 = Planned - Reused。
	Required int `json:"required"`
	// Budget 是本单声明的上限。
	Budget int `json:"budget"`
	// Conflicted 是因同身份多指纹而**拒绝复用**的格子数（它们照常重算）。
	Conflicted int `json:"conflicted"`
	// Mismatches 是「同请求身份、不同口径」的既有结论差异（提示声明可能写错）。
	Mismatches []queue.CaliberMismatch `json:"caliber_mismatches,omitempty"`
}

// Exceeded 报告是否超预算。
func (r BudgetReport) Exceeded() bool { return r.Required > r.Budget }

// BudgetExceededError 带完整判决的拒绝。`errors.Is(err, ErrBudgetExceeded)` 成立。
type BudgetExceededError struct {
	Report BudgetReport
}

func (e *BudgetExceededError) Error() string {
	return fmt.Sprintf("%s: required %d > budget %d (planned %d, reused %d, conflicted %d)",
		ErrBudgetExceeded, e.Report.Required, e.Report.Budget, e.Report.Planned, e.Report.Reused, e.Report.Conflicted)
}

// Unwrap 让 errors.Is 认 ErrBudgetExceeded。
func (e *BudgetExceededError) Unwrap() error { return ErrBudgetExceeded }

// GridPlanRequest 是一次网格搜索的规划输入。
type GridPlanRequest struct {
	Batch   BatchRequest
	Budget  SearchBudget
	Caliber EvaluationCaliber
}

// GridPlan 是通过预算闸门的计划：完整网格 + 判决 + 复用清单。
type GridPlan struct {
	Plan      ParentPlan
	Report    BudgetReport
	Reused    []ReusedChild
	Conflicts []ReuseConflictRecord
}

// PlanGrid 展开网格、解析复用、执行预算闸门。
//
// index 为 nil 表示不复用（全部重算）；非 nil 时逐子查询既有结论。
//
// 拒绝路径（**都不产子 run**）：
//   - 预算未声明 / 网格非法 → ErrInvalidRequest；
//   - 超预算 → `*BudgetExceededError`（errors.Is 认 ErrBudgetExceeded）；
//   - 复用索引返回的身份与查询时给的不一致 → 内部契约违约，响亮报错（不许静默复用）。
func PlanGrid(ctx context.Context, req GridPlanRequest, index queue.ReuseIndex) (GridPlan, error) {
	if err := req.Budget.Validate(); err != nil {
		return GridPlan{}, err
	}
	pp, err := BuildBatchPlan(req.Batch)
	if err != nil {
		return GridPlan{}, err
	}

	plan := GridPlan{Plan: pp, Report: BudgetReport{Planned: len(pp.Children), Budget: req.Budget.MaxEvaluations}}
	for _, child := range pp.Children {
		if index == nil {
			continue
		}
		lookup, err := resolveReuse(ctx, index, child, req.Caliber)
		if err != nil {
			return GridPlan{}, err
		}
		if lookup.Evidence != nil {
			plan.Reused = append(plan.Reused, ReusedChild{Child: child, Evidence: *lookup.Evidence})
		}
		if lookup.Conflict != nil {
			plan.Conflicts = append(plan.Conflicts, ReuseConflictRecord{Child: child, Conflict: *lookup.Conflict})
		}
		if len(lookup.Mismatches) > 0 {
			plan.Report.Mismatches = append(plan.Report.Mismatches, lookup.Mismatches...)
		}
	}
	plan.Report.Reused = len(plan.Reused)
	plan.Report.Conflicted = len(plan.Conflicts)
	plan.Report.Required = plan.Report.Planned - plan.Report.Reused

	if plan.Report.Exceeded() {
		// 零计划：调用方拿不到任何子 run，「先排再说」这条错路在这里被物理堵死。
		return GridPlan{}, &BudgetExceededError{Report: plan.Report}
	}
	return plan, nil
}

// resolveReuse 查询一条子 run 的复用结论，并校验索引回来的身份**就是**查询身份。
//
// 后半句是硬约束：索引若回了另一份身份（数据集 / 引擎 / 请求任一不同），复用的就是
// 别人的结果——这比不复用危险得多，所以按契约违约报错，不静默丢弃。
func resolveReuse(ctx context.Context, index queue.ReuseIndex, child Child, caliber EvaluationCaliber) (queue.ReuseLookup, error) {
	hash, err := queue.RequestHash(child.Request)
	if err != nil {
		return queue.ReuseLookup{}, err
	}
	identity := caliber.IdentityOf(hash)
	lookup, err := index.FindReuse(ctx, identity)
	if err != nil {
		return queue.ReuseLookup{}, err
	}
	if lookup.Evidence != nil && lookup.Evidence.Identity != identity {
		return queue.ReuseLookup{}, fmt.Errorf("%w: reuse index returned identity %+v for query %+v",
			queue.ErrInvalidInput, lookup.Evidence.Identity, identity)
	}
	if lookup.Conflict != nil && lookup.Conflict.Identity != identity {
		return queue.ReuseLookup{}, fmt.Errorf("%w: reuse index returned conflict identity %+v for query %+v",
			queue.ErrInvalidInput, lookup.Conflict.Identity, identity)
	}
	return lookup, nil
}

// ReuseEvidencePayload 把一条复用证据折成 `kind=reuse` 的载荷。
//
// 不返回 error：载荷全是本仓已校验过的字符串，`json.Marshal` 在这里不存在失败路径
// ——留一个永远走不到的 error 分支只会让调用方写一段永远不会执行的兜底。
func ReuseEvidencePayload(evidence queue.ReuseEvidence) json.RawMessage {
	raw, err := json.Marshal(map[string]any{
		"identity": map[string]string{
			"request_hash":          evidence.Identity.RequestHash,
			"dataset_snapshot_hash": evidence.Identity.DatasetSnapshotHash,
			"engine_version":        evidence.Identity.EngineVersion,
		},
		"source_run_id": evidence.RunID,
		"result_hash":   evidence.ResultHash,
	})
	if err != nil {
		// 纯 string 结构的 Marshal 不会失败；真失败说明有人在身份里塞了不可编码的值，
		// 那不是「重试」能解决的，直接 panic（装配/编码 bug 必须当场炸出来）。
		panic(fmt.Sprintf("plan: marshal reuse evidence: %v", err))
	}
	return raw
}

// ReuseConflictPayload 把一条冲突记录折成 `kind=reuse_conflict` 的载荷。
//
// 载荷带**全部**来源（不是第一条）：这条证据的用途就是事后查「哪两次跑的、差在哪」。
func ReuseConflictPayload(conflict queue.ReuseConflict) json.RawMessage {
	sources := make([]map[string]string, 0, len(conflict.Sources))
	for _, s := range conflict.Sources {
		sources = append(sources, map[string]string{"source_run_id": s.RunID, "result_hash": s.ResultHash})
	}
	raw, err := json.Marshal(map[string]any{
		"identity": map[string]string{
			"request_hash":          conflict.Identity.RequestHash,
			"dataset_snapshot_hash": conflict.Identity.DatasetSnapshotHash,
			"engine_version":        conflict.Identity.EngineVersion,
		},
		"sources": sources,
	})
	if err != nil {
		panic(fmt.Sprintf("plan: marshal reuse conflict: %v", err))
	}
	return raw
}
