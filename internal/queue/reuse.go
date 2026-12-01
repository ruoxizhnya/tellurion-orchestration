package queue

// 网格搜索的**结果复用**：按完整求值身份反查既有结论（I-V24.P6 / E-V24-2）。
//
// 四条口径（缺一条就会把「看着差不多」当成「同值」）：
//   - 身份必须**完整**：请求身份（canonical RunSpec 的 sha256）+ 数据集快照 + 引擎版本。
//     少了后两项，同一份 spec 换个数据集/换个引擎也会命中——那不是复用，是串结果；
//   - 复用必须**有结果指纹**：`ResultHash` 取既有 run 的 `artifact_hash`（`run_artifacts`
//     的冻结面），空指纹的留痕不可复用（无从证明同值）；
//   - 同身份多条结论**指纹必须一致**：不一致说明引擎对同一身份不具确定性。此时
//     **不复用**，但把每一条（run id + 指纹）原样带回去落证（`kind=reuse_conflict`）——
//     只报错不留账，事后没人能查出是哪两次跑的、差在哪；
//   - **声明口径与实际留痕的差异必须回报**：口径由调用方声明（数据集 / 引擎版本不在
//     RunSpec 里，orch 无法自行推导），声明错了就会挑错源。所以同一请求身份下若有
//     「口径不同」的既有结论，逐条列出差异（`CaliberMismatch`）——不复用，且让人看得见。
//     见 docs/adr/0003-grid-budget-and-result-reuse.md 的风险段。
//
// 边界：本包只拿指针与 hash，不读结果内容（docs/ARCHITECTURE.md §3「禁止持有回测结果内容」）。
// 复用成立时把 `ResultURI` 交给队列按「缓存命中」收尾，结果本体仍归 core 的 state store。

import (
	"context"
	"fmt"
	"sort"
	"strings"
)

// EvaluationIdentity 是「同一次求值」的完整身份。
//
//	RequestHash          = sha256(canonical RunSpec)（与 `backtest_jobs.request_hash` 同值）
//	DatasetSnapshotHash  = 数据集快照（core 运行时由 data 侧 resolve，不在 RunSpec 里）
//	EngineVersion        = 引擎版本（口径随它变）
//
// 刻意**不**包含 params_hash / seed / fill_timing 等：它们已经在 canonical RunSpec 里，
// 重复纳入只会让同一件事有两个定义。
type EvaluationIdentity struct {
	RequestHash         string `json:"request_hash"`
	DatasetSnapshotHash string `json:"dataset_snapshot_hash"`
	EngineVersion       string `json:"engine_version"`
}

// Validate 检查身份是否完整。三段任一为空都拒绝——半身份命中就是「看着差不多」。
func (i EvaluationIdentity) Validate() error {
	for _, f := range []struct {
		name  string
		value string
	}{
		{"request_hash", i.RequestHash},
		{"dataset_snapshot_hash", i.DatasetSnapshotHash},
		{"engine_version", i.EngineVersion},
	} {
		if strings.TrimSpace(f.value) == "" {
			return fmt.Errorf("%w: evaluation identity requires %s", ErrInvalidInput, f.name)
		}
	}
	return nil
}

// ReuseEvidence 是一条「可以复用的既有结论」。
//
// ResultHash 是既有 run 的结果指纹（`artifact_hash`），不是结果内容；复用成立时
// 队列把新行按它收尾，并用一条 `kind=reuse` 证据把「同身份 + 同指纹」钉住。
type ReuseEvidence struct {
	Identity   EvaluationIdentity `json:"identity"`
	RunID      string             `json:"source_run_id"`
	ResultURI  string             `json:"result_uri"`
	ResultHash string             `json:"result_hash"`
}

// Validate 检查复用证据自洽：身份完整、指向别的 run、有指针与指纹。
func (e ReuseEvidence) Validate() error {
	if err := e.Identity.Validate(); err != nil {
		return err
	}
	if strings.TrimSpace(e.RunID) == "" {
		return fmt.Errorf("%w: source_run_id is required", ErrInvalidInput)
	}
	if strings.TrimSpace(e.ResultURI) == "" {
		return fmt.Errorf("%w: result_uri is required", ErrInvalidInput)
	}
	if strings.TrimSpace(e.ResultHash) == "" {
		return fmt.Errorf("%w: result_hash is required", ErrInvalidInput)
	}
	return nil
}

// ReuseSource 是「同身份的一条既有结论」的最小留痕（run id + 结果指纹）。
type ReuseSource struct {
	RunID      string `json:"source_run_id"`
	ResultHash string `json:"result_hash"`
}

// ReuseConflict 是「同一身份多个不同结果指纹」的完整记录。
//
// 它不是错误而是**判决**：这条身份不可复用，但证据要留下（全部来源，不是第一条）。
// 调用方在目标 run 入队后把它落成 `kind=reuse_conflict` 证据。
type ReuseConflict struct {
	Identity EvaluationIdentity `json:"identity"`
	Sources  []ReuseSource      `json:"sources"`
}

// CaliberMismatch 是「同一请求身份、不同评估口径」的一条既有结论。
//
// 出现它不代表谁错了（换数据版本重跑是正常动作），但它正是「声明口径写错」时的
// 唯一可视信号，所以必须回报而不是静默跳过。
type CaliberMismatch struct {
	RunID                 string `json:"source_run_id"`
	DeclaredDatasetHash   string `json:"declared_dataset_snapshot_hash"`
	ActualDatasetHash     string `json:"actual_dataset_snapshot_hash"`
	DeclaredEngineVersion string `json:"declared_engine_version"`
	ActualEngineVersion   string `json:"actual_engine_version"`
}

// ReuseLookup 是一次查询的三态结果：可复用 / 有冲突（不复用但留证）/ 无结论。
//
// 三种结果互斥于 Evidence 与 Conflict，Mismatches 可与任一同时出现（它是口径差异的
// 旁证，不改变「能不能复用」的判决）。
type ReuseLookup struct {
	Evidence   *ReuseEvidence
	Conflict   *ReuseConflict
	Mismatches []CaliberMismatch
}

// ReuseIndex 是「按完整求值身份查既有结论」的门（装配方注入；nil = 不复用）。
//
// 契约：
//   - 无同身份结论 → 零值 ReuseLookup（不是错误：没跑过就是没跑过）；
//   - 同身份多条且结果指纹一致 → Evidence = **最早完成**的一条（确定性，便于复现）；
//   - 同身份多条但指纹不一致 → Conflict 带**全部**来源，Evidence 为 nil；
//   - 身份不完整 → ErrInvalidInput。
//
// 实现必须只收**已落定结论**的 run（`status=completed` 且 `result_status=completed`）：
// 跑失败或结论无效的 run 没有可复用的结果。
type ReuseIndex interface {
	FindReuse(ctx context.Context, identity EvaluationIdentity) (ReuseLookup, error)
}

// CacheCompleter 是 JobQueue 的**可选能力**：把一条从未被领取的 pending 行按复用
// 结论收尾（docs/ARCHITECTURE.md §9.6：加可选能力走新接口，冻结的 10 方法集不动）。
//
// 为什么需要它：父计划的身份（plan_canonical / plan_hash）必须只由网格决定，不能
// 随缓存状态漂移（否则同一请求重放会撞出不同的计划身份，幂等补齐路径就断了）。
// 所以复用**不删子 run**，而是入队后立刻按既有结论收尾：
//   - 只接受 pending 且 attempts=0 且从未被领取的行（`worker_id` / `started_at` 为空）；
//   - 写 `status=completed` + `result_status=completed` + `result_uri`（指向既有结果）；
//   - 同终态同载荷 → (false, nil)（重放幂等）；载荷不同 → ErrInvalidTransition。
//
// 返回 applied 表示本次调用是否真的发生了迁移（重放时为 false），调用方据此只对
// 真正发生复用的行写证据。
type CacheCompleter interface {
	CompleteFromCache(ctx context.Context, runID string, reuse ReuseEvidence) (applied bool, err error)
}

// sortSources 让来源列表按 run id 升序：证据要可复现，不能依赖遍历顺序。
func sortSources(sources []ReuseSource) {
	sort.SliceStable(sources, func(a, b int) bool { return sources[a].RunID < sources[b].RunID })
}
