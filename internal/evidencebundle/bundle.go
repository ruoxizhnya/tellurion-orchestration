package evidencebundle

// 策略级证据聚合读模型（V3 M2 T2，2026-12-07；设计 §3.1 / §5 / §6）。
//
// 与 run 级证据包（`queue.BuildEvidencePack`）的分工：
//   - run 包回答「这一次 run 各自拿到了什么结论」（4 类，逐 run）；
//   - bundle 回答「这一版策略在这份协议下**合计**有哪些证据」（7 类，跨 run 聚合）。
//
// 三条纪律（设计 §5 与 T2 施工单）：
//
//  1. **不物化、不重算**：bundle 不落表、不写 `run_evidence`、不重算任何指标。
//     它只是把既有账本行**实时**折成一份可被迁移账本引用（`evidence_id`）的读模型。
//  2. **三态不互借**：`present` / `absent` / `unavailable` 严格互斥；
//     `unavailable` 不得降级成 `absent`，也不得用空串 / 默认值补出 `present`。
//  3. **非协议 run 不参与**：`(protocol_hash, definition_hash)` 下没有 trial ⇒
//     整个 bundle `coverage=unavailable` + 7 类 `unavailable` + `reason=not_protocol_run`
//     （HTTP 200 是**读模型事实**，不是错误）。这是 C-2 的裁决。
//
// 聚合口径（逐类，按施工单 b）：
//   - 对每类证据，从这些 trial 的 `run_id` 逐 run `ListEvidence`，取 `created_at`
//     最新的一行；
//   - 有行但载荷读不出结论（含「报告的 definition_hash 不是这一版」）⇒ `unavailable`；
//   - 这些 run 里**一行都没有**，且至少有一条 run 读得到 ⇒ `absent`；
//   - 全部 run 都读不到（含「一条 run 都没有」）⇒ `unavailable`。
//     注意这一条只覆盖「读账失败」，不覆盖「行存在但读不出结论」——后者永远不降级。
//
// `strategy_identity` 走 strategy 的定义读面（端口注入）；读面缺席即
// `unavailable + definition_reader_unwired`，**不得**伪造 `present`（T4 才落地读面）。

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/ruoxizhnya/tellurion-contracts/evidence"

	"tellurion-orchestration/internal/queue"
	"tellurion-orchestration/internal/research"
)

// 哨兵：协议不存在 ⇒ HTTP 404 `protocol_not_found`（其余错误由 HTTP 层按既有映射处理）。
var ErrProtocolNotFound = errors.New("evidencebundle: research protocol not found")

// ErrInvalidRequest 是调用方组装错误（缺协议坐标 / 存储未装配），HTTP 层折成 400 / 500。
var ErrInvalidRequest = errors.New("evidencebundle: invalid request")

// reasonNotProtocolRun 是非协议 run 的稳定理由词（C-2；消费方按它区分「没走协议」）。
const reasonNotProtocolRun = "not_protocol_run"

// reasonDefinitionReaderUnwired 是 strategy 读面缺席的稳定理由词（不得伪造 present）。
const reasonDefinitionReaderUnwired = "definition_reader_unwired"

// DefinitionReader 是 strategy 的**定义读面**（T4 的 `GET /api/strategy-definitions/...`）。
//
// 返回该 `(strategy_ref, definition_hash)` 组合在 strategy 账本里**实际读到**的定义身份；
// 读不到就返回错误（调用方据此报 `unavailable`，不猜、不补默认值）。
// 本仓不复制 strategy 的 hash 算法：这里只比对字符串。
type DefinitionReader interface {
	ReadDefinitionHash(ctx context.Context, strategyRef, definitionHash string) (string, error)
}

// Deps 是聚合所需的三个端口（全部只读）。
type Deps struct {
	// Research 是研究协议主账（取 protocol_hash 与 trial 行）。
	Research research.Store
	// Evidence 是既有证据账本（`run.run_evidence`，只追加）。
	Evidence queue.EvidenceStore
	// Definitions 是 strategy 定义读面；nil = 未装配（`strategy_identity` 报 unavailable）。
	Definitions DefinitionReader
	// Children 是父作业→子 run 的读面。设计（v3-0-m0 §4.1）：`trial.run_id` 可空，
	// 为空时用 `parent_job_id` 定位承载证据的子 run；nil = 未装配（空 run_id 的 trial
	// 记为不可读，沿用旧行为）。
	Children research.ChildLister
}

// Request 是聚合入参（全部来自查询串 + 路径）。
type Request struct {
	DefinitionHash  string
	StrategyRef     string
	ProtocolID      string
	ProtocolVersion string
}

// ProtocolRef 把协议三元组规范化成坐标字符串（bundle 的 `protocol_ref`，也是
// `evidence_id` 的输入之一，**冻结**：改形状 = 换身份 = 必须升版本）。
//
// 形状与仓库既有坐标一致：`scheme://类型/路径@内容指纹`（同 `strategy://{ref}@{hash}`）。
func ProtocolRef(protocolID, version, contentHash string) string {
	return "research://protocol/" + protocolID + "/" + version + "@" + contentHash
}

// TrialCountsRef 是计数快照的来源坐标（设计 §3.1 的 `source_ref`，同样冻结）。
func TrialCountsRef(protocolHash string) string {
	return "orchestration://protocol/" + protocolHash + "/trials"
}

// LedgerClasses 是 bundle 里**由证据账本回答**的类目（冻结顺序，与 bundle 类目序一致）。
func LedgerClasses() []evidence.Class {
	return []evidence.Class{
		evidence.ClassShadowComparison,
		evidence.ClassOOSConclusion,
		evidence.ClassBatchEventDiff,
		evidence.ClassInvestmentValidation,
		evidence.ClassTechnicalValidation,
	}
}

// Build 组装一份 bundle（实时聚合；不写任何东西）。
//
// 返回错误只有三种：`ErrInvalidRequest`（入参 / 装配不完整）、`ErrProtocolNotFound`、
// 以及 research 的 `ErrDefinitionHashRequired` / `ErrDefinitionHashInvalid`（HTTP 层已有
// 对应的 400 映射）。**账本读取失败不是函数错误** —— 它落成逐类 `unavailable`
// （把「哪一类读不到」留在响应体里，而不是让整个响应塌成 500）。
func Build(ctx context.Context, deps Deps, req Request) (evidence.Bundle, error) {
	if deps.Research == nil || deps.Evidence == nil {
		return evidence.Bundle{}, fmt.Errorf("%w: research and evidence stores are required", ErrInvalidRequest)
	}
	req.DefinitionHash = strings.TrimSpace(req.DefinitionHash)
	req.StrategyRef = strings.TrimSpace(req.StrategyRef)
	req.ProtocolID = strings.TrimSpace(req.ProtocolID)
	req.ProtocolVersion = strings.TrimSpace(req.ProtocolVersion)
	if req.StrategyRef == "" {
		return evidence.Bundle{}, fmt.Errorf("%w: strategy_ref is required", ErrInvalidRequest)
	}
	if req.ProtocolID == "" || req.ProtocolVersion == "" {
		return evidence.Bundle{}, fmt.Errorf("%w: protocol_id and protocol_version are required", ErrInvalidRequest)
	}
	if err := research.ValidateDefinitionHash(req.DefinitionHash); err != nil {
		return evidence.Bundle{}, err
	}

	proto, err := deps.Research.GetProtocol(ctx, req.ProtocolID, req.ProtocolVersion)
	if err != nil {
		if errors.Is(err, research.ErrNotFound) {
			return evidence.Bundle{}, fmt.Errorf("%w: %s/%s", ErrProtocolNotFound, req.ProtocolID, req.ProtocolVersion)
		}
		return evidence.Bundle{}, fmt.Errorf("evidencebundle: read protocol %s/%s: %w", req.ProtocolID, req.ProtocolVersion, err)
	}
	protocolHash := strings.TrimSpace(proto.ContentHash)
	bundle := evidence.Bundle{
		StrategyRef:    req.StrategyRef,
		DefinitionHash: req.DefinitionHash,
		ProtocolRef:    ProtocolRef(proto.ProtocolID, proto.Version, protocolHash),
		Counts:         evidence.TrialCounts{SourceRef: TrialCountsRef(protocolHash)},
	}

	trials, err := deps.Research.ListTrials(ctx, protocolHash)
	if err != nil {
		// 研究账本读不到：账本类目与计数一律 unavailable；策略身份**独立**判定
		// （它不依赖 trial 行，能读就照实报 present）。
		bundle.Items = ledgerUnavailable("研究账本读取失败：" + err.Error())
		bundle.Items = append(bundle.Items,
			identityItem(ctx, deps.Definitions, req.StrategyRef, req.DefinitionHash),
			trialCountsUnavailable("研究账本读取失败："+err.Error()))
		return finalize(bundle)
	}

	matched := trialsOfDefinition(trials, req.DefinitionHash)
	if len(matched) == 0 {
		// C-2：非协议 run 不参与 bundle。7 类全部 unavailable（不得造一个「空 bundle」）。
		for _, class := range evidence.BundleClasses() {
			bundle.Items = append(bundle.Items, evidence.PackItem{
				Class:  class,
				Status: evidence.StatusUnavailable,
				Reason: reasonNotProtocolRun + "：该 (protocol_hash, definition_hash) 下没有 trial 行，非协议 run 不参与策略级聚合",
			})
		}
		return finalize(bundle)
	}

	bundle.Counts = countsOf(matched)
	bundle.Counts.SourceRef = TrialCountsRef(protocolHash)
	reads, unreadable := readEvidences(ctx, deps.Evidence, deps.Children, matched)
	allUnreadable := len(reads) == 0
	for _, class := range LedgerClasses() {
		bundle.Items = append(bundle.Items, ledgerItemOf(class, reads, unreadable, allUnreadable, req.DefinitionHash))
	}
	bundle.Items = append(bundle.Items,
		identityItem(ctx, deps.Definitions, req.StrategyRef, req.DefinitionHash),
		trialCountsItem(bundle.Counts, protocolHash))
	return finalize(bundle)
}

// trialsOfDefinition 取该协议下 `definition_hash` 逐字相符的 trial 行（保持账本顺序）。
//
// 空 `definition_hash` 的行（M0 遗留 NULL）永不匹配：NULL 不是「默认定义」。
func trialsOfDefinition(trials []research.Trial, definitionHash string) []research.Trial {
	out := make([]research.Trial, 0, len(trials))
	for _, t := range trials {
		if strings.TrimSpace(t.DefinitionHash) == definitionHash {
			out = append(out, t)
		}
	}
	return out
}

// countsOf 是试验/修订计数快照（设计 §3.1 的 `TrialCounts`）。
//
// 计数的口径（**每个 trial 只按最新 attempt 记一次状态**）：
//   - `attempts` = 该定义下的**全部 attempt 行数**（重试也占预算）；
//   - `failed` / `inconclusive` / `environment_failed` / `uncovered` = 每个
//     `trial_id` 的**最新 attempt** 落在该状态的**trial 数**（同一次试验不会同时记进
//     两个状态；`passed` / `registered` 等未列状态不计入任何一类）；
//   - `amendments` = 修订数 = 全部行数 − 不同 `trial_id` 数，即「同一 trial 的第 2 次
//     及以后的 attempt」——修订不是试验，但它占用了同一次试验的注意力预算。
//
// 这三条一起保证 `attempts >= failed+inconclusive+environment_failed+uncovered+amendments`
// （契约 `TrialCounts.Validate` 的硬判据）：每个 trial 最多贡献一个状态计数，
// 修订数恰好是「超出 trial 数的行数」。
func countsOf(trials []research.Trial) evidence.TrialCounts {
	latest := make(map[string]research.Trial, len(trials))
	for _, t := range trials {
		if cur, ok := latest[t.TrialID]; !ok || t.Attempt > cur.Attempt {
			latest[t.TrialID] = t
		}
	}
	counts := evidence.TrialCounts{Attempts: len(trials)}
	for _, t := range latest {
		switch t.Status {
		case research.StatusFailed:
			counts.Failed++
		case research.StatusInconclusive:
			counts.Inconclusive++
		case research.StatusEnvironmentFailed:
			counts.EnvironmentFailed++
		case research.StatusUncovered:
			counts.Uncovered++
		}
	}
	counts.Amendments = len(trials) - len(latest)
	return counts
}

// runRead 是一条 run 的证据读取结果（rows 为空 = 读得到但没有证据）。
type runRead struct {
	runID string
	rows  []*queue.EvidenceRecord
}

// readEvidences 逐 run 读证据账本。
//
// 去重按 run 首次出现的顺序（同一 run 可能有多条 attempt 行：它只有一份账本）。
// 没有 `run_id` 的 trial 行（replay 还没落地）记成「不可读并点名」——不是 `absent`。
// 失败的 run 不阻断其余 run：`unavailable` 只记在它自己的账上。
func readEvidences(ctx context.Context, store queue.EvidenceStore, children research.ChildLister, trials []research.Trial) ([]runRead, []string) {
	reads := make([]runRead, 0, len(trials))
	unreadable := make([]string, 0, 4)
	seen := make(map[string]bool, len(trials))
	for _, t := range trials {
		// 设计（v3-0-m0 §4.1）：trial.run_id 可空，为空时用 parent_job_id 定位承载
		// 证据的子 run。定位不了（无坐标 / 父作业还没子 run / 读面缺席 / 读失败）记成
		// 「不可读并点名」——不是 absent。
		runIDs, err := research.EvidenceRuns(ctx, children, t)
		if err != nil {
			key := "trial:" + t.TrialID
			if !seen[key] {
				seen[key] = true
				unreadable = append(unreadable, err.Error())
			}
			continue
		}
		for _, runID := range runIDs {
			if seen[runID] {
				continue
			}
			seen[runID] = true
			rows, err := store.ListEvidence(ctx, runID)
			if err != nil {
				unreadable = append(unreadable, "run "+runID+"："+err.Error())
				continue
			}
			reads = append(reads, runRead{runID: runID, rows: rows})
		}
	}
	return reads, unreadable
}

// ledgerItemOf 把「这批 run 上该类证据的最新一行」折成三态条目。
func ledgerItemOf(class evidence.Class, reads []runRead, unreadable []string, allUnreadable bool, definitionHash string) evidence.PackItem {
	row, runID := latestRowOf(reads, kindOf(class))
	if row == nil {
		if allUnreadable {
			return evidence.PackItem{
				Class:  class,
				Status: evidence.StatusUnavailable,
				Reason: "证据账本读不到：" + strings.Join(unreadable, "；"),
			}
		}
		return evidence.PackItem{
			Class:  class,
			Status: evidence.StatusAbsent,
			Reason: "这些 trial 的 run 上都没有这一类证据",
		}
	}
	item, err := queue.EvidenceItemOf(class, row.Payload, definitionHash, runID)
	if err != nil {
		return evidence.PackItem{
			Class:  class,
			Status: evidence.StatusUnavailable,
			Reason: "账本行存在但结论不可读：" + err.Error(),
		}
	}
	return item
}

// latestRowOf 取该类**最新**的一行（账本只追加：`created_at` 最大者；同刻取后写入的）。
func latestRowOf(reads []runRead, kind queue.EvidenceKind) (*queue.EvidenceRecord, string) {
	var latest *queue.EvidenceRecord
	runID := ""
	for _, read := range reads {
		for _, row := range read.rows {
			if row.Kind != kind {
				continue
			}
			if latest == nil || !row.CreatedAt.Before(latest.CreatedAt) {
				latest, runID = row, read.runID
			}
		}
	}
	return latest, runID
}

// kindOf 是「bundle 类目 → 账本 kind」的映射（bundle 专有类目都在这里）。
func kindOf(class evidence.Class) queue.EvidenceKind {
	switch class {
	case evidence.ClassShadowComparison:
		return queue.EvidenceKindShadowComparison
	case evidence.ClassOOSConclusion:
		return queue.EvidenceKindOOS
	case evidence.ClassBatchEventDiff:
		return queue.EvidenceKindBatchEventDiff
	case evidence.ClassInvestmentValidation:
		return queue.EvidenceKindInvestmentValidation
	default:
		return queue.EvidenceKindTechnicalValidation
	}
}

// identityItem 判定 `strategy_identity`（strategy 定义读面）。
//
// 三态：读面缺席 ⇒ unavailable + `definition_reader_unwired`；读不到 / 读到的身份
// 与请求不一致 ⇒ unavailable（**不**降级成 absent：没法断言「这份定义不存在」）；
// 读到且逐字相等 ⇒ present（ref = `strategy://{strategy_ref}@{definition_hash}`）。
func identityItem(ctx context.Context, reader DefinitionReader, strategyRef, definitionHash string) evidence.PackItem {
	if reader == nil {
		return evidence.PackItem{
			Class:  evidence.ClassStrategyIdentity,
			Status: evidence.StatusUnavailable,
			Reason: reasonDefinitionReaderUnwired + "：strategy 定义读面未装配，身份不可判定（不得伪造 present）",
		}
	}
	got, err := reader.ReadDefinitionHash(ctx, strategyRef, definitionHash)
	if err != nil {
		return evidence.PackItem{
			Class:  evidence.ClassStrategyIdentity,
			Status: evidence.StatusUnavailable,
			Reason: "strategy 定义读不到：" + err.Error(),
		}
	}
	got = strings.TrimSpace(got)
	if got != definitionHash {
		return evidence.PackItem{
			Class:  evidence.ClassStrategyIdentity,
			Status: evidence.StatusUnavailable,
			Reason: fmt.Sprintf("strategy 返回的定义身份 %q 与请求的 %q 不一致", got, definitionHash),
		}
	}
	return evidence.PackItem{
		Class:  evidence.ClassStrategyIdentity,
		Status: evidence.StatusPresent,
		Ref:    "strategy://" + strategyRef + "@" + definitionHash,
		Hash:   definitionHash,
	}
}

// trialCountsItem 把计数快照折成 present 条目。
//
// `hash` 取**协议内容指纹**（快照的地址 = 协议身份）：计数是协议账本的函数，
// 本仓不新造计数快照的域标签（设计 §4 未登记，另立 = 换契约）。代价如实写在这里：
// 同一协议两次读到的 `hash` 相同、计数可能增长；要「计数快照可内容寻址」须先立
// 物化设计（T2 明确要求 bundle 不落表）。
func trialCountsItem(counts evidence.TrialCounts, protocolHash string) evidence.PackItem {
	return evidence.PackItem{
		Class:  evidence.ClassTrialCounts,
		Status: evidence.StatusPresent,
		Ref:    counts.SourceRef,
		Hash:   protocolHash,
	}
}

// ledgerUnavailable 给 5 个账本类目各一条 unavailable（研究账本整体读不到时用）。
func ledgerUnavailable(reason string) []evidence.PackItem {
	items := make([]evidence.PackItem, 0, len(LedgerClasses()))
	for _, class := range LedgerClasses() {
		items = append(items, evidence.PackItem{Class: class, Status: evidence.StatusUnavailable, Reason: reason})
	}
	return items
}

// trialCountsUnavailable 是计数快照读不到时的条目。
func trialCountsUnavailable(reason string) evidence.PackItem {
	return evidence.PackItem{Class: evidence.ClassTrialCounts, Status: evidence.StatusUnavailable, Reason: reason}
}

// finalize 补齐 coverage / unresolved / 两个派生身份，并跑一次契约自检。
//
// 自检失败是**组装腿的 bug**（7 类不齐 / 状态与字段互斥被破坏 / 身份不复算），
// 不是数据问题 —— 所以返回 error 让 HTTP 层 500，不把半成品当读面结果发出去。
func finalize(bundle evidence.Bundle) (evidence.Bundle, error) {
	bundle.Coverage = coverageOf(bundle.Items)
	bundle.Unresolved = unresolvedOf(bundle.Items)
	contentHash, err := bundle.ComputeContentHash()
	if err != nil {
		return evidence.Bundle{}, fmt.Errorf("evidencebundle: compute content hash: %w", err)
	}
	bundle.ContentHash = contentHash
	evidenceID, err := evidence.ComputeEvidenceID(bundle.DefinitionHash, bundle.ProtocolRef)
	if err != nil {
		return evidence.Bundle{}, fmt.Errorf("evidencebundle: compute evidence id: %w", err)
	}
	bundle.EvidenceID = evidenceID
	if err := bundle.Validate(); err != nil {
		return evidence.Bundle{}, fmt.Errorf("evidencebundle: assembly self-check: %w", err)
	}
	return bundle, nil
}

// coverageOf 由 items 派生覆盖结论（三值，优先级 unavailable > incomplete > complete）。
//
// 与契约 `coverageOf` 同判据；契约侧 `Bundle.Validate` 会再校验一次（漂移必修那边）。
func coverageOf(items []evidence.PackItem) evidence.Coverage {
	anyAbsent := false
	for _, item := range items {
		switch item.Status {
		case evidence.StatusUnavailable:
			return evidence.CoverageUnavailable
		case evidence.StatusAbsent:
			anyAbsent = true
		}
	}
	if anyAbsent {
		return evidence.CoverageIncomplete
	}
	return evidence.CoverageComplete
}

// unresolvedOf 列出阻断项：absent / unavailable 的类名，去重且**升序**（契约要求）。
func unresolvedOf(items []evidence.PackItem) []string {
	out := make([]string, 0, len(items))
	for _, item := range items {
		if item.Status == evidence.StatusPresent {
			continue
		}
		out = append(out, string(item.Class))
	}
	sort.Strings(out)
	return out
}
