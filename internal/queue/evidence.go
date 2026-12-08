package queue

// `run.run_evidence` 的 port、DTO 与入参校验（v2 门禁证据坐标）。
//
// 为什么单开一张表而不是给 `run_artifacts` 加列：`run_artifacts` 是**冻结面**
// （三 hash + artifact 指针，增列须走评审，docs/db-schema.md §1 的 🔒 标注）。
// 重放 / 相关性是另一种东西——它们描述「某次调度留下了什么证据」，不是 run 的
// 三 hash 本身，也不该改写既有留痕的身份。见 docs/adr/0002-replay-and-correlation-evidence.md。
//
// 三条口径：
//   - **只追加**：证据是审计流水，不是幂等键；同参数重放两次就是两条证据；
//   - **上游响应按原字节存**：`response_hash = sha256(原字节)`，读面逐字节可回读；
//   - **必须指向真实主体**：`subject_kind` / `subject_id` 二选一（run / skill_job /
//     definition）。
//     run 主体仍由 `run_id` 外键兜底（内存实现在写入前显式查）；技能主体由
//     `run.skill_jobs` 的行证明——两张表共用同一套证据字段语义，不再让两份账分家
//     （ADR 0005 的合并记录）。

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/ruoxizhnya/tellurion-contracts/evidence"
	"github.com/ruoxizhnya/tellurion-contracts/shadow"
)

// EvidenceKind 是证据的种类（一种 kind 一套必填坐标）。
type EvidenceKind string

const (
	// EvidenceKindReplay 是 P1a② 的重放证据：三 hash + data_version + 数据集身份 +
	// 调用参数 + seed（ORCH-V2-P1A-REPLAY-JOB）。
	EvidenceKindReplay EvidenceKind = "replay"
	// EvidenceKindCorrelation 是 P1c 的滚动相关性证据：调用参数 + 上游响应原文
	// （ORCH-V2-P1C-CORRELATION-EVIDENCE）。本仓**不解释**上游的结论字段。
	EvidenceKindCorrelation EvidenceKind = "correlation"
	// EvidenceKindReuse 是网格结果复用（I-V24.P6）：新 run 按既有结论收尾，
	// 坐标 = 完整求值身份 + 来源 run + 结果指纹。它证明「复用的是同值」，
	// 不是「看起来一样」（见 docs/adr/0003-grid-budget-and-result-reuse.md）。
	EvidenceKindReuse EvidenceKind = "reuse"
	// EvidenceKindReuseConflict 是同身份多指纹的**冲突留证**（I-V24.P6）：
	// 同一求值身份出现过两个不同 artifact_hash ⇒ 引擎不确定性，本次不复用。
	// 两个（或更多）来源与指纹全部落账——只报错不留账，事后查不出是哪两次跑的。
	EvidenceKindReuseConflict EvidenceKind = "reuse_conflict"
	// EvidenceKindShadow 是影子任务的对照证据（I-V25.P4）：候选（影子）run 身份 +
	// 基线 run 身份 + 口径锁指纹。本仓只记录坐标，不做 Δ 判定。
	//
	// 注意：它记录的是**提交时的坐标**，不是对照结论 —— 提交时对照还没跑。
	// 对照跑完的结论走 `kind=shadow_comparison`（B1，2026-12-01）。
	EvidenceKindShadow EvidenceKind = "shadow"
	// EvidenceKindShadowComparison 是影子对照的**结论**证据（I-V43.P2 的上游，B1）：
	// 候选/基线身份 + 报告坐标与内容指纹 + 完成标志 + 指标总条数/未达标条数 + 口径。
	//
	// 与 `kind=shadow` 分开的原因：一个是「排了影子」，一个是「比完且有结论」。
	// 合成一条会让闸门把「排过队」当成「对照做完了」（旧载荷正是这个形状）。
	EvidenceKindShadowComparison EvidenceKind = "shadow_comparison"
	// EvidenceKindShadowSpec 是 core worker 完成上报时带来的**口径锁档**（V-25.P2）：
	// 五项口径（时间窗/标的池/成本/撮合/换手）+ 指纹，由 core 用**实际生效值**产出。
	//
	// 它是 `kind=shadow` 里 `shadow_spec_hash` 的**唯一来源**：影子收单按
	// `baseline.run_id` 读本证据搬运指纹，不再接受调用方自报的 hash（那等于让
	// 调用方自称「口径相同」）。证据账本归编排侧（ADR-045 D8），收单因此不需要
	// 引 core 的依赖。
	EvidenceKindShadowSpec EvidenceKind = "shadow_spec"
	// EvidenceKindOOS 是样本外结论证据（I-V24 / I-V43.P1 的上游，B1）：
	// 报告坐标与内容指纹 + 完成标志 + 通过标志 + 折数 + 隔离带与窗口参数。
	//
	// 「完成」与「通过」分开：completed=true/passed=false 是一条合格的**失败**证据，
	// 缺 completed 或 completed=false 才是不该入账的半成品。
	EvidenceKindOOS EvidenceKind = "oos"
	// EvidenceKindBatchEventDiff 是 Batch/Event 差异归因的**结论**（V3 M2 T2）：
	// 报告坐标与内容指纹 + 三态归因 + 完成标志 + 出具报告时依凭的**策略定义身份**。
	//
	// 与 `kind=shadow` / `kind=oos` 同一条纪律：坐标说「报告在哪」，结论说「差在哪」。
	// `definition_hash` 是本期新增的防伪面：它必须等于该 run 在 `research_trials`
	// 上绑定的定义，否则就是「拿别人的报告给自己晋级」（写入侧比对，见
	// `research.AssertReportDefinition`）。
	EvidenceKindBatchEventDiff EvidenceKind = "batch_event_diff"
	// EvidenceKindInvestmentValidation 是投资验证报告（V3 M2 T2）：复核四态结论 +
	// 报告坐标 + 完成标志 + 策略定义身份（理由同上）。
	EvidenceKindInvestmentValidation EvidenceKind = "investment_validation"
	// EvidenceKindTechnicalValidation 是技术验证报告（V3 M2 T2）：与投资验证同形，
	// 分链记账是为了让「两条链各自签」在账本里可区分，而不是合成一条「复核过了」。
	EvidenceKindTechnicalValidation EvidenceKind = "technical_validation"
	// EvidenceKindSkill 是技能宿主执行的证据（I-V40.P3 / ADR 0005 证据表合并）：
	// 主体是 `run.skill_jobs` 的一行，**不是** backtest run。七项坐标见
	// validateSkillPayload。
	EvidenceKindSkill EvidenceKind = "skill"
	// EvidenceKindActualVsExpected 是五维「实际 vs 预期」快照的证据（V3 M3b T10）：
	// 快照摘要（两个派生指纹 + 五维状态 + coverage）+ 可选 analytics 报告坐标。
	//
	// 主体是**策略定义**（`subject_kind=definition`）：快照按 `definition_hash` +
	// 周期查，挂在某条 backtest run 上会伪造出一条不相干的主体关系。快照本体是
	// core 的只读端点产物，本表只存摘要，不存第二本快照账（设计 D-7 / §4.4）。
	EvidenceKindActualVsExpected EvidenceKind = "actual_vs_expected"
	// EvidenceKindRevalidationTrigger 是八类再验证触发的观测事实（V3 M3c T13）：
	// 载荷就是 contracts `lifecycle.Trigger` 原文（含派生指纹 `trigger_hash`）。
	//
	// 主体是**策略定义**（`subject_kind=definition`），与五维快照同一条纪律：触发按
	// `definition_hash` 判，挂在某条 run 上会伪造出一条不相干的主体关系。一条记录 =
	// 一次「判据命中与否」的观测（`not_fired` 也是合法记录），**不是**状态迁移——
	// `lifecycle.Trigger` 形状上没有 `to`（设计 §4.3 规则 6 / D-5）。
	EvidenceKindRevalidationTrigger EvidenceKind = "revalidation_trigger"
	// EvidenceKindModelEvaluation 是模型评估结论的证据（V3 M4 T3）：载荷就是
	// contracts `model.ModelEvaluation` 原文（含派生指纹 `content_hash`）。
	//
	// 主体是**策略定义**（`subject_kind=definition`，`subject_id=definition_hash`）：
	// 评估按 `artifact_hash` → 绑定的 `definition_hash` 判，不是某条 backtest run 的
	// 产物；挂在某条 run 上会伪造出一条不相干的主体关系（与五维快照 / 触发同一条纪律）。
	//
	// 「预注册」不在这一行里证明：`protocol_ref` 必须在 `run.research_protocols` 中
	// 读得回（写入侧的闸在 `internal/modeleval`），本表只装结论（设计 D-3 / D-7）。
	EvidenceKindModelEvaluation EvidenceKind = "model_evaluation"
)

// 证据主体类型。加这两维之前，主体只能由 `run_id` 表达（隐含 = run）；
// 技能证据没有 run_id，缺主体类型就成了无主文本（ADR 0005 的重开条件）。
const (
	// SubjectKindRun 是回测 run：`subject_id` 必须等于 `run_id`。
	SubjectKindRun = "run"
	// SubjectKindSkillJob 是技能行：`subject_id` 是 `run.skill_jobs.id`，
	// 且该行**不得**带 `run_id`（不许把技能证据挂到一个回测 run 上）。
	SubjectKindSkillJob = "skill_job"
	// SubjectKindDefinition 是策略定义：`subject_id` 是 `definition_hash`，
	// 且该行**不得**带 `run_id`（五维快照按定义 + 周期查，不挂在某条 run 上）。
	// 今天只有 `kind=actual_vs_expected` 用它。
	SubjectKindDefinition = "definition"
)

// EvidenceRecord 是 `run.run_evidence` 的一行。
//
// `Payload` 是结构化坐标（canonical JSON），`Response` 是上游响应原文（原字节，
// 只对 correlation 有值）。两者分开存：前者是身份，后者是证据本体，混在一起会让
// 「重编码后的响应」冒充原文。
type EvidenceRecord struct {
	EvidenceID string       `json:"evidence_id"`
	Kind       EvidenceKind `json:"kind"`
	// SubjectKind / SubjectID 是证据指向的**主体**：`run` 或 `skill_job`。
	// 旧写法（只填 `RunID`）在 PrepareEvidence 里归一成 run / run_id——旧行与
	// 新行因此落在同一套字段语义上，读面不需要分两处拼。
	SubjectKind string `json:"subject_kind"`
	SubjectID   string `json:"subject_id"`
	// RunID 只在主体是 run 时有值；技能证据必须留空（主体不是回测 run）。
	RunID        string          `json:"run_id,omitempty"`
	ParentRunID  string          `json:"parent_run_id,omitempty"`
	Payload      json.RawMessage `json:"payload"`
	PayloadHash  string          `json:"payload_hash"`
	Response     json.RawMessage `json:"response,omitempty"`
	ResponseHash string          `json:"response_hash,omitempty"`
	CreatedAt    time.Time       `json:"created_at"`
}

// Clone 深拷贝（Payload / Response 是切片，出库/入参都不能共享底层数组）。
func (e EvidenceRecord) Clone() EvidenceRecord {
	out := e
	if e.Payload != nil {
		out.Payload = append(json.RawMessage(nil), e.Payload...)
	}
	if e.Response != nil {
		out.Response = append(json.RawMessage(nil), e.Response...)
	}
	return out
}

// EvidenceStore 是 `run.run_evidence` + `run.evidence_attempts` 的读写门。
//
// 两块流水同一把门：它们都是「某个 run 的留痕」，主体校验（run 必须存在）与
// 实现（内存 / PG）完全一样；但**表是分开的**——证据只装上游原文，失败尝试
// （`SaveAttempt`）装「做了但没拿到原文」的痕迹，读的人不会把两者混为一谈。
//
// 错误语义：
//   - 写一个不存在的 run → ErrJobNotFound（PG 侧是 FK、内存侧显式查——同一个报错）；
//   - 坐标不全 / 形状不符 → ErrInvalidInput，报文点名缺哪个字段；
//   - 读未知 run → 空切片，不是错误（与 ParentChildLister 同口径：是否「有这个 run」
//     由 JobQueue 判，本门只回答「这张表里有没有指向它的行」）。
type EvidenceStore interface {
	SaveEvidence(ctx context.Context, rec *EvidenceRecord) (*EvidenceRecord, error)
	// ListEvidence 返回指向 runID 的证据（旧读面，语义不变：按主体 run 查）。
	ListEvidence(ctx context.Context, runID string) ([]*EvidenceRecord, error)
	// ListEvidenceBySubject 返回指向某个主体（run / skill_job）的证据，按写入顺序。
	//
	// 它与 ListEvidence 是**同一张表的两个入口**，不是两张表：技能证据与回测证据
	// 的字段语义完全相同（见 ADR 0005 的合并记录）。未知主体返回空切片。
	ListEvidenceBySubject(ctx context.Context, subjectKind, subjectID string) ([]*EvidenceRecord, error)
	// SaveAttempt 追加一条失败尝试（只追加；同 run 可以失败多次）。
	SaveAttempt(ctx context.Context, rec *EvidenceAttempt) (*EvidenceAttempt, error)
	// ListAttempts 返回指向 runID 的失败尝试，按写入顺序。未知 run 返回空切片。
	ListAttempts(ctx context.Context, runID string) ([]*EvidenceAttempt, error)
}

// PrepareEvidence 是**两个实现共用**的入参校验与归一。
//
// 归一与校验分工：`payload` 归一到 canonical 字节（身份只依赖内容、不依赖键序）；
// `response` **不归一**（原字节就是证据，见文件头）。必填坐标按 kind 分派，缺一项
// 就拒绝——「少一维也能存」等于让 P1a② 无法判定、让 P1c 的结论无法追溯。
func PrepareEvidence(rec *EvidenceRecord) error {
	if rec == nil {
		return fmt.Errorf("%w: nil evidence record", ErrInvalidInput)
	}
	// 主体先归一：payload 的必填坐标按主体分派（技能证据没有 run_id）。
	if err := prepareEvidenceSubject(rec); err != nil {
		return err
	}
	if len(bytes.TrimSpace(rec.Payload)) == 0 {
		return fmt.Errorf("%w: payload is required", ErrInvalidInput)
	}
	canonical, err := Canonicalize(rec.Payload)
	if err != nil {
		return fmt.Errorf("%w: payload: %v", ErrInvalidInput, err)
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(canonical, &obj); err != nil || obj == nil {
		return fmt.Errorf("%w: payload must be a JSON object", ErrInvalidInput)
	}
	if err := validateEvidencePayload(rec, obj); err != nil {
		return err
	}
	rec.Payload = canonical
	rec.PayloadHash = hashBytes(canonical)

	if len(bytes.TrimSpace(rec.Response)) == 0 {
		if rec.Kind == EvidenceKindCorrelation {
			return fmt.Errorf("%w: response is required for %s evidence", ErrInvalidInput, rec.Kind)
		}
		rec.Response = nil
		rec.ResponseHash = ""
		return nil
	}
	// 只校验是合法 JSON：读面要能把它原样当 JSON 返回；不重新编码。
	if !json.Valid(rec.Response) {
		return fmt.Errorf("%w: response must be valid JSON", ErrInvalidInput)
	}
	sum := hashBytes(rec.Response)
	if rec.ResponseHash != "" && rec.ResponseHash != sum {
		return fmt.Errorf("%w: response_hash does not match response bytes", ErrInvalidInput)
	}
	rec.ResponseHash = sum
	return nil
}

// prepareEvidenceSubject 归一并校验证据主体（run / skill_job）。
//
// 三条判据：
//   - 只给 run_id（旧写法）⇒ 主体是 run，且 subject_id 回填成 run_id；
//   - subject_kind 与 subject_id 必须**成对**出现：只给一半就拒绝，避免「有类型
//     没主体」的半条证据落库；
//   - 类型与 kind 必须自洽：`kind=skill` ⇔ `subject_kind=skill_job`（且不带
//     run_id），其余 kind ⇔ `subject_kind=run`（且 subject_id == run_id）。
func prepareEvidenceSubject(rec *EvidenceRecord) error {
	kind := strings.TrimSpace(rec.SubjectKind)
	id := strings.TrimSpace(rec.SubjectID)
	runID := strings.TrimSpace(rec.RunID)

	if kind == "" && id == "" {
		// 旧写法：主体就是 run。技能证据不接受这条捷径——它没有 run_id 可填，
		// 缺主体就只能是一条无主证据。五维快照同理：它的主体是策略定义。
		switch rec.Kind {
		case EvidenceKindSkill:
			return fmt.Errorf("%w: skill evidence requires subject_kind=%q and subject_id", ErrInvalidInput, SubjectKindSkillJob)
		case EvidenceKindActualVsExpected:
			return fmt.Errorf("%w: %s evidence requires subject_kind=%q and subject_id (= definition_hash)",
				ErrInvalidInput, rec.Kind, SubjectKindDefinition)
		case EvidenceKindRevalidationTrigger:
			return fmt.Errorf("%w: %s evidence requires subject_kind=%q and subject_id (= definition_hash)",
				ErrInvalidInput, rec.Kind, SubjectKindDefinition)
		case EvidenceKindModelEvaluation:
			return fmt.Errorf("%w: %s evidence requires subject_kind=%q and subject_id (= definition_hash)",
				ErrInvalidInput, rec.Kind, SubjectKindDefinition)
		}
		if runID == "" {
			return fmt.Errorf("%w: run_id is required", ErrInvalidInput)
		}
		rec.SubjectKind, rec.SubjectID, rec.RunID = SubjectKindRun, runID, runID
		return nil
	}
	if kind == "" || id == "" {
		return fmt.Errorf("%w: subject_kind and subject_id must be provided together (subject_kind=%q, subject_id=%q)",
			ErrInvalidInput, kind, id)
	}

	switch kind {
	case SubjectKindRun:
		if rec.Kind == EvidenceKindSkill {
			return fmt.Errorf("%w: kind %q requires subject_kind=%q, got %q", ErrInvalidInput, rec.Kind, SubjectKindSkillJob, kind)
		}
		if rec.Kind == EvidenceKindActualVsExpected {
			return fmt.Errorf("%w: kind %q requires subject_kind=%q, got %q", ErrInvalidInput, rec.Kind, SubjectKindDefinition, kind)
		}
		if rec.Kind == EvidenceKindRevalidationTrigger {
			return fmt.Errorf("%w: kind %q requires subject_kind=%q, got %q", ErrInvalidInput, rec.Kind, SubjectKindDefinition, kind)
		}
		if rec.Kind == EvidenceKindModelEvaluation {
			return fmt.Errorf("%w: kind %q requires subject_kind=%q, got %q", ErrInvalidInput, rec.Kind, SubjectKindDefinition, kind)
		}
		if runID == "" {
			runID = id
		}
		if runID != id {
			return fmt.Errorf("%w: subject_id %q does not match run_id %q", ErrInvalidInput, id, runID)
		}
		rec.SubjectKind, rec.SubjectID, rec.RunID = kind, id, runID
	case SubjectKindSkillJob:
		if rec.Kind != EvidenceKindSkill {
			return fmt.Errorf("%w: subject_kind %q requires kind=%q, got %q", ErrInvalidInput, kind, EvidenceKindSkill, rec.Kind)
		}
		if runID != "" {
			return fmt.Errorf("%w: skill evidence must not carry run_id %q (its subject is skill_job, not a backtest run)",
				ErrInvalidInput, runID)
		}
		rec.SubjectKind, rec.SubjectID, rec.RunID = kind, id, ""
	case SubjectKindDefinition:
		if rec.Kind != EvidenceKindActualVsExpected && rec.Kind != EvidenceKindRevalidationTrigger &&
			rec.Kind != EvidenceKindModelEvaluation {
			return fmt.Errorf("%w: subject_kind %q requires kind=%q, %q or %q, got %q",
				ErrInvalidInput, kind, EvidenceKindActualVsExpected, EvidenceKindRevalidationTrigger, EvidenceKindModelEvaluation, rec.Kind)
		}
		if runID != "" {
			return fmt.Errorf("%w: definition-subject evidence must not carry run_id %q (its subject is a strategy definition)",
				ErrInvalidInput, runID)
		}
		rec.SubjectKind, rec.SubjectID, rec.RunID = kind, id, ""
	default:
		return fmt.Errorf("%w: unknown subject_kind %q", ErrInvalidInput, kind)
	}
	return nil
}

// validateEvidencePayload 按 kind 校验必填坐标。
func validateEvidencePayload(rec *EvidenceRecord, obj map[string]json.RawMessage) error {
	switch rec.Kind {
	case EvidenceKindReplay:
		return validateReplayPayload(rec.RunID, rec.ParentRunID, obj)
	case EvidenceKindCorrelation:
		return validateCorrelationPayload(rec.RunID, obj)
	case EvidenceKindReuse:
		return validateReusePayload(rec.RunID, obj)
	case EvidenceKindReuseConflict:
		return validateReuseConflictPayload(obj)
	case EvidenceKindShadow:
		return validateShadowPayload(rec.RunID, obj)
	case EvidenceKindShadowComparison:
		return validateShadowComparisonPayload(rec.RunID, rec.Payload)
	case EvidenceKindShadowSpec:
		return validateShadowSpecPayload(obj)
	case EvidenceKindOOS:
		return validateOOSPayload(rec.RunID, rec.Payload)
	case EvidenceKindBatchEventDiff:
		return validateBatchEventDiffPayload(rec.Payload)
	case EvidenceKindInvestmentValidation:
		return validateInvestmentValidationPayload(rec.Payload)
	case EvidenceKindTechnicalValidation:
		return validateTechnicalValidationPayload(rec.Payload)
	case EvidenceKindSkill:
		return validateSkillPayload(obj)
	case EvidenceKindActualVsExpected:
		return validateActualVsExpectedPayload(rec.SubjectID, obj)
	case EvidenceKindRevalidationTrigger:
		return validateRevalidationTriggerPayload(rec.SubjectID, rec.Payload)
	case EvidenceKindModelEvaluation:
		return validateModelEvaluationPayload(rec.SubjectID, rec.Payload)
	default:
		return fmt.Errorf("%w: unknown evidence kind %q", ErrInvalidInput, rec.Kind)
	}
}

// identityObject 是三类复用证据共用的身份形状。
//
// 三段都必须非空：缺 dataset / engine 的「身份」命中不了也证明不了，存进来只会让
// 门禁侧把一条半证据当成已留痕。
type identityObject struct {
	RequestHash         string `json:"request_hash"`
	DatasetSnapshotHash string `json:"dataset_snapshot_hash"`
	EngineVersion       string `json:"engine_version"`
}

// identityOf 解出并校验 `identity` 子对象。
func identityOf(obj map[string]json.RawMessage) (identityObject, error) {
	raw, ok := obj["identity"]
	if !ok {
		return identityObject{}, fmt.Errorf("%w: identity is required", ErrInvalidInput)
	}
	var id identityObject
	if err := json.Unmarshal(raw, &id); err != nil {
		return identityObject{}, fmt.Errorf("%w: identity must be an object", ErrInvalidInput)
	}
	if strings.TrimSpace(id.RequestHash) == "" ||
		strings.TrimSpace(id.DatasetSnapshotHash) == "" ||
		strings.TrimSpace(id.EngineVersion) == "" {
		return identityObject{}, fmt.Errorf("%w: identity requires request_hash / dataset_snapshot_hash / engine_version", ErrInvalidInput)
	}
	return id, nil
}

// validateReusePayload 钉住复用证据：身份 + 来源 run（不能是自己）+ 结果指纹。
func validateReusePayload(runID string, obj map[string]json.RawMessage) error {
	if _, err := identityOf(obj); err != nil {
		return err
	}
	if err := requireText(obj, "source_run_id"); err != nil {
		return err
	}
	if got := textValue(obj, "source_run_id"); got == runID {
		return fmt.Errorf("%w: source_run_id must differ from the reusing run", ErrInvalidInput)
	}
	return requireText(obj, "result_hash")
}

// validateReuseConflictPayload 钉住冲突留证：身份 + **至少两条**不同指纹的来源。
//
// 一条来源的「冲突」自相矛盾（冲突定义就是多指纹），所以少于两条直接拒绝。
func validateReuseConflictPayload(obj map[string]json.RawMessage) error {
	if _, err := identityOf(obj); err != nil {
		return err
	}
	raw, ok := obj["sources"]
	if !ok {
		return fmt.Errorf("%w: sources is required", ErrInvalidInput)
	}
	var sources []struct {
		RunID      string `json:"source_run_id"`
		ResultHash string `json:"result_hash"`
	}
	if err := json.Unmarshal(raw, &sources); err != nil {
		return fmt.Errorf("%w: sources must be an array of objects", ErrInvalidInput)
	}
	if len(sources) < 2 {
		return fmt.Errorf("%w: reuse conflict requires at least two sources", ErrInvalidInput)
	}
	seen := make(map[string]bool, len(sources))
	distinct := make(map[string]bool, len(sources))
	for _, s := range sources {
		if strings.TrimSpace(s.RunID) == "" || strings.TrimSpace(s.ResultHash) == "" {
			return fmt.Errorf("%w: every source requires source_run_id and result_hash", ErrInvalidInput)
		}
		if seen[s.RunID] {
			return fmt.Errorf("%w: duplicate source_run_id %q", ErrInvalidInput, s.RunID)
		}
		seen[s.RunID] = true
		distinct[s.ResultHash] = true
	}
	if len(distinct) < 2 {
		return fmt.Errorf("%w: reuse conflict requires at least two distinct result hashes", ErrInvalidInput)
	}
	return nil
}

// validateShadowPayload 钉住影子证据：影子 run 自身 + 基线身份 + 口径锁指纹。
//
// `candidate_run_id` 必须等于证据主体（影子 run），与相关性证据同一条自洽判据。
// 基线不是「父」：影子任务不挂在父计划下（ADR 0004），所以不用 ParentRunID。
func validateShadowPayload(runID string, obj map[string]json.RawMessage) error {
	if err := requireText(obj, "candidate_run_id"); err != nil {
		return err
	}
	if got := textValue(obj, "candidate_run_id"); got != runID {
		return fmt.Errorf("%w: candidate_run_id %q does not match evidence run_id %q", ErrInvalidInput, got, runID)
	}
	for _, key := range []string{"baseline_run_id", "baseline_run_spec_hash", "shadow_spec_hash"} {
		if err := requireText(obj, key); err != nil {
			return err
		}
	}
	return nil
}

// validateShadowSpecPayload 钉住 core worker 上报的口径锁档（V-25.P2）。
//
// 载荷形状 = `tellurion-contracts/shadow.Spec`（core 与 analytics 引同一份，
// 本仓不复制第二套键名）。判据只有「够不够格当搬运源」：
//   - 五项渲染串与指纹必须齐备 —— 缺哪一项，事后都无法复算「同口径」；
//   - 换手项必须是显式两态之一：`attached` 带正有限上限、`not_attached` 不带值。
//     零值 / 自相矛盾一律拒绝：把「未接入」当成「没有值」正是这条证据要消灭的歧义。
//
// 本仓**不**复算指纹：算法归 contracts，重算一遍就是第二套实现。
func validateShadowSpecPayload(obj map[string]json.RawMessage) error {
	raw, err := json.Marshal(obj)
	if err != nil {
		return fmt.Errorf("%w: shadow_spec 编码失败：%v", ErrInvalidInput, err)
	}
	var spec shadow.Spec
	if err := json.Unmarshal(raw, &spec); err != nil {
		return fmt.Errorf("%w: shadow_spec 与契约形状不符：%v", ErrInvalidInput, err)
	}
	for _, field := range []struct{ name, value string }{
		{"time_window", spec.TimeWindow},
		{"universe", spec.Universe},
		{"cost", spec.Cost},
		{"matching", spec.Matching},
		{"hash", spec.Hash},
	} {
		if strings.TrimSpace(field.value) == "" {
			return fmt.Errorf("%w: shadow_spec.%s is required", ErrInvalidInput, field.name)
		}
	}
	switch spec.Turnover.State {
	case shadow.TurnoverAttached:
		if spec.Turnover.Cap == nil {
			return fmt.Errorf("%w: shadow_spec.turnover 声明为 attached 但没有 cap —— 未给出不等于「不限」", ErrInvalidInput)
		}
		cap := *spec.Turnover.Cap
		if math.IsNaN(cap) || math.IsInf(cap, 0) || cap <= 0 {
			return fmt.Errorf("%w: shadow_spec.turnover.cap 必须为正有限值，得到 %v —— 0 / 负数都不是「不限」", ErrInvalidInput, cap)
		}
	case shadow.TurnoverNotAttached:
		if spec.Turnover.Cap != nil {
			return fmt.Errorf("%w: shadow_spec.turnover 同时声明了 not_attached 与 cap %v —— 自相矛盾", ErrInvalidInput, *spec.Turnover.Cap)
		}
	default:
		return fmt.Errorf("%w: shadow_spec.turnover.state 必须显式声明 %q 或 %q，得到 %q",
			ErrInvalidInput, shadow.TurnoverAttached, shadow.TurnoverNotAttached, string(spec.Turnover.State))
	}
	return nil
}

// validateShadowComparisonPayload 钉住影子对照的**结论**（B1，2026-12-01；B2 起形状在 contracts）。
//
// 与 `kind=shadow` 的分界：那条只证明「影子排过队」，这条必须证明「对照比完且有结论」。
// 必填坐标与完成判据由 `tellurion-contracts/evidence.ShadowComparisonPayload.Validate`
// **唯一**定义（analytics 的生产者构造器引用同一份）：本函数只做「解码 + 错误归一」，
// 不再复制第二套键名与阈值。
func validateShadowComparisonPayload(runID string, raw json.RawMessage) error {
	var payload evidence.ShadowComparisonPayload
	if err := decodeEvidencePayload(raw, &payload); err != nil {
		return err
	}
	return invalidPayload(payload.Validate(runID))
}

// validateOOSPayload 钉住样本外结论（B1，2026-12-01；B2 起形状在 contracts）。
//
// 「完成」与「通过」是两个字段：completed=true/passed=false 是合格的失败证据；
// completed=false 或缺失是半成品，直接拒。折数、隔离带、窗口参数必须为正 ——
// 没有隔离带的样本外结论不是结论（与 core 的 gap=0 禁锁同一条口径）。
func validateOOSPayload(runID string, raw json.RawMessage) error {
	var payload evidence.OOSPayload
	if err := decodeEvidencePayload(raw, &payload); err != nil {
		return err
	}
	return invalidPayload(payload.Validate(runID))
}

// decodeEvidencePayload 把规范载荷解成契约类型。
//
// 类型不符（例如 `complete: "yes"`）按半成品处理：拒绝入账，不猜调用方想表达什么。
func decodeEvidencePayload(raw json.RawMessage, dst any) error {
	if err := json.Unmarshal(raw, dst); err != nil {
		return fmt.Errorf("%w: payload 与契约形状不符：%v", ErrInvalidInput, err)
	}
	return nil
}

// invalidPayload 把契约的纯校验错误归一成本仓哨兵（handler 据此回 400 invalid_params）。
func invalidPayload(err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%w: %v", ErrInvalidInput, err)
}

// validateSkillPayload 钉住技能证据的七项（ADR 0005 的 4）：
// 技能名 / 版本、锁定参数原字节 + hash、提交人、尝试次数、终态 + 错误码、
// 对端 core_run_id。
//
// `locked_params_raw` 必须是**字符串**而不是嵌套对象：原字节（含键序与数字文本）
// 只有字符串能保住；写成对象说明调用方已经重新编码过，「原样下发」的证据就没了。
// 同时要求 `locked_params_hash == sha256(canonical(locked_params_raw))`——两者
// 对不上就是「说是那次口径、其实不是」。
func validateSkillPayload(obj map[string]json.RawMessage) error {
	for _, key := range []string{
		"skill_name", "skill_version", "locked_params_raw", "locked_params_hash",
		"submitted_by", "core_run_id",
	} {
		if err := requireText(obj, key); err != nil {
			return err
		}
	}
	raw := textValue(obj, "locked_params_raw")
	if !json.Valid([]byte(raw)) {
		return fmt.Errorf("%w: locked_params_raw must hold the original JSON bytes as a string", ErrInvalidInput)
	}
	canonical, err := Canonicalize(json.RawMessage(raw))
	if err != nil {
		return fmt.Errorf("%w: locked_params_raw: %v", ErrInvalidInput, err)
	}
	if got := hashBytes(canonical); got != textValue(obj, "locked_params_hash") {
		return fmt.Errorf("%w: locked_params_hash %q does not match locked_params_raw (sha256 %q)",
			ErrInvalidInput, textValue(obj, "locked_params_hash"), got)
	}
	attempts, err := requireInt(obj, "attempts")
	if err != nil {
		return err
	}
	if attempts < 0 {
		return fmt.Errorf("%w: attempts must not be negative", ErrInvalidInput)
	}
	maxAttempts, err := requireInt(obj, "max_attempts")
	if err != nil {
		return err
	}
	if maxAttempts < 1 {
		return fmt.Errorf("%w: max_attempts must be positive", ErrInvalidInput)
	}
	// 证据行只在执行真正收尾时写：今天只有成功一种（result_status 可为
	// completed / invalid）。「还在跑」不该有终态证据。
	if got := textValue(obj, "status"); got != string(RunCompleted) {
		return fmt.Errorf("%w: status must be %q for skill evidence, got %q", ErrInvalidInput, RunCompleted, got)
	}
	switch got := ResultStatus(textValue(obj, "result_status")); got {
	case ResultCompleted, ResultInvalid:
	default:
		return fmt.Errorf("%w: result_status must be completed or invalid, got %q", ErrInvalidInput, got)
	}
	// error_code / failure_kind 允许为空串，但**键必须在**：读侧不用猜「没有」与
	// 「空」。成功证据上两者都是空串（错误码这条字段仍然回答「有没有错」）。
	if err := optionalText(obj, "error_code"); err != nil {
		return err
	}
	if err := optionalText(obj, "failure_kind"); err != nil {
		return err
	}
	return nil
}

// optionalText 要求键存在且是字符串（可为空串），用于「成功时为空」的字段。
func optionalText(obj map[string]json.RawMessage, key string) error {
	raw, ok := obj[key]
	if !ok {
		return fmt.Errorf("%w: %s is required (empty string when there is none)", ErrInvalidInput, key)
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return fmt.Errorf("%w: %s must be a string", ErrInvalidInput, key)
	}
	return nil
}

// validateReplayPayload 钉住 P1a② 的全部坐标：三 hash、data_version、数据集身份、
// 调用参数、seed，以及父子 run 关系的自洽（证据的主体就是子 run）。
func validateReplayPayload(runID, parentRunID string, obj map[string]json.RawMessage) error {
	if err := requireText(obj, "parent_run_id"); err != nil {
		return err
	}
	if got := textValue(obj, "parent_run_id"); got != parentRunID {
		return fmt.Errorf("%w: parent_run_id %q does not match evidence parent %q", ErrInvalidInput, got, parentRunID)
	}
	if err := requireText(obj, "child_run_id"); err != nil {
		return err
	}
	if got := textValue(obj, "child_run_id"); got != runID {
		return fmt.Errorf("%w: child_run_id %q does not match evidence run_id %q", ErrInvalidInput, got, runID)
	}
	for _, key := range []string{"run_spec_hash", "dataset_snapshot_hash", "data_version"} {
		if err := requireText(obj, key); err != nil {
			return err
		}
	}
	// risk_rules_hash 允许空串 = 未登记，但键必须在（读侧不用猜「没有」与「空」）。
	if _, ok := obj["risk_rules_hash"]; !ok {
		return fmt.Errorf("%w: risk_rules_hash is required", ErrInvalidInput)
	}
	if _, err := requireObject(obj, "dataset"); err != nil {
		return err
	}
	if _, err := requireObject(obj, "params"); err != nil {
		return err
	}
	if raw, ok := obj["seed"]; ok && string(raw) != "null" {
		f, err := numberValue(raw, "seed")
		if err != nil || f != math.Trunc(f) {
			return fmt.Errorf("%w: seed must be an integer or null", ErrInvalidInput)
		}
	}
	return nil
}

// validateCorrelationPayload 钉住 P1c 的调用坐标。
//
// `method_version` 是 **analytics 的口径标识**（threshold 语义随它变），缺了这条
// 证据就无法复现结论——所以它是必填，不是可选装饰。上游结论字段（如布尔判定）
// 不在本仓的必填清单里：它只随原文存在，本仓不读、不解释。
func validateCorrelationPayload(runID string, obj map[string]json.RawMessage) error {
	baselines, err := requireStringArray(obj, "baseline_run_ids")
	if err != nil {
		return err
	}
	if len(baselines) == 0 {
		return fmt.Errorf("%w: baseline_run_ids must not be empty", ErrInvalidInput)
	}
	if err := requireText(obj, "candidate_run_id"); err != nil {
		return err
	}
	if got := textValue(obj, "candidate_run_id"); got != runID {
		return fmt.Errorf("%w: candidate_run_id %q does not match evidence run_id %q", ErrInvalidInput, got, runID)
	}
	window, err := requireInt(obj, "window")
	if err != nil {
		return err
	}
	if window <= 0 {
		return fmt.Errorf("%w: window must be positive", ErrInvalidInput)
	}
	if err := requireNumber(obj, "threshold"); err != nil {
		return err
	}
	return requireText(obj, "method_version")
}

func requireText(obj map[string]json.RawMessage, key string) error {
	raw, ok := obj[key]
	if !ok {
		return fmt.Errorf("%w: %s is required", ErrInvalidInput, key)
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return fmt.Errorf("%w: %s must be a string", ErrInvalidInput, key)
	}
	if strings.TrimSpace(s) == "" {
		return fmt.Errorf("%w: %s must not be empty", ErrInvalidInput, key)
	}
	return nil
}

func textValue(obj map[string]json.RawMessage, key string) string {
	var s string
	// 已由 requireText 验过是本键存在且是字符串；这里失败只会返回空串。
	_ = json.Unmarshal(obj[key], &s)
	return s
}

func requireObject(obj map[string]json.RawMessage, key string) (map[string]json.RawMessage, error) {
	raw, ok := obj[key]
	if !ok {
		return nil, fmt.Errorf("%w: %s is required", ErrInvalidInput, key)
	}
	var nested map[string]json.RawMessage
	if err := json.Unmarshal(raw, &nested); err != nil || nested == nil {
		return nil, fmt.Errorf("%w: %s must be a JSON object", ErrInvalidInput, key)
	}
	return nested, nil
}

func requireStringArray(obj map[string]json.RawMessage, key string) ([]string, error) {
	raw, ok := obj[key]
	if !ok {
		return nil, fmt.Errorf("%w: %s is required", ErrInvalidInput, key)
	}
	var out []string
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("%w: %s must be an array of strings", ErrInvalidInput, key)
	}
	for _, s := range out {
		if strings.TrimSpace(s) == "" {
			return nil, fmt.Errorf("%w: %s must not contain empty ids", ErrInvalidInput, key)
		}
	}
	return out, nil
}

func requireInt(obj map[string]json.RawMessage, key string) (int64, error) {
	raw, ok := obj[key]
	if !ok {
		return 0, fmt.Errorf("%w: %s is required", ErrInvalidInput, key)
	}
	f, err := numberValue(raw, key)
	if err != nil {
		return 0, err
	}
	if f != math.Trunc(f) {
		return 0, fmt.Errorf("%w: %s must be an integer", ErrInvalidInput, key)
	}
	return int64(f), nil
}

func requireNumber(obj map[string]json.RawMessage, key string) error {
	raw, ok := obj[key]
	if !ok {
		return fmt.Errorf("%w: %s is required", ErrInvalidInput, key)
	}
	_, err := numberValue(raw, key)
	return err
}

// numberValue 只把 JSON **数字**认成数值：`"60"` / `true` / `null` 都拒绝。
//
// 直接解成 `json.Number` 会把 JSON 字符串也收进来（json.Number 的底层是 string），
// 那样 `"window":"60"` 会被当成合法窗口——契约是数字，不是「长得像数字」。
func numberValue(raw json.RawMessage, key string) (float64, error) {
	var v any
	err := json.Unmarshal(raw, &v)
	// 两种失败同一条报错：解析不了 / 不是数字，对外都是「这不是数字」。
	f, ok := v.(float64)
	if err != nil || !ok {
		return 0, fmt.Errorf("%w: %s must be a number", ErrInvalidInput, key)
	}
	return f, nil
}
