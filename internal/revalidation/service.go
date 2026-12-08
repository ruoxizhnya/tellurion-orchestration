package revalidation

// 八类再验证触发的评估与证据入账（V3 M3c T13，2026-12-08）。
//
// 边界（设计 §4.3 / §4.4 / §6 / §8.4 / §9.3 T13；D-5 / D-7）：
//   - **不判判据、不发明观测值**：八类触发各自的源由 core 的只读端点
//     `POST /api/paper/revalidation-sources`（core T13 腿）观测，本包只搬运结论、
//     复核形状、逐条入账。定义身份归 strategy、漂移判据归 analytics——读不到就是
//     `unavailable`，不替它们编一个「看起来对」的值。
//   - **只产事件，不改状态**：不写 `strategy.lifecycle_transitions`、不碰
//     `dual_run_specs.state` / promotion / `authority_switches`。载荷形状是
//     contracts `lifecycle.Trigger`，**没有 `to`**（设计 §4.3 规则 6）。
//   - **三态不折叠**：core 5xx / 传输错误 ⇒ 返回明确错误且**一行都不写**；
//     core 回 `unavailable` ⇒ 照实入账（state=unavailable + reason），**不得**当
//     `not_fired`（设计 §8.4）——「读不到」与「比过且相同」是两件事。
//   - **不建第二本账**：证据落在既有 `run.run_evidence(kind=revalidation_trigger)`，
//     主体是**策略定义**（`subject_kind=definition`），不新增第二张证据表（D-7）。
//
// 幂等键 = `(definition_hash, kind, source_ref, observed_at)`。算法里不含时钟、
// 不含随机数：同一输入（固定 observed_at）在任何进程、任何重启后都撞同一把键。

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/ruoxizhnya/tellurion-contracts/lifecycle"

	"tellurion-orchestration/internal/queue"
)

// wireTimeLayout 是 core 触发源的时刻口径（UTC、秒级、`Z` 结尾；跨仓冻结）。
const wireTimeLayout = "2006-01-02T15:04:05Z"

// frozenKinds 是八类的**冻结顺序**（响应 `sources` 必须逐位对应，跨仓冻结契约）。
var frozenKinds = []lifecycle.TriggerKind{
	lifecycle.TriggerSnapshotChanged,
	lifecycle.TriggerLabelChanged,
	lifecycle.TriggerDefinitionChanged,
	lifecycle.TriggerExecutionSemanticsChanged,
	lifecycle.TriggerDriftDetected,
	lifecycle.TriggerCostCapacityInvalid,
	lifecycle.TriggerDependencyUpgraded,
	lifecycle.TriggerDormantRestart,
}

// Baseline 是调用方登记的上轮口径（与 core wire 逐字段同名，本仓镜像形状——
// core 是应用仓，不可 import；全部字段可缺省，缺哪类即该类 `unavailable`）。
type Baseline struct {
	DatasetSnapshotHash    string `json:"dataset_snapshot_hash"`
	LabelVersion           string `json:"label_version"`
	ExecutionSemanticsHash string `json:"execution_semantics_hash"`
	CostModelRef           string `json:"cost_model_ref"`
	EngineVersion          string `json:"engine_version"`
	ContractsVersion       string `json:"contracts_version"`
	LastActivityAt         string `json:"last_activity_at"`
	// DormantAfterDays 是休眠判定天数；0 = 不判休眠（core 回 unavailable，不猜）。
	DormantAfterDays int `json:"dormant_after_days"`
}

// Target 是一次再验证评估请求的全部输入（HTTP 请求体，wire 形状）。
type Target struct {
	DefinitionHash string   `json:"definition_hash"`
	ObservedAt     string   `json:"observed_at,omitempty"`
	Baseline       Baseline `json:"baseline"`
}

// definitionHash 返回归一后的定义身份（校验已在 Validate 里做过）。
func (t Target) definitionHash() string { return strings.TrimSpace(t.DefinitionHash) }

// Validate 校验请求形状：身份 → 观测时刻 → 休眠天数。
//
// 顺序即优先级：身份不过就没有「评估谁」；观测时刻写错就无法复算同一份结论；
// 天数为负说明口径本身错了（0 是合法值 = 不判休眠）。
func (t Target) Validate() error {
	if !isLowerHex(t.DefinitionHash, 64) {
		return fmt.Errorf("%w: definition_hash=%q 必须是 64 位小写 hex", ErrInvalidRequest, t.DefinitionHash)
	}
	if strings.TrimSpace(t.ObservedAt) != "" {
		if _, err := parseWireTime(t.ObservedAt); err != nil {
			return fmt.Errorf("%w: observed_at：%v", ErrInvalidRequest, err)
		}
	}
	if t.Baseline.DormantAfterDays < 0 {
		return fmt.Errorf("%w: baseline.dormant_after_days=%d 不能为负（0 = 不判休眠）",
			ErrInvalidRequest, t.Baseline.DormantAfterDays)
	}
	return nil
}

// Source 是 core 响应里的一类源（wire 形状镜像）。
type Source struct {
	Kind string `json:"kind"`
	// State 三值闭集：fired / not_fired / unavailable。
	State string `json:"state"`
	// SourceRef 是可寻址坐标；core 对 unavailable 回空串（契约要求非空，故由本包补
	// 一条「被查询源」坐标，见 unavailableSourceRef）。
	SourceRef string `json:"source_ref"`
	// Reason 是读不到的原因；unavailable 必非空。
	Reason string `json:"reason"`
}

// Response 是 core 端点响应（wire 形状镜像；`sources` 恰好 8 条、顺序冻结）。
type Response struct {
	DefinitionHash string   `json:"definition_hash"`
	ObservedAt     string   `json:"observed_at"`
	Sources        []Source `json:"sources"`
}

// TriggerResult 是本次评估里一条触发的入账结果。
type TriggerResult struct {
	EvidenceID string            `json:"evidence_id"`
	Created    bool              `json:"created"`
	Trigger    lifecycle.Trigger `json:"trigger"`
}

// Result 是一次 Evaluate 的结果（顺序 = 八类冻结顺序）。
type Result struct {
	DefinitionHash string          `json:"definition_hash"`
	ObservedAt     string          `json:"observed_at"`
	Triggers       []TriggerResult `json:"triggers"`
}

// CreatedAny 报告本次是否有新行写入（HTTP 层据此选 201 / 200）。
func (r Result) CreatedAny() bool {
	for _, trigger := range r.Triggers {
		if trigger.Created {
			return true
		}
	}
	return false
}

// TriggerRead 是一条已入账触发的读面。
type TriggerRead struct {
	EvidenceID  string            `json:"evidence_id"`
	CreatedAt   time.Time         `json:"created_at"`
	PayloadHash string            `json:"payload_hash"`
	Trigger     lifecycle.Trigger `json:"trigger"`
}

// ListResult 是读面的响应体（无行 ⇒ 空数组，不是 404：这是列表读面）。
type ListResult struct {
	DefinitionHash string        `json:"definition_hash"`
	Triggers       []TriggerRead `json:"triggers"`
}

// Deps 是再验证服务的两个端口。
type Deps struct {
	// Source 打 core 的只读触发源；nil ⇒ Evaluate 回 ErrSourceUnwired（503）。
	// 读面（List）不依赖它。
	Source SourceReader
	// Evidence 是既有 `run.run_evidence` 的写入口（生产 = pgstore.Evidence）；
	// nil ⇒ 两个入口都回 ErrEvidenceUnwired。
	Evidence EvidenceStore
}

// Service 是八类再验证触发的评估与入账服务。
type Service struct {
	source   SourceReader
	evidence EvidenceStore
}

// New 构造服务（端口可缺省：对应能力运行期 fail-closed，不在构造期 panic）。
func New(deps Deps) *Service {
	return &Service{source: deps.Source, evidence: deps.Evidence}
}

// storedTrigger 是一行已入账触发的内部形状。
type storedTrigger struct {
	EvidenceID  string
	CreatedAt   time.Time
	PayloadHash string
	Trigger     lifecycle.Trigger
}

// Evaluate 触发一次评估并把八条触发全部入账。
//
// 判定顺序：
//  1. target 形状；
//  2. 按主体读既有 `revalidation_trigger` 行（主体 = 策略定义）；
//  3. **快速幂等读回**：请求给了 `observed_at`、且该时刻八类都已在账 ⇒ 直接返回既有
//     行（created=false），**不调 core、不写第二行**；
//  4. 调 core（5xx / 传输错误 ⇒ 返回错误，一行都不写）；
//  5. 复核响应（身份 / 条数 / 顺序 / 三态 / 坐标；任何一条不满足 ⇒ ErrSourceMismatch，
//     一行都不写）；
//  6. 逐条映射成 `lifecycle.Trigger` 并按 `(definition_hash, kind, source_ref,
//     observed_at)` 查重：命中返回既有行，未命中落一行。
//
// 并发的两个首次 Evaluate 都还没看到行时理论上可各写一行——幂等键只在应用层查重，
// 治它要另立「证据唯一索引」（本单不改表、不加约束）；台账如实登记为已知边界。
func (s *Service) Evaluate(ctx context.Context, target Target) (Result, error) {
	if err := target.Validate(); err != nil {
		return Result{}, err
	}
	if s.evidence == nil {
		return Result{}, fmt.Errorf("%w: evidence ledger is required", ErrEvidenceUnwired)
	}
	definition := target.definitionHash()
	existing, err := s.listTriggers(ctx, definition)
	if err != nil {
		return Result{}, err
	}
	if target.ObservedAt != "" {
		if result, ok := readBack(definition, target.ObservedAt, existing); ok {
			return result, nil
		}
	}
	if s.source == nil {
		return Result{}, fmt.Errorf("%w: core revalidation-sources endpoint is not configured", ErrSourceUnwired)
	}
	response, err := s.source.Observe(ctx, target)
	if err != nil {
		// core 不可用 / 拒绝 ⇒ 一行都不写：写一条「看起来跑过」的触发就是把
		// 「读不到」洗成「看过且没触发」（三态里最危险的那一折）。
		return Result{}, err
	}
	if err := validateResponse(target, response); err != nil {
		return Result{}, err
	}

	existingByKey := make(map[string]storedTrigger, len(existing))
	for _, stored := range existing {
		existingByKey[idempotencyKey(stored.Trigger)] = stored
	}

	triggers := make([]TriggerResult, 0, len(frozenKinds))
	for _, source := range response.Sources {
		trigger, err := buildTrigger(response, source)
		if err != nil {
			return Result{}, err
		}
		key := idempotencyKey(trigger)
		if prior, ok := existingByKey[key]; ok {
			triggers = append(triggers, TriggerResult{EvidenceID: prior.EvidenceID, Created: false, Trigger: prior.Trigger})
			continue
		}
		payload, err := json.Marshal(trigger)
		if err != nil {
			return Result{}, fmt.Errorf("%w: encode trigger payload: %v", ErrInvalidRequest, err)
		}
		record, err := s.evidence.SaveEvidence(ctx, &queue.EvidenceRecord{
			Kind:        queue.EvidenceKindRevalidationTrigger,
			SubjectKind: queue.SubjectKindDefinition,
			SubjectID:   definition,
			Payload:     payload,
		})
		if err != nil {
			return Result{}, err
		}
		existingByKey[key] = storedTrigger{
			EvidenceID:  record.EvidenceID,
			CreatedAt:   record.CreatedAt,
			PayloadHash: record.PayloadHash,
			Trigger:     trigger,
		}
		triggers = append(triggers, TriggerResult{EvidenceID: record.EvidenceID, Created: true, Trigger: trigger})
	}
	return Result{DefinitionHash: definition, ObservedAt: response.ObservedAt, Triggers: triggers}, nil
}

// List 按主体读回全部 `revalidation_trigger` 行（写入顺序升序；无行 = 空数组）。
func (s *Service) List(ctx context.Context, definitionHash string) (ListResult, error) {
	if s.evidence == nil {
		return ListResult{}, fmt.Errorf("%w: evidence ledger is required", ErrEvidenceUnwired)
	}
	definition := strings.TrimSpace(definitionHash)
	if !isLowerHex(definition, 64) {
		return ListResult{}, fmt.Errorf("%w: definition_hash=%q 必须是 64 位小写 hex", ErrInvalidRequest, definitionHash)
	}
	stored, err := s.listTriggers(ctx, definition)
	if err != nil {
		return ListResult{}, err
	}
	reads := make([]TriggerRead, 0, len(stored))
	for _, item := range stored {
		reads = append(reads, TriggerRead{
			EvidenceID:  item.EvidenceID,
			CreatedAt:   item.CreatedAt,
			PayloadHash: item.PayloadHash,
			Trigger:     item.Trigger,
		})
	}
	return ListResult{DefinitionHash: definition, Triggers: reads}, nil
}

// listTriggers 按主体读既有触发证据（`run_evidence` 没有「kind / 来源」列，过滤与
// 精确匹配只能在载荷里做——与五维监控同一条理由）。
func (s *Service) listTriggers(ctx context.Context, definition string) ([]storedTrigger, error) {
	records, err := s.evidence.ListEvidenceBySubject(ctx, queue.SubjectKindDefinition, definition)
	if err != nil {
		return nil, err
	}
	out := make([]storedTrigger, 0, len(records))
	for _, record := range records {
		if record == nil || record.Kind != queue.EvidenceKindRevalidationTrigger {
			continue
		}
		var trigger lifecycle.Trigger
		if err := json.Unmarshal(record.Payload, &trigger); err != nil {
			return nil, fmt.Errorf("%w: 既有证据 %s 的载荷读不出来：%v", ErrEvidenceUnreadable, record.EvidenceID, err)
		}
		out = append(out, storedTrigger{
			EvidenceID:  record.EvidenceID,
			CreatedAt:   record.CreatedAt,
			PayloadHash: record.PayloadHash,
			Trigger:     trigger,
		})
	}
	return out, nil
}

// readBack 是「固定 observed_at 的同一输入」的幂等读回：该时刻八类都在账才算命中。
//
// 判据只用 (definition_hash, observed_at) + 八类齐全：core 对同一输入逐字相等，
// 所以同一 observed_at 的八条就是同一次观测。缺任一类 ⇒ 不命中（交给 core 补齐）。
func readBack(definition, observedAt string, existing []storedTrigger) (Result, bool) {
	byKind := make(map[lifecycle.TriggerKind]storedTrigger, len(frozenKinds))
	for _, item := range existing {
		if item.Trigger.ObservedAt != observedAt {
			continue
		}
		byKind[item.Trigger.Kind] = item
	}
	if len(byKind) < len(frozenKinds) {
		return Result{}, false
	}
	triggers := make([]TriggerResult, 0, len(frozenKinds))
	for _, kind := range frozenKinds {
		item, ok := byKind[kind]
		if !ok {
			return Result{}, false
		}
		triggers = append(triggers, TriggerResult{EvidenceID: item.EvidenceID, Created: false, Trigger: item.Trigger})
	}
	return Result{DefinitionHash: definition, ObservedAt: observedAt, Triggers: triggers}, true
}

// validateResponse 复核 core 响应（fail-closed：任何一条不满足都一行不写）。
//
// 判据（全部在 service 里做，source_http 只负责严格解码与状态码分类）：
//   - `definition_hash` 与请求一致；`observed_at` 可解析且（若请求给了）逐字相等；
//   - `sources` **恰好 8 条**、顺序等于冻结顺序、kind 不重不漏（顺序即闭集判据）；
//   - state 三值闭集；`unavailable` ⇒ reason 非空且 source_ref 为空；
//     `fired` / `not_fired` ⇒ source_ref 必须 `scheme://` 可寻址。
func validateResponse(target Target, response Response) error {
	if response.DefinitionHash != target.definitionHash() {
		return fmt.Errorf("%w: core 响应 definition_hash=%q，本次请求是 %q",
			ErrSourceMismatch, response.DefinitionHash, target.definitionHash())
	}
	if _, err := parseWireTime(response.ObservedAt); err != nil {
		return fmt.Errorf("%w: core 响应 observed_at：%v", ErrSourceMismatch, err)
	}
	if target.ObservedAt != "" && response.ObservedAt != target.ObservedAt {
		return fmt.Errorf("%w: core 响应 observed_at=%q 与请求 %q 不一致（同一输入必须逐字相等）",
			ErrSourceMismatch, response.ObservedAt, target.ObservedAt)
	}
	if len(response.Sources) != len(frozenKinds) {
		return fmt.Errorf("%w: core 响应 sources=%d 条，必须恰好 %d 条（缺类不得当 unavailable 补）",
			ErrSourceMismatch, len(response.Sources), len(frozenKinds))
	}
	for i, want := range frozenKinds {
		source := response.Sources[i]
		if source.Kind != string(want) {
			return fmt.Errorf("%w: sources[%d].kind=%q，冻结顺序要求 %q",
				ErrSourceMismatch, i, source.Kind, want)
		}
		switch lifecycle.TriggerStatus(source.State) {
		case lifecycle.TriggerFired, lifecycle.TriggerNotFired:
			if !isAddressable(source.SourceRef) {
				return fmt.Errorf("%w: sources[%d]（%s）state=%q 但 source_ref=%q 不是可寻址坐标",
					ErrSourceMismatch, i, want, source.State, source.SourceRef)
			}
		case lifecycle.TriggerUnavailable:
			if strings.TrimSpace(source.Reason) == "" {
				return fmt.Errorf("%w: sources[%d]（%s）state=unavailable 但 reason 为空（读不到必须说明为什么）",
					ErrSourceMismatch, i, want)
			}
			if strings.TrimSpace(source.SourceRef) != "" {
				return fmt.Errorf("%w: sources[%d]（%s）state=unavailable 却带了 source_ref=%q（没有可指的观测）",
					ErrSourceMismatch, i, want, source.SourceRef)
			}
		default:
			return fmt.Errorf("%w: sources[%d]（%s）state=%q 不在三值内（fired / not_fired / unavailable）",
				ErrSourceMismatch, i, want, source.State)
		}
	}
	return nil
}

// buildTrigger 把一条 core 源映射成 `lifecycle.Trigger`（含派生指纹与自检）。
func buildTrigger(response Response, source Source) (lifecycle.Trigger, error) {
	ref := source.SourceRef
	if lifecycle.TriggerStatus(source.State) == lifecycle.TriggerUnavailable {
		ref = unavailableSourceRef(response.DefinitionHash, source.Kind)
	}
	trigger := lifecycle.Trigger{
		TriggerID:      queue.NewRunID(),
		DefinitionHash: response.DefinitionHash,
		Kind:           lifecycle.TriggerKind(source.Kind),
		State:          lifecycle.TriggerStatus(source.State),
		SourceRef:      ref,
		ObservedAt:     response.ObservedAt,
		Reason:         source.Reason,
	}
	hash, err := trigger.ComputeHash()
	if err != nil {
		return lifecycle.Trigger{}, fmt.Errorf("%w: compute trigger hash: %v", ErrSourceMismatch, err)
	}
	trigger.TriggerHash = hash
	if err := trigger.Validate(); err != nil {
		return lifecycle.Trigger{}, fmt.Errorf("%w: %v", ErrSourceMismatch, err)
	}
	return trigger, nil
}

// unavailableSourceRef 是 `unavailable` 一行的「被查询源」坐标。
//
// 这不是**观测值**坐标——core 对本类读不到时 wire 上回空串（没有可指的观测），而
// 契约 `lifecycle.Trigger` 要求 `source_ref` 永远非空可寻址。这里填的是
// 「查询了哪个源却读不到」的确定性坐标：同一 (definition, kind) 每次逐字相等，
// 事后可复核「当时问的是哪个源」，且与观测值坐标（scheme 不同）不会混淆。
func unavailableSourceRef(definition, kind string) string {
	return "revalidation://core/paper-sources/" + definition + "/" + kind
}

// idempotencyKey 是幂等键 `(definition_hash, kind, source_ref, observed_at)` 的编码。
//
// 用 NUL 分隔，避免「定义身份 / kind / 坐标 / 时刻」拼接歧义；键里不含时钟、不含
// 随机数（`trigger_id` 与 `trigger_hash` 都不参与）。
func idempotencyKey(trigger lifecycle.Trigger) string {
	return strings.Join([]string{
		trigger.DefinitionHash,
		string(trigger.Kind),
		trigger.SourceRef,
		trigger.ObservedAt,
	}, "\x00")
}

// parseWireTime 解析 wire 时间（UTC、秒级、`Z` 结尾；不接受时区偏移与小数秒）。
func parseWireTime(value string) (time.Time, error) {
	parsed, err := time.Parse(wireTimeLayout, value)
	if err != nil || parsed.UTC().Format(wireTimeLayout) != value {
		return time.Time{}, fmt.Errorf("%q 不是 RFC3339 UTC 秒级时间（形如 2026-12-08T09:00:00Z）", value)
	}
	return parsed, nil
}

// isAddressable 报告引用是 `scheme://<位置>`（scheme 小写、`://` 之后非空）。
func isAddressable(ref string) bool {
	trimmed := strings.TrimSpace(ref)
	scheme, rest, ok := strings.Cut(trimmed, "://")
	if !ok || scheme == "" || rest == "" {
		return false
	}
	for i := 0; i < len(scheme); i++ {
		c := scheme[i]
		switch {
		case c >= 'a' && c <= 'z':
		case i > 0 && c >= '0' && c <= '9':
		case i > 0 && (c == '+' || c == '-' || c == '.'):
		default:
			return false
		}
	}
	return true
}

// isLowerHex 报告 s 是否是定长小写 hex 串。
func isLowerHex(s string, length int) bool {
	if len(s) != length {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}
