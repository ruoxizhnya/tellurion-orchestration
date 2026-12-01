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
//   - **必须指向真实 run**：`run_id` 外键（内存实现在写入前显式查），没有主体的
//     证据就是一段无主文本。

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"time"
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
	EvidenceKindShadow EvidenceKind = "shadow"
)

// EvidenceRecord 是 `run.run_evidence` 的一行。
//
// `Payload` 是结构化坐标（canonical JSON），`Response` 是上游响应原文（原字节，
// 只对 correlation 有值）。两者分开存：前者是身份，后者是证据本体，混在一起会让
// 「重编码后的响应」冒充原文。
type EvidenceRecord struct {
	EvidenceID   string          `json:"evidence_id"`
	Kind         EvidenceKind    `json:"kind"`
	RunID        string          `json:"run_id"`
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
	ListEvidence(ctx context.Context, runID string) ([]*EvidenceRecord, error)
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
	if strings.TrimSpace(rec.RunID) == "" {
		return fmt.Errorf("%w: run_id is required", ErrInvalidInput)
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
	if err := validateEvidencePayload(rec.Kind, rec.RunID, rec.ParentRunID, obj); err != nil {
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

// validateEvidencePayload 按 kind 校验必填坐标。
func validateEvidencePayload(kind EvidenceKind, runID, parentRunID string, obj map[string]json.RawMessage) error {
	switch kind {
	case EvidenceKindReplay:
		return validateReplayPayload(runID, parentRunID, obj)
	case EvidenceKindCorrelation:
		return validateCorrelationPayload(runID, obj)
	case EvidenceKindReuse:
		return validateReusePayload(runID, obj)
	case EvidenceKindReuseConflict:
		return validateReuseConflictPayload(obj)
	case EvidenceKindShadow:
		return validateShadowPayload(runID, obj)
	default:
		return fmt.Errorf("%w: unknown evidence kind %q", ErrInvalidInput, kind)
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
