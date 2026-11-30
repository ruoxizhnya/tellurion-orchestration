package plan

// ORCH-V2-P1A-REPLAY-JOB：重放的**规划**腿（P1a② 的可执行载体）。
//
// 它只做两件事：把「既有 run_spec + 数据集身份」折成一条完整子 run 请求（原样
// 不改一个字段），并算出这次重放的证据坐标（三 hash + data_version + 数据集
// 身份 + 调用参数 + seed）。**不比较结果、不下结论**：同一份冻结输入重放两次
// 是否逐位一致，由调用方拿两份证据比对，本层不判定（docs/ARCHITECTURE.md §9
// 的三条边界与 `plan.go` 同源）。
//
// 边界（v2 目标 §4）：hash 语义归 `tellurion`，数据集版本语义归 `tellurion-data`；
// 本层只把调用方给的坐标原样写进证据，不重算、不解释。

import (
	"bytes"
	"encoding/json"
	"strconv"
	"strings"

	"tellurion-orchestration/internal/queue"
)

// ReplayDataset 是重放所钉住的数据集身份。
//
// `SnapshotHash` 与 `DataVersion` 是 P1a② 判据的两维（ODR-075 D2：同一
// `dataset_snapshot_hash` + 同一 `run_spec_hash` + 同一 seed ⇒ 同一冻结输入）；
// `Identity` 是数据集身份本身（票池 / 区间 / 频率……），原样保留、不解释。
//
// `DataVersion` 的语义归 tellurion-data（2026-11-30 起为内容派生文本
// `<freq>:<水位>+n=<行数>#c=<内容指纹>`，改行即变）。本仓**只原样存**：不解析、
// 不比较、不参与判定——判定只吃三 hash + seed，否则本仓就成了第二套版本口径。
type ReplayDataset struct {
	SnapshotHash string          `json:"snapshot_hash"`
	DataVersion  string          `json:"data_version"`
	Identity     json.RawMessage `json:"identity,omitempty"`
}

// ReplayRequest 是重放提交的入参（`POST /api/runs/replays` 的本地 DTO）。
//
// 刻意**没有**幂等键：重放的意义就是「同参数可被再次提交」（工单 ④），同一份
// `run_spec` 提交两次必须产生两条任务与两条证据。旧 run 的身份由
// `ParentRunID` 显式给出，本层不校验它是否存在——跨环境重放（原 run 不在本库）
// 是合法场景，证据只对子 run 立外键。
type ReplayRequest struct {
	ParentRunID   string          `json:"parent_run_id"`
	RunSpec       json.RawMessage `json:"run_spec"`
	Dataset       ReplayDataset   `json:"dataset"`
	RiskRulesHash string          `json:"risk_rules_hash,omitempty"`
	Params        json.RawMessage `json:"params,omitempty"`
}

// ReplayEvidence 是一次重放的证据坐标。
//
// `RiskRulesHash` 允许空串 = 未登记（与 `run_artifacts` 同口径，QT-42 X3b 之前），
// 不是「无规则」的假值。
type ReplayEvidence struct {
	ParentRunID         string
	ChildRunID          string
	RunSpecHash         string
	DatasetSnapshotHash string
	RiskRulesHash       string
	DataVersion         string
	Dataset             json.RawMessage
	Params              json.RawMessage
	Seed                *int64
}

// FrozenInput 是 P1a② 的「同一冻结输入」判据载体（ODR-075 D2 定稿）。
//
// 三个分量缺一不可：`run_spec_hash`（全部决定性输入）、`dataset_snapshot_hash`
// （数据版本相同即代表快照相同）、`seed`（批式策略没有 seed 时为空，两个空 seed
// 判同）。本仓只**携带**这个判据，不拿它裁决结果是否一致。
type FrozenInput struct {
	RunSpecHash         string
	DatasetSnapshotHash string
	Seed                *int64
}

// Same 报告两份证据是否指同一份冻结输入。
func (f FrozenInput) Same(other FrozenInput) bool {
	if f.RunSpecHash != other.RunSpecHash || f.DatasetSnapshotHash != other.DatasetSnapshotHash {
		return false
	}
	switch {
	case f.Seed == nil && other.Seed == nil:
		return true
	case f.Seed == nil || other.Seed == nil:
		return false
	default:
		return *f.Seed == *other.Seed
	}
}

// ReplayPlan 是展开后的重放计划：子 run 请求 + 证据坐标（子 run 尚未入队）。
type ReplayPlan struct {
	// ChildRequest 是**原样**的既有 run_spec（canonical 字节），直接交给 JobQueue。
	ChildRequest json.RawMessage
	// Evidence 是证据坐标；`ChildRunID` 在入队后由 WithChild 补上。
	Evidence ReplayEvidence
}

// FrozenInput 返回本计划的冻结输入判据。
func (p *ReplayPlan) FrozenInput() FrozenInput { return p.Evidence.FrozenInput() }

// WithChild 返回补上子 run id 的证据副本（不改原值：证据一旦写进库就不该被后来的
// 调用改到）。
func (e ReplayEvidence) WithChild(childRunID string) ReplayEvidence {
	e.ChildRunID = childRunID
	return e
}

// FrozenInput 返回本证据的冻结输入判据。
func (e ReplayEvidence) FrozenInput() FrozenInput {
	return FrozenInput{RunSpecHash: e.RunSpecHash, DatasetSnapshotHash: e.DatasetSnapshotHash, Seed: e.Seed}
}

// BuildReplayPlan 校验入参并展开重放计划。
//
// 入参只有「既有 run_spec + 数据集身份」两个必填面：`run_spec` 必须是 JSON 对象
// （重放不是重新调参），`dataset.snapshot_hash` 与 `dataset.data_version` 必须
// 非空（否则证据坐标缺一维，P1a② 无法判定）。`dataset.identity` / `params` 缺省
// 归一成 `{}`，读侧不用区分「没写」与「空」。
func BuildReplayPlan(req ReplayRequest) (*ReplayPlan, error) {
	if strings.TrimSpace(req.ParentRunID) == "" {
		return nil, invalidf("parent_run_id is required")
	}
	if len(bytes.TrimSpace(req.RunSpec)) == 0 {
		return nil, invalidf("run_spec is required")
	}
	obj, err := RunSpecObject(req.RunSpec)
	if err != nil {
		// 不透传 RunSpecObject 的原文：这一层的字段名是 wire 名（`run_spec`），
		// 报文点名要与 REST 请求体一致，调用方才知道改哪一格。
		return nil, invalidf("run_spec must be a JSON object")
	}
	canonical, hash, err := queue.CanonicalWithHash(req.RunSpec)
	if err != nil {
		return nil, invalidf("run_spec cannot be canonicalized: %v", err)
	}
	if strings.TrimSpace(req.Dataset.SnapshotHash) == "" {
		return nil, invalidf("dataset.snapshot_hash is required")
	}
	if strings.TrimSpace(req.Dataset.DataVersion) == "" {
		return nil, invalidf("dataset.data_version is required")
	}
	identity, err := objectOrDefault(req.Dataset.Identity, "dataset.identity")
	if err != nil {
		return nil, err
	}
	params, err := objectOrDefault(req.Params, "params")
	if err != nil {
		return nil, err
	}

	return &ReplayPlan{
		ChildRequest: canonical,
		Evidence: ReplayEvidence{
			ParentRunID:         req.ParentRunID,
			RunSpecHash:         hash,
			DatasetSnapshotHash: req.Dataset.SnapshotHash,
			RiskRulesHash:       req.RiskRulesHash,
			DataVersion:         req.Dataset.DataVersion,
			Dataset:             identity,
			Params:              params,
			Seed:                seedOf(obj),
		},
	}, nil
}

// Payload 把证据坐标折成落库的 canonical JSON（`run.run_evidence.payload`）。
//
// `child_run_id` 必填：证据必须指向一条真实 run（表侧还有外键兜底），否则它就是
// 一段没有主体的审计文本。
func (e ReplayEvidence) Payload() (json.RawMessage, error) {
	if strings.TrimSpace(e.ChildRunID) == "" {
		return nil, invalidf("child_run_id is required before evidence can be written")
	}
	dataset, err := objectOrDefault(e.Dataset, "dataset.identity")
	if err != nil {
		return nil, err
	}
	params, err := objectOrDefault(e.Params, "params")
	if err != nil {
		return nil, err
	}
	doc := struct {
		ParentRunID         string          `json:"parent_run_id"`
		ChildRunID          string          `json:"child_run_id"`
		RunSpecHash         string          `json:"run_spec_hash"`
		DatasetSnapshotHash string          `json:"dataset_snapshot_hash"`
		RiskRulesHash       string          `json:"risk_rules_hash"`
		DataVersion         string          `json:"data_version"`
		Dataset             json.RawMessage `json:"dataset"`
		Params              json.RawMessage `json:"params"`
		Seed                *int64          `json:"seed"`
	}{
		ParentRunID:         e.ParentRunID,
		ChildRunID:          e.ChildRunID,
		RunSpecHash:         e.RunSpecHash,
		DatasetSnapshotHash: e.DatasetSnapshotHash,
		RiskRulesHash:       e.RiskRulesHash,
		DataVersion:         e.DataVersion,
		Dataset:             dataset,
		Params:              params,
		Seed:                e.Seed,
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		return nil, invalidf("replay evidence cannot be encoded: %v", err)
	}
	return queue.Canonicalize(raw)
}

// objectOrDefault 把可选 JSON 归一到「对象或空对象」。
//
// 非对象（数组 / 标量 / null）一律拒绝：证据坐标里的这两项是**调用方声明的
// 身份文本**，形状不对就不是同一份输入，静默包一层只会让 hash 失去意义。
func objectOrDefault(raw json.RawMessage, name string) (json.RawMessage, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return json.RawMessage(`{}`), nil
	}
	canonical, err := queue.Canonicalize(raw)
	if err != nil {
		return nil, invalidf("%s must be a JSON object: %v", name, err)
	}
	// canonical 是紧凑字节：首字节不是 `{` 就不是对象（null 也在这里被拒）。
	if canonical[0] != '{' {
		return nil, invalidf("%s must be a JSON object", name)
	}
	return canonical, nil
}

// seedOf 从 run_spec 顶层取 `seed`（P1a② 判据的第三维）。
//
// 只接受整数：非整数 / 非数字的 seed 不出现在判据里（RunSpec 的取值校验归 core，
// 本层不发明第二套错误）。缺失 = nil，与「没有 seed」同义。
func seedOf(runSpec map[string]json.RawMessage) *int64 {
	raw, ok := runSpec["seed"]
	if !ok {
		return nil
	}
	var num json.Number
	if err := json.Unmarshal(raw, &num); err != nil {
		return nil
	}
	v, err := strconv.ParseInt(num.String(), 10, 64)
	if err != nil {
		return nil
	}
	return &v
}
