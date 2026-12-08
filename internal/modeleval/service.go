// Package modeleval 是 V3.0 M4 T3 在 orchestration 的编排腿：模型评估的**预注册闸**、
// **试验计数**与**证据入账**。
//
// 三条边界（设计 `v3-0-m4-implementation-design.md` §2.1 / §5.4 / §7 / D-3 / D-7）：
//
//  1. **不重算指标**（ADR-048）：确定性基线与实际指标归 core，扣费后增量报告归
//     analytics；本包只接受调用方（两者产物）注入的数值，一个指标都不算。
//  2. **不建第二本账**：预注册（对照口径 / 主指标 / 成本 / 停止规则）直接读既有
//     `run.research_protocols`；试验计数直接追加既有 `run.research_trials`；结论证据
//     落既有 `run.run_evidence(kind=model_evaluation)`。
//  3. **无预注册协议不得评估**：协议读不回 ⇒ 拒；`baseline_ref` / `protocol_ref`
//     缺一 ⇒ 拒（判据在契约 `model.ModelEvaluation.Validate` 与这里的协议闸两处，
//     库侧再封闭一次 kind 词表）。
//
// 「调度」在本包的表现是一条**显式入口** `Service.Evaluate`：一条评估 = 一次预注册闸
// → 一次计数 → 一条证据。谁在什么时机调它（人工 / 后续的批量调度器）不改变这条链路
// 的判据；本仓不引入「自动取数」的旁路，因为对端（analytics 的增量报告端点）尚未发布，
// 编一个取不到数的客户端只会造出无法验证的路径。
package modeleval

// 说明：本文件只定义 port 装配与校验顺序，不持有状态、不读时钟之外的外部依赖。

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	cmodel "github.com/ruoxizhnya/tellurion-contracts/model"

	"tellurion-orchestration/internal/queue"
	"tellurion-orchestration/internal/research"
)

// 哨兵错误（调用方 / HTTP 层据此折状态码；新增的错误一律先在这里点名）。
var (
	// ErrProtocolRefRequired：协议坐标缺失（protocol_id + version）。没有协议就没有对照口径。
	ErrProtocolRefRequired = errors.New("modeleval: protocol_id and version are required")
	// ErrProtocolNotPreregistered：协议在 `run.research_protocols` 里读不回。
	// 无预注册 ⇒ 不得评估（设计 §5.4 规则 1）。
	ErrProtocolNotPreregistered = errors.New("modeleval: the protocol is not registered in run.research_protocols")
	// ErrBaselineRefRequired：请求与协议都没有 baseline_ref。没有基线就没有「相对谁」。
	ErrBaselineRefRequired = errors.New("modeleval: baseline_ref is required (request or the frozen protocol)")
	// ErrInvalidEvaluation：评估形状不合法（契约 `model.ModelEvaluation.Validate` 的判据）。
	// 注意它与 ErrProtocolNotPreregistered 的分界：前者是「形状不对」，后者是「没有预注册」。
	ErrInvalidEvaluation = errors.New("modeleval: the evaluation is not a valid model.ModelEvaluation")
	// ErrTrialBudgetExhausted：冻结协议的 attempt 预算已用完。
	ErrTrialBudgetExhausted = errors.New("modeleval: trial budget of the frozen protocol is exhausted")
	// ErrDependencyUnavailable：装配缺件（研究主账 / 证据门未注入）。
	ErrDependencyUnavailable = errors.New("modeleval: research ledger or evidence store is not configured")
)

// Deps 是服务的最小装配。两项都必填（缺一件就 fail-closed，不静默退回内存实现）。
type Deps struct {
	// Research 是协议主账（读冻结协议 + 追加试验行 + 计数）。
	Research research.Store
	// Evidence 是 `run.run_evidence` 的写入门。
	Evidence queue.EvidenceStore
	// Now 返回当前时间（默认 time.Now，统一 UTC）。
	Now func() time.Time
	// NewID 生成 32 位小写 hex（评估 id；测试可注入固定值）。
	NewID func() string
}

// Service 是模型评估的编排入口。
type Service struct {
	d Deps
}

// New 构造 service。缺件不 panic：每次调用都会返回 ErrDependencyUnavailable，
// 让装配错误在**第一次调用**上显形，而不是在启动期把进程打死（本包可能被可选装配）。
func New(d Deps) *Service {
	if d.Now == nil {
		d.Now = time.Now
	}
	if d.NewID == nil {
		d.NewID = newID
	}
	return &Service{d: d}
}

// newID 生成 32 位小写 hex（与 trial id / 证据 id 同形）。
func newID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return hex.EncodeToString([]byte(fmt.Sprintf("%016x%016x", time.Now().UnixNano(), 1)))
	}
	return hex.EncodeToString(b[:])
}

// Request 是一次评估的入参。
//
// 字段全部是**调用方注入的事实**：制品身份（strategy 产出）、预注册协议坐标、
// 基线坐标、策略定义身份（trial 行绑账用）、OOS 指标与扣费后增量（core / analytics
// 产物）。本包不产生其中任何一个，也不重算它们。
type Request struct {
	// EvalID 为空 = 由服务生成；非空 = 调用方给定（32 位小写 hex，契约同口径）。
	EvalID string
	// ArtifactHash 是被评估制品的身份（64 位小写 hex）。
	ArtifactHash string
	// ProtocolID / ProtocolVersion 定位预先冻结的研究协议（必填）。
	ProtocolID      string
	ProtocolVersion string
	// BaselineRef 是本次评估**实际对比的基线坐标**（`scheme://...`，必填）。
	//
	// 它与协议里的 `baseline_ref`（版本化口径引用，如 `core.walkforward.metrics/v1`）
	// 是两件事：后者说「基线口径是哪一版」，前者说「跟哪一次基线比」。缺坐标即拒——
	// 没有基线就没有「相对谁」，结论无法复核。
	BaselineRef string
	// DefinitionHash 是本条评估绑定的策略定义身份（trial 行按它分账）。
	DefinitionHash string
	// OOSMetrics 是样本外指标（按 name 升序且不重复；空集写成 `[]`）。
	OOSMetrics []cmodel.OOSMetric
	// NetOfCostIncrement 是相对基线的扣费后增量（nil = 未判定，不折 0）。
	NetOfCostIncrement *float64
	// Verdict 是四值裁决。
	Verdict cmodel.Verdict
	// Reason 是裁决理由（`inconclusive` / `unavailable` 必填）。
	Reason string
}

// Result 是一次评估的落账结果。
type Result struct {
	// Evaluation 是入账的评估结论（含派生 content_hash）。
	Evaluation cmodel.ModelEvaluation
	// EvidenceID 是落库的证据行 id（= Evaluation.EvalID：评估与证据是同一份事实）。
	EvidenceID string
	// Trial 是追加到 `run.research_trials` 的那一行（计数凭证）。
	Trial research.Trial
}

// Evaluate 走完「预注册闸 → 计数 → 证据」三步，任何一步失败都不写半条结论。
//
// 校验顺序是刻意的（先便宜后昂贵，且所有失败都在第一个写操作之前）：
//  1. 装配与协议坐标；2. 冻结协议读回；3. 基线（请求 → 协议）；4. 定义身份；
//  5. 评估形状（契约 Validate）；6. 预算与 attempt；7. 落证据；8. 追加 trial。
func (s *Service) Evaluate(ctx context.Context, req Request) (*Result, error) {
	if s.d.Research == nil || s.d.Evidence == nil {
		return nil, ErrDependencyUnavailable
	}
	protocolID := strings.TrimSpace(req.ProtocolID)
	version := strings.TrimSpace(req.ProtocolVersion)
	if protocolID == "" || version == "" {
		return nil, ErrProtocolRefRequired
	}
	proto, err := s.d.Research.GetProtocol(ctx, protocolID, version)
	if err != nil {
		if errors.Is(err, research.ErrNotFound) {
			return nil, fmt.Errorf("%w: %s/%s", ErrProtocolNotPreregistered, protocolID, version)
		}
		return nil, err
	}

	baseline := strings.TrimSpace(req.BaselineRef)
	if baseline == "" {
		// 协议的 `baseline_ref` 是**版本化口径引用**（如 `core.walkforward.metrics/v1`），
		// 不是「跟哪一次基线比」的坐标；把它塞进评估载荷会被契约的 `scheme://`
		// 可寻址判据拒。两者都不能互相顶替，所以这里要求显式坐标。
		return nil, ErrBaselineRefRequired
	}

	if err := research.ValidateDefinitionHash(req.DefinitionHash); err != nil {
		return nil, err
	}
	definitionHash := strings.TrimSpace(req.DefinitionHash)

	evaluation, err := s.buildEvaluation(req, baseline, protocolID, version)
	if err != nil {
		return nil, err
	}

	attempts, err := s.d.Research.CountAttempts(ctx, proto.ContentHash)
	if err != nil {
		return nil, err
	}
	if attempts+1 > proto.Protocol.TrialBudget.MaxTrials {
		return nil, fmt.Errorf("%w: %d attempt(s) recorded, budget %d",
			ErrTrialBudgetExhausted, attempts, proto.Protocol.TrialBudget.MaxTrials)
	}

	// 结论先落账、计数随后：证据写失败时不留一条「计过数却没结论」的行。
	payload, err := json.Marshal(evaluation)
	if err != nil {
		return nil, fmt.Errorf("%w: encode evaluation: %v", ErrInvalidEvaluation, err)
	}
	saved, err := s.d.Evidence.SaveEvidence(ctx, &queue.EvidenceRecord{
		EvidenceID:  evaluation.EvalID,
		Kind:        queue.EvidenceKindModelEvaluation,
		SubjectKind: queue.SubjectKindDefinition,
		SubjectID:   definitionHash,
		Payload:     payload,
	})
	if err != nil {
		return nil, err
	}

	trial := research.Trial{
		ProtocolHash:    proto.ContentHash,
		ProtocolID:      proto.ProtocolID,
		ProtocolVersion: proto.Version,
		TrialID:         s.d.NewID(),
		Attempt:         attempts + 1,
		DefinitionHash:  definitionHash,
		Status:          trialStatus(evaluation.Verdict),
		Reason:          evaluation.Reason,
		CreatedAt:       s.d.Now().UTC(),
	}
	if _, err := s.d.Research.AppendTrial(ctx, trial); err != nil {
		// 证据已经入账：错误原样上报（不吞），调用方据此重试或人工核对；
		// 不在这里「补写」计数——那会让同一条结论占两个 attempt。
		return nil, err
	}
	return &Result{Evaluation: evaluation, EvidenceID: saved.EvidenceID, Trial: trial}, nil
}

// buildEvaluation 组装并校验评估结论（指纹由契约唯一实现派生，本仓不自报）。
func (s *Service) buildEvaluation(req Request, baseline, protocolID, version string) (cmodel.ModelEvaluation, error) {
	evalID := strings.TrimSpace(req.EvalID)
	if evalID == "" {
		evalID = s.d.NewID()
	}
	metrics := req.OOSMetrics
	if metrics == nil {
		// 契约要求空集写成 `[]`：nil 在 wire 上是 null，对端会把「空」读成「没上报」。
		metrics = []cmodel.OOSMetric{}
	}
	evaluation := cmodel.ModelEvaluation{
		EvalID:             evalID,
		ArtifactHash:       strings.TrimSpace(req.ArtifactHash),
		BaselineRef:        baseline,
		ProtocolRef:        protocolCoordinate(protocolID, version),
		OOSMetrics:         metrics,
		NetOfCostIncrement: req.NetOfCostIncrement,
		Verdict:            req.Verdict,
		Reason:             req.Reason,
	}
	hash, err := evaluation.ComputeContentHash()
	if err != nil {
		return cmodel.ModelEvaluation{}, fmt.Errorf("%w: %v", ErrInvalidEvaluation, err)
	}
	evaluation.ContentHash = hash
	if err := evaluation.Validate(); err != nil {
		return cmodel.ModelEvaluation{}, fmt.Errorf("%w: %v", ErrInvalidEvaluation, err)
	}
	return evaluation, nil
}

// protocolCoordinate 是预注册协议的可寻址坐标（评估载荷里的 `protocol_ref`）。
//
// 形状与 M2 ForwardPaper 的 `protocol_ref` 同一条先例（`research://protocols/<id>/<version>`）：
// 本仓不发明第二套坐标语法，也不接受调用方自报（坐标由本次读回的协议决定）。
func protocolCoordinate(protocolID, version string) string {
	return "research://protocols/" + protocolID + "/" + version
}

// trialStatus 把四值裁决映射回既有研究结论词表（`run.research_trials.status`）。
//
// `unavailable`（输入读不到）映射成 `environment_failed`：那是依赖故障，**不是**策略
// 失败；折成 failed 会让成功率统计把「没打通」算成「策略不行」。
func trialStatus(verdict cmodel.Verdict) string {
	switch verdict {
	case cmodel.VerdictPassed:
		return research.StatusPassed
	case cmodel.VerdictFailed:
		return research.StatusFailed
	case cmodel.VerdictUnavailable:
		return research.StatusEnvironmentFailed
	default:
		return research.StatusInconclusive
	}
}
