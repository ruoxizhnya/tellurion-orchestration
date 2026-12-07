package research

// 协议主账的 service：登记、冻结、replay、计数与结论读取。
//
// 它只做编排面该做的事：校验、身份、幂等、计数、把冻结协议折成既有
// `parents.SubmitWalkForward` 的入参。切窗、窗锁签发、子 run 执行、指标计算
// 全部在 plan / parents / core —— 本包一个都不复制（设计 §5 / §8 步骤 2）。

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/ruoxizhnya/tellurion-contracts/evidence"

	"tellurion-orchestration/internal/plan"
	"tellurion-orchestration/internal/queue"
)

// Resolver 读 owner 仓的对象身份（data 的 UniverseSpec / analytics 的 LabelSpec）。
//
// 契约级 httptest 夹具就是它的实现（M0 真实联调前）。返回：
//   - nil：id/version/content_hash 三者与 owner 当前版本一致；
//   - ErrRefNotFound：owner 读不回该身份；
//   - ErrRefHashMismatch：身份存在但 content_hash 不同（引用漂移）。
//
// 实现不得用「最新版本」隐式解析（设计 §3.4）：版本是显式坐标。
type Resolver interface {
	Resolve(ctx context.Context, kind string, ref ObjectRef) error
}

// Owner 种类（Resolver 的 kind 参数）。
const (
	OwnerUniverse = "universe"
	OwnerLabel    = "label"
)

// ParentLookup 是结论读取需要的父作业坐标（锁状态 / OOS 判据由签发方写入）。
// `queue.ParentStore` 已满足它；这里只声明用到的那一个方法。
type ParentLookup interface {
	GetParent(ctx context.Context, id string) (*queue.ParentRecord, error)
}

// WalkForwardSubmitter 是 `*parents.Service` 的最小切片（复用既有切窗与窗锁）。
type WalkForwardSubmitter interface {
	SubmitWalkForward(ctx context.Context, idempotencyKey string, base json.RawMessage, cfg plan.WindowConfig, days []time.Time) (*queue.ParentRecord, bool, error)
}

// CalendarSource 提供交易日历（设计：由调用方提供，本仓不自造日历、不直连 market）。
//
// start/end 取自协议冻结的 `base_run_spec.start_date` / `end_date`；
// replay 请求**没有**日期字段，因此不存在「请求日期覆盖协议」的路径。
type CalendarSource interface {
	TradingDays(ctx context.Context, startDate, endDate string) ([]time.Time, error)
}

// TradeCountSource 读取一次 replay 的**逐折样本外成交总数**（设计 §6.1）。
//
// 来源必须是 core 的 `POST /api/walkforward` 逐窗 `test_result.total_trades`（或
// 子 run 结果），**不是** metrics 端点——metrics 是 `overall_pass` 与指标的来源，
// 不携带成交数。返回指针三态：`nil` = 本次读不到（结论只能 inconclusive），
// `0` = 明确零成交（结论 inconclusive）。
//
// 未装配时结论固定为 inconclusive（`trade_count_unavailable`），绝不默认放行。
type TradeCountSource interface {
	TradeCount(ctx context.Context, parentJobID string) (*int, error)
}

// Options 是 service 的可注入项。
type Options struct {
	// Now 返回当前时间（默认 time.Now，统一 UTC）。
	Now func() time.Time
	// NewTrialID 生成 trial id（默认 32 位小写 hex；测试可注入固定值）。
	NewTrialID func() string
	// Resolver 是 owner refs 的读回门（nil ⇒ 协议登记只做形状校验，不做 owner 对拍）。
	Resolver Resolver
	// Submitter 是 walk-forward 提交门（nil ⇒ replay 返回 ErrSubmitterUnavailable）。
	Submitter WalkForwardSubmitter
	// Calendar 是交易日历来源（nil ⇒ replay 返回 ErrCalendarUnavailable）。
	Calendar CalendarSource
	// UniverseMembers 是 replay 前的票池成员解析门（C1；nil ⇒ replay 返回
	// ErrUniverseResolverUnavailable）。研究档判据见 universe.go。
	UniverseMembers UniverseMemberResolver
	// Parents 是父记录的读回门（结论映射要锁状态；nil ⇒ 结论只能 inconclusive）。
	Parents ParentLookup
	// Evidence 是 OOS 证据的读回门（nil ⇒ 结论 environment_failed：依赖未装配）。
	Evidence queue.EvidenceStore
	// Trades 是逐折成交数来源（nil ⇒ 结论 inconclusive：`trade_count_unavailable`）。
	Trades TradeCountSource
	// OOSLocator 按父作业定位承载 OOS 证据的 run（nil ⇒ 只能按 trial 行上的
	// run_id / 调用方给的 run_id 定位；两者都空时结论为 inconclusive）。
	//
	// replay 只记父作业（trial 行不写 run_id），所以真实链路必须靠它把
	// 「父作业」折成「哪条子 run 上的证据」。定位读失败 ⇒ environment_failed
	// （优先级在证据缺失之前），定位不到 ⇒ inconclusive `oos_evidence_absent`。
	OOSLocator OOSLocator
	// DefinitionResolver 是策略定义身份的解析器（T6；可选）。
	//
	// 缺席 ⇒ 绑定状态只能是 `unverified`（只记账请求自带 hash）——绝不写
	// `verified`。注入时解析值必须与行内 hash 逐字相等，否则 409
	// `strategy_definition_mismatch`（见 binding.go）。
	DefinitionResolver DefinitionResolver
}

// Service 是协议主账的编排入口。
type Service struct {
	store Store
	o     Options
}

// New 构造 service。store 为 nil 直接 panic（每次调用都会 nil deref，装配期就该发现）。
func New(store Store, opts ...Options) *Service {
	if store == nil {
		panic("research: Store is required")
	}
	var o Options
	if len(opts) > 0 {
		o = opts[0]
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.NewTrialID == nil {
		o.NewTrialID = newTrialID
	}
	return &Service{store: store, o: o}
}

// newTrialID 生成 32 位小写 hex（设计 §5.1）。
func newTrialID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		// crypto/rand 失败只会出现在极端环境；退回时间派生仍保持 32 hex 形状，
		// 不静默返回空串（空 trial id 会让 (protocol, trial) 冲突）。
		return hex.EncodeToString([]byte(fmt.Sprintf("%016x%016x", time.Now().UnixNano(), 1)))
	}
	return hex.EncodeToString(b[:])
}

// RegisterSpec 登记 ResearchSpec：校验、重算 hash、只插不改。
func (s *Service) RegisterSpec(ctx context.Context, spec ResearchSpec) (*StoredSpec, bool, error) {
	if err := ValidateSpec(spec); err != nil {
		return nil, false, err
	}
	if err := VerifySpecHash(spec); err != nil {
		return nil, false, err
	}
	rec := StoredSpec{
		ResearchID:  spec.ResearchID,
		Version:     spec.Version,
		ContentHash: spec.ContentHash,
		Canonical:   string(ResearchSpecCanonical(spec)),
		Spec:        spec,
		CreatedAt:   s.o.Now().UTC(),
	}
	created, err := s.store.SaveSpec(ctx, rec)
	if err != nil {
		return nil, false, err
	}
	return &rec, created, nil
}

// GetSpec 读回课题（只读）。
func (s *Service) GetSpec(ctx context.Context, researchID, version string) (*StoredSpec, error) {
	return s.store.GetSpec(ctx, researchID, version)
}

// RegisterProtocol 登记协议：校验全部 refs → 重算 hash → 创建即冻结。
//
// 引用对拍顺序是刻意的：先本地（research 主账），再 owner（data / analytics）。
// 本地都不存在就没有必要去问 owner——错误信息也更直接。
func (s *Service) RegisterProtocol(ctx context.Context, p ResearchProtocol) (*StoredProtocol, bool, error) {
	// frozen_at 是服务端盖章、不进 hash：先盖上再校验，客户端不必预知服务端时间。
	p.FrozenAt = formatStamp(s.o.Now())
	if err := ValidateProtocol(p); err != nil {
		return nil, false, err
	}
	// research_ref 必须读回主账里同一份 hash：引用不是「自称」。
	stored, err := s.store.GetSpec(ctx, p.ResearchRef.ID, p.ResearchRef.Version)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil, false, fmt.Errorf("%w: research_ref %s/%s: %v", ErrRefNotFound, p.ResearchRef.ID, p.ResearchRef.Version, err)
		}
		return nil, false, err
	}
	if stored.ContentHash != p.ResearchRef.ContentHash {
		return nil, false, fmt.Errorf("%w: research_ref %s/%s is %s, got %s",
			ErrRefHashMismatch, p.ResearchRef.ID, p.ResearchRef.Version, stored.ContentHash, p.ResearchRef.ContentHash)
	}
	if s.o.Resolver != nil {
		for _, r := range []struct {
			kind string
			ref  ObjectRef
		}{
			{OwnerUniverse, p.UniverseRef},
			{OwnerLabel, p.LabelRef},
		} {
			if err := s.o.Resolver.Resolve(ctx, r.kind, r.ref); err != nil {
				return nil, false, err
			}
		}
	}
	if err := VerifyProtocolHash(p); err != nil {
		return nil, false, err
	}
	rec := StoredProtocol{
		ProtocolID:  p.ProtocolID,
		Version:     p.Version,
		ContentHash: p.ContentHash,
		Canonical:   string(ResearchProtocolCanonical(p)),
		Protocol:    p,
		FrozenAt:    s.o.Now().UTC(),
	}
	created, err := s.store.SaveProtocol(ctx, rec)
	if err != nil {
		return nil, false, err
	}
	return &rec, created, nil
}

// GetProtocol 读回协议（只读）。
func (s *Service) GetProtocol(ctx context.Context, protocolID, version string) (*StoredProtocol, error) {
	return s.store.GetProtocol(ctx, protocolID, version)
}

// ReplayRequest 是 replay 的入参。
//
// 三维：幂等键（必填）、策略定义身份（必填，64 位小写 hex）与可选的 trial_id
// （重试 = 同 trial_id 新 attempt）。
// **没有日期 / 票池 / 成本 / 参数**：那些只能来自冻结协议（设计 §7.1「拒绝覆盖字段」）。
type ReplayRequest struct {
	ProtocolID     string
	Version        string
	IdempotencyKey string
	// DefinitionHash 是本次 replay 的策略定义身份（strategy 算出，本仓只记账）。
	// 空 ⇒ 400 `definition_hash_required`；非 64 位小写 hex ⇒ 400
	// `definition_hash_invalid`（T6 fail-closed）。
	DefinitionHash string
	// TrialID 为空 = 新 trial；非空 = 对该 trial 的重试（新 attempt）。
	TrialID string
}

// ReplayResult 是一次 replay 的结果。
type ReplayResult struct {
	Protocol *StoredProtocol
	Parent   *queue.ParentRecord
	Trial    Trial
	// Replayed 表示这次提交命中了幂等键（没有新建 attempt，也没有消耗预算）。
	Replayed bool
	// Created 表示新建了一个 trial（而不是重试既有 trial）。
	Created bool
}

// Replay 按冻结协议启动一次重放。
//
// 顺序：幂等查 → 预算 → 日历 → 成员解析（C1）→ 提交（core 窗锁在
// SubmitWalkForward 内部）→ 追加 attempt。
// 失败也计数：提交失败落一条 `environment_failed` 的 attempt（设计 §5.2 第 2 条），
// 并原样返回错误——「失败不计」会让预算与操作计数失去意义。
// 提交**前**的依赖缺失（日历 / 成员解析 / 提交门未装配）不落 attempt：与既有
// calendar/submitter 口径一致——还没开始执行，就没有「这次尝试」可计。
func (s *Service) Replay(ctx context.Context, req ReplayRequest) (*ReplayResult, error) {
	key := strings.TrimSpace(req.IdempotencyKey)
	if key == "" {
		return nil, fmt.Errorf("%w: idempotency_key is required", ErrInvalidInput)
	}
	if len(key) > queue.MaxIdempotencyKeyLen {
		return nil, fmt.Errorf("%w: idempotency_key must be 1..%d bytes", ErrInvalidInput, queue.MaxIdempotencyKeyLen)
	}
	// T6：定义身份必填且必须形状合法——空 / 坏 hex 在查主账之前就拒，
	// 不留「先落一条没有身份的行再说」的路径。
	if err := ValidateDefinitionHash(req.DefinitionHash); err != nil {
		return nil, err
	}
	definitionHash := strings.TrimSpace(req.DefinitionHash)
	proto, err := s.store.GetProtocol(ctx, req.ProtocolID, req.Version)
	if err != nil {
		return nil, err
	}
	// 幂等：同键重复提交 ⇒ 原 attempt + Replayed=true，**不增加计数**（设计 §5.2 第 4 条）。
	if existing, err := s.store.FindByReplayKey(ctx, key); err != nil {
		return nil, err
	} else if existing != nil {
		// 同键重放若指向一条已绑定其它策略定义的 attempt ⇒ 409：换定义 = 换实验，
		// 不是重试（行内 legacy NULL 不在此列——那是 M0 遗留，不被改写成已绑定）。
		if bound := strings.TrimSpace(existing.DefinitionHash); bound != "" && bound != definitionHash {
			return nil, fmt.Errorf("%w: trial %s#%d is bound to %s, replay carries %s",
				ErrStrategyDefinitionMismatch, existing.TrialID, existing.Attempt, bound, definitionHash)
		}
		// 上一次尝试失败时，同键重放**仍要如实报失败**：返回同一 attempt，但不假装成功。
		res := &ReplayResult{Protocol: proto, Trial: *existing, Replayed: true}
		if existing.Status == StatusEnvironmentFailed {
			return res, fmt.Errorf("%w: %s", ErrReplayAttemptFailed, existing.Reason)
		}
		return res, nil
	}

	trialID, attempt, created, err := s.allocateTrial(ctx, proto, req.TrialID, definitionHash)
	if err != nil {
		return nil, err
	}
	if s.o.Submitter == nil {
		return nil, ErrSubmitterUnavailable
	}
	if s.o.Calendar == nil {
		return nil, ErrCalendarUnavailable
	}
	if s.o.UniverseMembers == nil {
		return nil, ErrUniverseResolverUnavailable
	}
	start, end := proto.Protocol.BaseRunSpec.StartDate, proto.Protocol.BaseRunSpec.EndDate
	days, err := s.o.Calendar.TradingDays(ctx, start, end)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCalendarUnavailable, err)
	}

	// C1：replay 前用冻结的 as_of（= base_run_spec.start_date）解析票池成员。
	// 研究档旗标 / 完整性判据在消费侧再核一遍（universe.go）：缺 listing 数据、
	// 非 research_only、身份漂移都拒绝提交，不得默认放行。
	res, err := s.o.UniverseMembers.ResolveMembers(ctx, proto.Protocol.UniverseRef, start)
	if err != nil {
		return nil, err
	}
	if err := validateResearchResolution(res, proto.Protocol.UniverseRef, start); err != nil {
		return nil, err
	}

	cfg := plan.WindowConfig{
		TrainDays:    proto.Protocol.WFAPlan.TrainDays,
		TestDays:     proto.Protocol.WFAPlan.TestDays,
		StepDays:     proto.Protocol.WFAPlan.StepDays,
		MinTrainDays: proto.Protocol.WFAPlan.MinTrainDays,
		PurgeDays:    proto.Protocol.PurgeEmbargo.PurgeDays,
		EmbargoDays:  proto.Protocol.PurgeEmbargo.EmbargoDays,
	}
	// base 由协议结构体 JSON 编码下发：协议里的日期 / 成本 / 成交口径就是这次重放的
	// 唯一来源，replay 请求没有可覆盖它们的字段。
	baseJSON, err := json.Marshal(proto.Protocol.BaseRunSpec)
	if err != nil {
		return nil, fmt.Errorf("%w: base_run_spec: %v", ErrInvalidInput, err)
	}
	// 票池注入：contracts 的 BaseRunSpec 没有票池字段，core worker 的 run_spec
	// 信封读的是 `stock_pool`（tellurion:internal/orchestrationworker/spec.go）。
	// symbols 由冻结 UniverseRef + 冻结 start_date 确定性派生，幂等重放产出的
	// base 字节一致；plan 对 base 是不透明透传（只替换日期键），额外键原样下发。
	baseJSON, err = injectStockPool(baseJSON, res.Symbols)
	if err != nil {
		return nil, err
	}
	parent, _, submitErr := s.o.Submitter.SubmitWalkForward(ctx, key, baseJSON, cfg, days)
	if submitErr != nil {
		failure := Trial{
			ProtocolHash:    proto.ContentHash,
			ProtocolID:      proto.ProtocolID,
			ProtocolVersion: proto.Version,
			TrialID:         trialID,
			Attempt:         attempt,
			DefinitionHash:  definitionHash,
			Status:          StatusEnvironmentFailed,
			Reason:          submitErr.Error(),
			IdempotencyKey:  key,
			CreatedAt:       s.o.Now().UTC(),
		}
		// 记一条失败 attempt 后原样返回错误：错误不吞，计数也不丢。
		_, _ = s.store.AppendTrial(ctx, failure)
		return nil, submitErr
	}

	trial := Trial{
		ProtocolHash:    proto.ContentHash,
		ProtocolID:      proto.ProtocolID,
		ProtocolVersion: proto.Version,
		TrialID:         trialID,
		Attempt:         attempt,
		DefinitionHash:  definitionHash,
		ParentJobID:     parent.ID,
		Status:          TrialStatusSubmitted,
		IdempotencyKey:  key,
		CreatedAt:       s.o.Now().UTC(),
	}
	if _, err := s.store.AppendTrial(ctx, trial); err != nil {
		return nil, err
	}
	return &ReplayResult{Protocol: proto, Parent: parent, Trial: trial, Created: created}, nil
}

// allocateTrial 决定这次 replay 落在哪个 trial/attempt，并执行预算闸。
//
// 预算口径 = **attempt 总数**（设计 §5.2 / §5.3）：新 trial 与重试同样占预算，
// 判据是 `count(attempt) + 1 > max_trials`。用 trial_id 去重计数会漏掉失败与
// 重试，那正是设计要堵的「计数造假」。
func (s *Service) allocateTrial(ctx context.Context, proto *StoredProtocol, requestedTrialID, definitionHash string) (string, int, bool, error) {
	attempts, err := s.store.CountAttempts(ctx, proto.ContentHash)
	if err != nil {
		return "", 0, false, err
	}
	if attempts+1 > proto.Protocol.TrialBudget.MaxTrials {
		return "", 0, false, fmt.Errorf("%w: %d attempt(s) recorded, budget %d",
			ErrTrialBudgetExhausted, attempts, proto.Protocol.TrialBudget.MaxTrials)
	}
	requested := strings.TrimSpace(requestedTrialID)
	if requested == "" {
		return s.o.NewTrialID(), 1, true, nil
	}
	existing, err := s.store.GetTrial(ctx, requested)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return "", 0, false, fmt.Errorf("%w: unknown trial_id %q (retry must reuse an existing trial)", ErrInvalidInput, requested)
		}
		return "", 0, false, err
	}
	if existing[0].ProtocolHash != proto.ContentHash {
		return "", 0, false, fmt.Errorf("%w: trial %q belongs to protocol %s, not %s",
			ErrInvalidInput, requested, existing[0].ProtocolHash, proto.ContentHash)
	}
	// T6：同 (protocol_hash, trial_id) 一旦有非 NULL definition_hash，新 attempt 必须
	// 相等——同一逻辑实验换策略定义 = 换了实验，不是重试。legacy NULL 行不约束
	// （新 attempt 会带上本次定义身份，不回填旧行）。
	for _, a := range existing {
		if bound := strings.TrimSpace(a.DefinitionHash); bound != "" && bound != definitionHash {
			return "", 0, false, fmt.Errorf("%w: trial %q#%d is bound to %s, retry carries %s",
				ErrStrategyDefinitionMismatch, requested, a.Attempt, bound, definitionHash)
		}
	}
	maxAttempt := 0
	for _, a := range existing {
		if a.Attempt > maxAttempt {
			maxAttempt = a.Attempt
		}
	}
	return requested, maxAttempt + 1, false, nil
}

// ListTrials 读回协议下的全部 attempt（只读，按 created_at 升序）。
func (s *Service) ListTrials(ctx context.Context, protocolID, version string) ([]Trial, error) {
	proto, err := s.store.GetProtocol(ctx, protocolID, version)
	if err != nil {
		return nil, err
	}
	return s.store.ListTrials(ctx, proto.ContentHash)
}

// GetTrial 读回某个 trial 的全部 attempt。
func (s *Service) GetTrial(ctx context.Context, trialID string) (*TrialRecord, error) {
	attempts, err := s.store.GetTrial(ctx, trialID)
	if err != nil {
		return nil, err
	}
	first := attempts[0]
	return &TrialRecord{
		ProtocolRef: ProtocolRef{
			ProtocolID:  first.ProtocolID,
			Version:     first.ProtocolVersion,
			ContentHash: first.ProtocolHash,
		},
		TrialID:  trialID,
		Attempts: attempts,
	}, nil
}

// Conclusion 依据既有 OOS 证据给出三态结论（只读；不建第二证据账）。
//
// 优先级（设计 §6.1）：先判依赖可用性——账本/父记录读不到 ⇒ `environment_failed`；
// 依赖可用但证据缺失或坐标残缺 ⇒ `inconclusive`；未执行 ⇒ `uncovered`。
// `failed` 一旦成立不被后续环境故障改判（映射在证据读全之后一次做完）。
//
// runID 为空时回退到 trial 行上记录的 run_id；两者都空且父作业也没记录 ⇒ `uncovered`。
// 成交数只来自 `TradeCountSource`（core 的逐窗 total_trades），不接受调用方自报。
func (s *Service) Conclusion(ctx context.Context, trialID, runID string) (Conclusion, error) {
	attempts, err := s.store.GetTrial(ctx, trialID)
	if err != nil {
		return Conclusion{}, err
	}
	latest := attempts[len(attempts)-1]
	conc := Conclusion{
		ProtocolRef: ProtocolRef{
			ProtocolID:  latest.ProtocolID,
			Version:     latest.ProtocolVersion,
			ContentHash: latest.ProtocolHash,
		},
		TrialRef: TrialRef{TrialID: trialID, Attempt: latest.Attempt},
	}
	coordinate := strings.TrimSpace(runID)
	if coordinate == "" {
		coordinate = strings.TrimSpace(latest.RunID)
	}
	if coordinate == "" && strings.TrimSpace(latest.ParentJobID) == "" {
		conc.Status, conc.Reason = UncoveredConclusion("not_executed")
		return conc, nil
	}
	// 依赖可用性优先：证据门未装配 / 账本读失败 ⇒ environment_failed。
	if s.o.Evidence == nil {
		conc.Status, conc.Reason = EnvironmentConclusion("evidence_store_unconfigured")
		return conc, nil
	}
	// trial 行不写 run_id（replay 只知道父作业）：按父作业定位承载证据的子 run。
	// 定位读失败是依赖故障（environment_failed，优先于证据缺失）；定位不到是
	// 条目级 absent（inconclusive）。
	if coordinate == "" && s.o.OOSLocator != nil {
		found, err := s.o.OOSLocator.LocateOOSRun(ctx, latest.ParentJobID)
		if err != nil {
			conc.Status, conc.Reason = EnvironmentConclusion("evidence_ledger_unreachable")
			return conc, nil
		}
		coordinate = strings.TrimSpace(found)
	}
	if coordinate == "" {
		conc.Status, conc.Reason = StatusInconclusive, "oos_evidence_absent"
		return conc, nil
	}
	rows, err := s.o.Evidence.ListEvidence(ctx, coordinate)
	if err != nil {
		// 连接失败 / 超时 / 5xx：依赖故障，不是条目级 unavailable（设计 §6.1 边界段）。
		conc.Status, conc.Reason = EnvironmentConclusion("evidence_ledger_unreachable")
		return conc, nil
	}
	var payload *evidence.OOSPayload
	for _, row := range rows {
		if row == nil || row.Kind != queue.EvidenceKindOOS {
			continue
		}
		var p evidence.OOSPayload
		if err := json.Unmarshal(row.Payload, &p); err != nil {
			continue
		}
		payload = &p
		break
	}
	if payload == nil {
		// 账本可达、该类证据不存在 / 坐标残缺：条目级 unavailable ⇒ inconclusive。
		conc.Status, conc.Reason = StatusInconclusive, "oos_evidence_absent"
		return conc, nil
	}
	status, valid := "", false
	if s.o.Parents != nil && latest.ParentJobID != "" {
		parent, err := s.o.Parents.GetParent(ctx, latest.ParentJobID)
		if err != nil || parent == nil {
			conc.Status, conc.Reason = EnvironmentConclusion("parent_record_unreachable")
			return conc, nil
		}
		status, valid = parent.OOSStatus, parent.OOSValid
	}
	var trades *int
	if s.o.Trades != nil && latest.ParentJobID != "" {
		n, err := s.o.Trades.TradeCount(ctx, latest.ParentJobID)
		if err != nil {
			conc.Status, conc.Reason = EnvironmentConclusion("walkforward_result_unreachable")
			return conc, nil
		}
		trades = n
	}
	conc.ReportRef = payload.ReportRef
	conc.ReportHash = payload.ReportHash
	conc.Status, conc.Reason = ClassifyOOS(OOSReport{
		Status:           status,
		Valid:            valid,
		Completed:        payload.Completed,
		Passed:           payload.Passed,
		Windows:          payload.Windows,
		IsolationGapDays: payload.IsolationGapDays,
		TrainDays:        payload.TrainDays,
		TestDays:         payload.TestDays,
		StepDays:         payload.StepDays,
		Trades:           trades,
		ReportRef:        payload.ReportRef,
		ReportHash:       payload.ReportHash,
	})
	if err := validateConclusionStatus(conc.Status); err != nil {
		return Conclusion{}, err
	}
	return conc, nil
}
