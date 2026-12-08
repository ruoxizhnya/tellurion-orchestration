package promotion

// 策略晋级账本的服务层（V3 M2 T3，2026-12-07；设计 v3-0-m2-implementation-design
// §3.2 / §3.3 / §5，C-1 / C-3 / C-4）。
//
// 三条纪律：
//
//  1. **不建第二本账**：迁移与复核都只追加；当前态由最新迁移行派生、不物化；
//     `evidence_id` / `evidence_hash` 一律来自 T2 的 EvidenceBundle（contracts
//     evidence 包派生），本仓不自算第二套指纹。
//  2. **C-3**：`event_validated` 只表示「装配层同版本 + 进程内双入口一致」；
//     晋级到该级的迁移行 reason 固定写 `event_kernel=registered_not_authoritative`，
//     不得宣称事件权威（core 已注册该内核，但 K3 权威切换未完成）。
//  3. **C-4**：复核用 attestation，不扩 RBAC；身份三元组（investment reviewer /
//     technical reviewer / approver）不得同人，破例必须**有限期**（reason +
//     expires_at，过期即拒）；`agent:` 身份不得签 approved。
//
// 准入判定读的是**账本最新行**（bundle 条目只带坐标，结论本体在 run.run_evidence
// 的载荷里）：`shadow_comparison` 的 basis / complete / metrics_failed、`oos` 的
// passed、`batch_event_diff` 与双链报告的 conclusion 都从载荷解出；载荷形状直接用
// contracts evidence 的两个 Payload 类型，本包不复制第二份键名。

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/ruoxizhnya/tellurion-contracts/evidence"
	cfp "github.com/ruoxizhnya/tellurion-contracts/forwardpaper"
	cp "github.com/ruoxizhnya/tellurion-contracts/promotion"
	rv "github.com/ruoxizhnya/tellurion-contracts/review"

	"tellurion-orchestration/internal/evidencebundle"
	"tellurion-orchestration/internal/queue"
	"tellurion-orchestration/internal/research"
)

// ForwardPaperProbe 是 T7 的 ForwardPaper 控制面**只读探针**（V3 M2 T7 接线）。
// 实现方是 forwardpaper.Service；promotion 通过它读 FP 状态，绝不经它写任何东西
// （不自动晋级、不自动放量）。
type ForwardPaperProbe interface {
	// ForwardPaperAdmission 返回该定义的 FP 准入结论：
	//   - active：存在 definition_hash 相符且 state ∈ {registered, running} 的 spec；
	//   - latest：该定义最新 spec 的状态（"" = 无 spec）。
	ForwardPaperAdmission(ctx context.Context, definitionHash string) (active bool, latest cfp.State, err error)
}

// Deps 是服务所需的端口。Store / Research / Evidence 必填；Definitions 是 strategy
// 定义读面（bundle 的 strategy_identity；nil = 该类如实 unavailable）；
// ForwardPaper 是 T7 的 FP 控制面探针（nil = →forward_paper 与 →champion_candidate
// 恒 fail-closed `forward_paper_spec_missing`）。
type Deps struct {
	Store        Store
	Research     research.Store
	Evidence     queue.EvidenceStore
	Definitions  evidencebundle.DefinitionReader
	ForwardPaper ForwardPaperProbe
	// Children 是父作业→子 run 的读面（与 evidencebundle 同口径）：trial.run_id 可空，
	// 为空时用 parent_job_id 定位承载证据的子 run；nil = 空 run_id 的 trial 读不到证据。
	Children research.ChildLister
	// Now 是时钟（decided_at / 例外到期判定）；nil = time.Now。
	Now func() time.Time
}

// Service 是策略晋级账本的服务层。
type Service struct {
	store       Store
	research    research.Store
	evidence    queue.EvidenceStore
	definitions evidencebundle.DefinitionReader
	fp          ForwardPaperProbe
	children    research.ChildLister
	now         func() time.Time
}

// New 构造服务（端口缺失在调用时 fail-closed，不在构造期 panic——装配顺序无关）。
func New(deps Deps) *Service {
	now := deps.Now
	if now == nil {
		now = time.Now
	}
	return &Service{
		store:       deps.Store,
		research:    deps.Research,
		evidence:    deps.Evidence,
		definitions: deps.Definitions,
		fp:          deps.ForwardPaper,
		children:    deps.Children,
		now:         now,
	}
}

// TransitionRequest 是一次晋级迁移的请求（HTTP `POST /api/promotions/transitions`
// 的 body）。跳级与准入缺口没有例外通道：阶梯的形状与证据门都是硬闸。
type TransitionRequest struct {
	DefinitionHash  string   `json:"definition_hash"`
	StrategyRef     string   `json:"strategy_ref"`
	ProtocolID      string   `json:"protocol_id"`
	ProtocolVersion string   `json:"protocol_version"`
	From            cp.Stage `json:"from"`
	To              cp.Stage `json:"to"`
	Actor           string   `json:"actor"`
	Reason          string   `json:"reason"`
}

// appliedBundle 是 bundle + 协议坐标的轻量投影（准入判据只读这些）。
type appliedBundle struct {
	b               evidence.Bundle
	protocolID      string
	protocolVersion string
}

// classOfKind 是「账本 kind → bundle 类目」的字面映射（oos 的类目名是
// oos_conclusion，其余五类逐字同名；映射与 evidencebundle.kindOf 对表）。
func classOfKind(kind queue.EvidenceKind) string {
	if kind == queue.EvidenceKindOOS {
		return string(evidence.ClassOOSConclusion)
	}
	return string(kind)
}

// itemStatus 返回某类条目的三态与理由（类名经 classOfKind 折算）。
func (a appliedBundle) itemStatus(kind queue.EvidenceKind) (string, string) {
	class := classOfKind(kind)
	for _, item := range a.b.Items {
		if string(item.Class) == class {
			return string(item.Status), item.Reason
		}
	}
	return "absent", "bundle 缺少该类条目（组装腿 bug）"
}

// RecordReview 入账一条复核声明（`run.promotion_reviews`，append-only）。
//
// 顺序即判据：形状（contracts Validate，含 review_id 复算）→ agent 禁批 →
// 角色分离（有限期例外放行）→ 幂等（同 review_id 同载荷 created=false）。
func (s *Service) RecordReview(ctx context.Context, att rv.Attestation, exception *RoleException) (bool, error) {
	if err := s.ready(); err != nil {
		return false, err
	}
	if err := att.Validate(); err != nil {
		return false, fmt.Errorf("%w: 复核声明形状不合法：%v", ErrInvalidRequest, err)
	}
	// C-4：agent 只能 proposed / challenged，不得 approved（reviewer / approver 同判）。
	if strings.HasPrefix(att.Reviewer, "agent:") && att.Decision == rv.DecisionApproved {
		return false, fmt.Errorf("%w: reviewer %q 是 agent 身份（agent: 前缀），不得签 approved",
			ErrAgentCannotApprove, att.Reviewer)
	}

	reviews, err := s.store.ListReviews(ctx, att.DefinitionHash)
	if err != nil {
		return false, fmt.Errorf("promotion: list reviews: %w", err)
	}
	now := s.now().UTC()
	identity := identityOf(att)
	for _, row := range reviews {
		if row.Reviewer != att.Reviewer || identityOf(row.Attestation) == identity {
			continue
		}
		// 同一 reviewer 占了另一个身份 ⇒ 409，除非带当前有效的有限期例外。
		if !exception.valid(now) {
			return false, fmt.Errorf("%w: reviewer %q 已持有身份 %q，不得再占 %q（破例须带未过期的有限期例外：reason + expires_at）",
				ErrRoleSeparationViolation, att.Reviewer, identityOf(row.Attestation), identity)
		}
		break
	}

	rec := ReviewRecord{Attestation: att}
	if exception != nil && strings.TrimSpace(exception.Reason) != "" {
		// 例外事实留痕（哪怕未触发冲突也记：破例本身就是审计事实）。
		rec.ExceptionReason = exception.Reason
		if expires, err := time.Parse(time.RFC3339, exception.ExpiresAt); err == nil {
			t := expires.UTC()
			rec.ExceptionExpiresAt = &t
		}
	}
	return s.store.AppendReview(ctx, rec)
}

// CurrentStage 返回该定义的当前阶段与全部迁移历史（升序）。
// 无迁移行 ⇒ `draft`（阶梯的最初一级，不是「未知」）。
func (s *Service) CurrentStage(ctx context.Context, definitionHash string) (cp.Stage, []TransitionRecord, error) {
	if err := s.ready(); err != nil {
		return "", nil, err
	}
	if err := research.ValidateDefinitionHash(definitionHash); err != nil {
		return "", nil, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	history, err := s.store.ListTransitions(ctx, definitionHash)
	if err != nil {
		return "", nil, fmt.Errorf("promotion: list transitions: %w", err)
	}
	stage := cp.StageDraft
	for _, row := range history {
		// 只追加账本：最大 id 行的 to 就是当前态（内存 / PG 都按 id 升序返回）。
		stage = row.Transition.To
	}
	return stage, history, nil
}

// ReviewSummary 是读面「各链最新复核摘要」。
type ReviewSummary struct {
	Chain              string     `json:"chain"`
	Role               string     `json:"role"`
	ReviewID           string     `json:"review_id"`
	Reviewer           string     `json:"reviewer"`
	Decision           string     `json:"decision"`
	DecidedAt          string     `json:"decided_at"`
	EvidenceID         string     `json:"evidence_id"`
	ExceptionReason    string     `json:"exception_reason,omitempty"`
	ExceptionExpiresAt *time.Time `json:"exception_expires_at,omitempty"`
}

// LatestReviews 汇总各身份（investment reviewer / technical reviewer / approver）
// 的最新声明（同身份多行时取 ID 最大行；旧行保留在账本里）。
func (s *Service) LatestReviews(ctx context.Context, definitionHash string) ([]ReviewSummary, error) {
	reviews, err := s.store.ListReviews(ctx, definitionHash)
	if err != nil {
		return nil, fmt.Errorf("promotion: list reviews: %w", err)
	}
	latest := make(map[string]ReviewRecord, 3)
	for _, row := range reviews {
		key := identityOf(row.Attestation)
		if cur, ok := latest[key]; !ok || row.ID > cur.ID {
			latest[key] = row
		}
	}
	keys := make([]string, 0, len(latest))
	for key := range latest {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	out := make([]ReviewSummary, 0, len(keys))
	for _, key := range keys {
		row := latest[key]
		out = append(out, ReviewSummary{
			Chain:              string(row.Chain),
			Role:               string(row.Role),
			ReviewID:           row.ReviewID,
			Reviewer:           row.Reviewer,
			Decision:           string(row.Decision),
			DecidedAt:          row.DecidedAt,
			EvidenceID:         row.EvidenceID,
			ExceptionReason:    row.ExceptionReason,
			ExceptionExpiresAt: row.ExceptionExpiresAt,
		})
	}
	return out, nil
}

// ApplyTransition 执行一次晋级迁移（先判边与准入，再组装迁移行落账）。
//
// 返回 (迁移行, created, error)：created=false = 幂等命中（同 transition_hash /
// 同内容的迁移已在账上），HTTP 层据此回 200 而不是 201。
func (s *Service) ApplyTransition(ctx context.Context, req TransitionRequest) (cp.Transition, bool, error) {
	if err := s.ready(); err != nil {
		return cp.Transition{}, false, err
	}
	req.DefinitionHash = strings.TrimSpace(req.DefinitionHash)
	req.StrategyRef = strings.TrimSpace(req.StrategyRef)
	req.ProtocolID = strings.TrimSpace(req.ProtocolID)
	req.ProtocolVersion = strings.TrimSpace(req.ProtocolVersion)
	if err := research.ValidateDefinitionHash(req.DefinitionHash); err != nil {
		return cp.Transition{}, false, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	if req.StrategyRef == "" || req.ProtocolID == "" || req.ProtocolVersion == "" {
		return cp.Transition{}, false, fmt.Errorf("%w: strategy_ref / protocol_id / protocol_version 必填（bundle 的组装坐标）", ErrInvalidRequest)
	}
	if !req.From.Valid() || !req.To.Valid() {
		return cp.Transition{}, false, fmt.Errorf("%w: from / to 必须在 8 级阶梯内", ErrInvalidRequest)
	}
	if req.From == req.To {
		return cp.Transition{}, false, fmt.Errorf("%w: from 与 to 都是 %s（原地不动不是一次迁移）", ErrInvalidRequest, req.From)
	}
	next, hasNext := cp.Next(req.From)
	prev, hasPrev := cp.Prev(req.From)
	rollback := hasPrev && req.To == prev
	forward := hasNext && req.To == next
	if !rollback && !forward {
		return cp.Transition{}, false, fmt.Errorf("%w: %s → %s 不是相邻一步（只允许 Next/Prev；阶梯自身没有破例）",
			ErrSkipLevel, req.From, req.To)
	}

	// bundle 是迁移行的证据身份唯一来源（T2 的聚合读模型；本仓不自算第二套）。
	b, err := evidencebundle.Build(ctx, evidencebundle.Deps{
		Research:    s.research,
		Evidence:    s.evidence,
		Definitions: s.definitions,
		Children:    s.children,
	}, evidencebundle.Request{
		DefinitionHash:  req.DefinitionHash,
		StrategyRef:     req.StrategyRef,
		ProtocolID:      req.ProtocolID,
		ProtocolVersion: req.ProtocolVersion,
	})
	if err != nil {
		// 协议不存在 / 入参不完整按原错误上抛（HTTP 层已有映射）。
		return cp.Transition{}, false, err
	}
	bundle := appliedBundle{b: b, protocolID: req.ProtocolID, protocolVersion: req.ProtocolVersion}

	history, err := s.store.ListTransitions(ctx, req.DefinitionHash)
	if err != nil {
		return cp.Transition{}, false, fmt.Errorf("promotion: list transitions: %w", err)
	}
	current := cp.StageDraft
	for _, row := range history {
		current = row.Transition.To
	}
	if req.From != current {
		// 幂等重试：同 from→to、同 actor、同证据指纹的历史行 ⇒ 返回既有行
		// （同 transition_hash 幂等的另一条路径：内容一致 ⇒ 指纹一致）。
		for _, row := range history {
			if row.Transition.From == req.From && row.Transition.To == req.To &&
				row.Transition.Actor == req.Actor && row.Transition.EvidenceHash == b.ContentHash {
				return row.Transition, false, nil
			}
		}
		return cp.Transition{}, false, fmt.Errorf("%w: 当前态是 %s，请求的 from=%s（迁移必须从真实当前态出发）",
			ErrStageMismatch, current, req.From)
	}

	reason := req.Reason
	if rollback {
		// 回退不查准入证据，但必须带 actor / reason（Transition.Validate 再兜一道）；
		// frozen_champion 的回退还必须带解冻审计坐标（解冻执行归 strategy T4，
		// 本单只留痕：坐标判据与 evidence refs 相同——scheme:// 可寻址）。
		if strings.TrimSpace(reason) == "" {
			return cp.Transition{}, false, fmt.Errorf("%w: 回退 %s → %s 必须带 reason（为什么回、谁决定的）",
				ErrInvalidRequest, req.From, req.To)
		}
		if req.From == cp.StageFrozenChampion && !strings.Contains(reason, "://") {
			return cp.Transition{}, false, fmt.Errorf("%w: frozen_champion 回退的 reason 必须含解冻审计坐标（scheme://...；解冻执行归 strategy，本仓只留痕）",
				ErrInvalidRequest)
		}
	} else {
		missing, fpMissing, err := s.admission(ctx, req, bundle)
		if err != nil {
			return cp.Transition{}, false, err
		}
		if fpMissing {
			return cp.Transition{}, false, fmt.Errorf("%w: forward_paper 的 FP spec 控制面未接入（T7 未施工）——fail-closed，不得放行占位",
				ErrForwardPaperSpecMissing)
		}
		if len(missing) > 0 {
			return cp.Transition{}, false, missingEvidence(missing)
		}
		if req.To == cp.StageEventValidated {
			// C-3：event_validated 的每一行输出都要写事件内核的真实地位——
			// 本级只证明「装配层同版本 + 进程内双入口一致」，不得宣称事件权威。
			// core 已注册 event_kernel（2026-12-09），但 K3 权威切换未完成：
			// 产物只作 reference，所以 token 是 registered_not_authoritative，
			// 不是 absent（那是注册前的旧事实），也不是 authoritative（那是 K3 之后）。
			reason += "；event_kernel=registered_not_authoritative（C-3：装配层一致性结论；内核已注册但 K3 权威切换未完成，不宣称事件权威）"
		}
	}

	transition := cp.Transition{
		DefinitionHash: req.DefinitionHash,
		From:           req.From,
		To:             req.To,
		Actor:          req.Actor,
		Reason:         reason,
		EvidenceID:     b.EvidenceID,
		EvidenceHash:   b.ContentHash,
		EvidenceRefs:   evidenceRefsOf(bundle),
		DecidedAt:      s.now().UTC().Truncate(time.Second).Format(time.RFC3339),
	}
	if err := transition.Validate(); err != nil {
		return cp.Transition{}, false, fmt.Errorf("%w: 迁移行形状不合法：%v", ErrInvalidRequest, err)
	}
	hash, err := transition.ContentHash()
	if err != nil {
		return cp.Transition{}, false, fmt.Errorf("promotion: compute transition hash: %w", err)
	}
	existing, err := s.store.FindTransition(ctx, req.DefinitionHash, hash)
	if err != nil {
		return cp.Transition{}, false, err
	}
	if existing != nil {
		return existing.Transition, false, nil
	}
	rec, err := s.store.AppendTransition(ctx, TransitionRecord{
		LadderVersion:  cp.LadderVersion,
		TransitionHash: hash,
		Transition:     transition,
	})
	if err != nil {
		return cp.Transition{}, false, err
	}
	return rec.Transition, true, nil
}

// ready 是端口完备性闸（fail-closed：少一个端口就不给写，不静默降级）。
func (s *Service) ready() error {
	switch {
	case s.store == nil:
		return fmt.Errorf("%w: promotion ledger store is required", ErrInvalidRequest)
	case s.research == nil || s.evidence == nil:
		return fmt.Errorf("%w: research and evidence stores are required", ErrInvalidRequest)
	}
	return nil
}

// admission 汇总目标阶段的准入缺口（逐项点名；缺一即拒）。
// fpMissing = true 表示该级依赖 T7 的 FP 接入而当前查不到相符 spec（或控制面
// 未接线），必须 fail-closed 409 `forward_paper_spec_missing`。
func (s *Service) admission(ctx context.Context, req TransitionRequest, bundle appliedBundle) (missing []string, fpMissing bool, err error) {
	switch req.To {
	case cp.StageResearchReady:
		// 准入 = 冻结协议可读；bundle 组装成功本身已证协议可读（GetProtocol
		// 在 Build 内完成），无额外缺口。
		return nil, false, nil
	case cp.StageForwardPaper:
		// T7 准入：查 FP spec store，存在 definition_hash 相符且
		// state ∈ {registered, running} 的 spec ⇒ 放行；查不到（或控制面未接线）
		// ⇒ 保留原 409 `forward_paper_spec_missing`（fail-closed，不放行占位）。
		if s.fp == nil {
			return nil, true, nil
		}
		active, _, err := s.fp.ForwardPaperAdmission(ctx, req.DefinitionHash)
		if err != nil {
			return nil, false, fmt.Errorf("forward_paper：FP 控制面读不到（fail-closed，不降级放行）：%w", err)
		}
		if active {
			return nil, false, nil
		}
		return nil, true, nil
	}

	// T7 准入（champion_candidate）：FP 最新态 ∈ {completed, stopped} ⇒ 满足；
	// registered / running / aborted ⇒ 409 `forward_paper_not_finished`；无 spec
	//（或控制面未接线）⇒ 原 `forward_paper_spec_missing`。frozen_champion 与
	// champion_candidate 同判据链（它只能由 champion_candidate 相邻一步到达）。
	if req.To == cp.StageChampionCandidate || req.To == cp.StageFrozenChampion {
		if err := s.requireFPFinished(ctx, req.DefinitionHash); err != nil {
			return nil, false, err
		}
	}

	rows, rowErr := s.ledgerRows(ctx, bundle)
	switch req.To {
	case cp.StageEventValidated:
		if rowErr != nil {
			return []string{"batch_event_diff：证据账本读不到：" + rowErr.Error()}, false, nil
		}
		return s.missingEventValidated(bundle, rows), false, nil
	case cp.StageIndependentlyChallenged:
		if rowErr != nil {
			return []string{"investment_validation / technical_validation：证据账本读不到：" + rowErr.Error()}, false, nil
		}
		return s.missingChallenged(ctx, req.DefinitionHash, bundle, rows), false, nil
	case cp.StageShadow:
		if rowErr != nil {
			return []string{"shadow_comparison：证据账本读不到：" + rowErr.Error()}, false, nil
		}
		return s.missingShadow(bundle, rows), false, nil
	case cp.StageChampionCandidate, cp.StageFrozenChampion:
		if rowErr != nil {
			return []string{"oos_conclusion：证据账本读不到：" + rowErr.Error()}, false, nil
		}
		return s.missingChampion(ctx, req.DefinitionHash, bundle, rows), false, nil
	default:
		return nil, false, fmt.Errorf("%w: 阶段 %s 没有登记准入判据（fail-closed）", ErrInvalidRequest, req.To)
	}
}

// requireFPFinished 是 →champion_candidate / →frozen_champion 的 FP 判据
// （V3 M2 T7 接线；设计 §3.2「FP 完成或按预注册条件停止」）。
func (s *Service) requireFPFinished(ctx context.Context, definitionHash string) error {
	if s.fp == nil {
		return fmt.Errorf("%w: FP 控制面未接线（champion_candidate 需要 FP 完成或按预注册停止的证明）",
			ErrForwardPaperSpecMissing)
	}
	_, latest, err := s.fp.ForwardPaperAdmission(ctx, definitionHash)
	if err != nil {
		return fmt.Errorf("champion_candidate：FP 控制面读不到（fail-closed，不降级放行）：%w", err)
	}
	switch latest {
	case "":
		return fmt.Errorf("%w: 该定义没有 FP spec（先晋级 forward_paper 并注册预注册 spec）",
			ErrForwardPaperSpecMissing)
	case cfp.StateRegistered, cfp.StateRunning, cfp.StateAborted:
		return fmt.Errorf("%w: FP 最新态是 %s（registered/running 未完成；aborted 是中止，不得据此晋级）",
			ErrForwardPaperNotFinished, latest)
	}
	// completed / stopped ⇒ FP 判据满足，落到既有 OOS + 复核判据。
	return nil
}

// missingEventValidated：diff 结论必须在 {consistent, inconsistent_attributed}
// （inconclusive 可入账但不得据此晋级），且 bundle 条目 present。
func (s *Service) missingEventValidated(bundle appliedBundle, rows map[queue.EvidenceKind]*queue.EvidenceRecord) []string {
	var missing []string
	if status, reason := bundle.itemStatus(queue.EvidenceKindBatchEventDiff); status != "present" {
		missing = append(missing, "batch_event_diff：bundle 条目 "+status+"（"+reason+"）")
	}
	row := rows[queue.EvidenceKindBatchEventDiff]
	if row == nil {
		return append(missing, "batch_event_diff：这些 trial 的 run 上没有差异归因结论行")
	}
	var p queue.BatchEventDiffPayload
	if err := json.Unmarshal(row.Payload, &p); err != nil {
		return append(missing, "batch_event_diff：账本行存在但结论不可读："+err.Error())
	}
	if p.Conclusion != queue.DiffConsistent && p.Conclusion != queue.DiffInconsistentAttributed {
		return append(missing, fmt.Sprintf("batch_event_diff：最新结论 %q 不在准入集（%s / %s；inconclusive 不得据此晋级）",
			p.Conclusion, queue.DiffConsistent, queue.DiffInconsistentAttributed))
	}
	return missing
}

// missingChallenged：两链报告 approved（bundle + 账本载荷），且复核账本两链最新
// 声明均 approved、两名 reviewer 不同人。
func (s *Service) missingChallenged(ctx context.Context, definitionHash string, bundle appliedBundle, rows map[queue.EvidenceKind]*queue.EvidenceRecord) []string {
	var missing []string
	for _, kind := range []queue.EvidenceKind{queue.EvidenceKindInvestmentValidation, queue.EvidenceKindTechnicalValidation} {
		if status, reason := bundle.itemStatus(kind); status != "present" {
			missing = append(missing, fmt.Sprintf("%s：bundle 条目 %s（%s）", kind, status, reason))
			continue
		}
		row := rows[kind]
		if row == nil {
			missing = append(missing, fmt.Sprintf("%s：这些 trial 的 run 上没有复核报告行", kind))
			continue
		}
		var p queue.InvestmentValidationPayload
		if err := json.Unmarshal(row.Payload, &p); err != nil {
			missing = append(missing, fmt.Sprintf("%s：账本行存在但结论不可读：%v", kind, err))
			continue
		}
		if p.Conclusion != queue.ReviewApproved {
			missing = append(missing, fmt.Sprintf("%s：最新结论 %q 不是 approved", kind, p.Conclusion))
		}
	}

	reviews, err := s.store.ListReviews(ctx, definitionHash)
	if err != nil {
		return append(missing, "复核账本读不到："+err.Error())
	}
	latest := make(map[string]ReviewRecord, 2)
	for _, row := range reviews {
		if row.Role != rv.RoleReviewer {
			continue
		}
		if cur, ok := latest[string(row.Chain)]; !ok || row.ID > cur.ID {
			latest[string(row.Chain)] = row
		}
	}
	for _, chain := range []string{"investment", "technical"} {
		row, ok := latest[chain]
		switch {
		case !ok:
			missing = append(missing, "复核账本："+chain+" 链还没有 reviewer 声明")
		case row.Decision != rv.DecisionApproved:
			missing = append(missing, fmt.Sprintf("复核账本：%s 链最新声明是 %s，不是 approved", chain, row.Decision))
		}
	}
	inv, invOK := latest["investment"]
	tech, techOK := latest["technical"]
	if invOK && techOK && inv.Reviewer == tech.Reviewer {
		missing = append(missing, fmt.Sprintf("复核账本：两链 reviewer 同人（%s）——独立挑战必须两个人", inv.Reviewer))
	}
	return missing
}

// missingShadow：bundle 条目 present 且**底层载荷** basis=out_of_sample &&
// complete && metrics_failed==0（bundle 条目只有坐标，判据读账本行）。
func (s *Service) missingShadow(bundle appliedBundle, rows map[queue.EvidenceKind]*queue.EvidenceRecord) []string {
	var missing []string
	if status, reason := bundle.itemStatus(queue.EvidenceKindShadowComparison); status != "present" {
		missing = append(missing, "shadow_comparison：bundle 条目 "+status+"（"+reason+"）")
	}
	row := rows[queue.EvidenceKindShadowComparison]
	if row == nil {
		return append(missing, "shadow_comparison：这些 trial 的 run 上没有对照结论行")
	}
	var p evidence.ShadowComparisonPayload
	if err := json.Unmarshal(row.Payload, &p); err != nil {
		return append(missing, "shadow_comparison：账本行存在但结论不可读："+err.Error())
	}
	if p.Basis != evidence.BasisOutOfSample {
		missing = append(missing, fmt.Sprintf("shadow_comparison：basis=%q 不是 out_of_sample（样本内对照不得晋级）", p.Basis))
	}
	if !p.Complete {
		missing = append(missing, "shadow_comparison：complete=false（对照没有做完）")
	}
	if p.MetricsFailed != 0 {
		missing = append(missing, fmt.Sprintf("shadow_comparison：metrics_failed=%d 不是 0（有指标没达标）", p.MetricsFailed))
	}
	return missing
}

// missingChampion：oos passed、coverage 非 unavailable、unresolved 为空、
// 复核账本 approver approved 且与两链 reviewer 不同人（frozen_champion 同判）。
func (s *Service) missingChampion(ctx context.Context, definitionHash string, bundle appliedBundle, rows map[queue.EvidenceKind]*queue.EvidenceRecord) []string {
	var missing []string
	row := rows[queue.EvidenceKindOOS]
	if row == nil {
		missing = append(missing, "oos_conclusion：这些 trial 的 run 上没有样本外结论行")
	} else {
		var p evidence.OOSPayload
		if err := json.Unmarshal(row.Payload, &p); err != nil {
			missing = append(missing, "oos_conclusion：账本行存在但结论不可读："+err.Error())
		} else if !p.Passed {
			missing = append(missing, "oos_conclusion：passed=false（样本外没有通过）")
		}
	}
	if status, reason := bundle.itemStatus(queue.EvidenceKindOOS); status != "present" {
		missing = append(missing, "oos_conclusion：bundle 条目 "+status+"（"+reason+"）")
	}
	if bundle.b.Coverage == evidence.CoverageUnavailable {
		missing = append(missing, "coverage=unavailable（有类目这次读不到，不得晋级）")
	}
	if len(bundle.b.Unresolved) > 0 {
		missing = append(missing, "unresolved 非空："+strings.Join(bundle.b.Unresolved, ","))
	}

	reviews, err := s.store.ListReviews(ctx, definitionHash)
	if err != nil {
		return append(missing, "复核账本读不到："+err.Error())
	}
	var approver *ReviewRecord
	var inv, tech ReviewRecord
	var invOK, techOK bool
	for _, row := range reviews {
		switch {
		case row.Role == rv.RoleApprover:
			if approver == nil || row.ID > approver.ID {
				r := row
				approver = &r
			}
		case row.Role == rv.RoleReviewer && row.Chain == rv.ChainInvestment:
			if !invOK || row.ID > inv.ID {
				inv, invOK = row, true
			}
		case row.Role == rv.RoleReviewer && row.Chain == rv.ChainTechnical:
			if !techOK || row.ID > tech.ID {
				tech, techOK = row, true
			}
		}
	}
	if approver == nil {
		missing = append(missing, "复核账本：还没有 approver 声明（晋级必须有人类批准）")
	} else if approver.Decision != rv.DecisionApproved {
		missing = append(missing, fmt.Sprintf("复核账本：approver 最新声明是 %s，不是 approved", approver.Decision))
	} else {
		if invOK && approver.Reviewer == inv.Reviewer {
			missing = append(missing, fmt.Sprintf("复核账本：approver %s 与 investment reviewer 同人", approver.Reviewer))
		}
		if techOK && approver.Reviewer == tech.Reviewer {
			missing = append(missing, fmt.Sprintf("复核账本：approver %s 与 technical reviewer 同人", approver.Reviewer))
		}
	}
	return missing
}

// ledgerRows 读「该定义在协议下匹配到的 trial 的 run」的证据账本，取每类最新一行
// （与 evidencebundle 同一条聚合口径：created_at 最新；同刻取后写入的）。协议坐标
// 重新走一次 GetProtocol：bundle 的 protocol_ref 里不是结构化坐标，读一次账本是
// 可接受的代价，不在本仓自解 ref。
func (s *Service) ledgerRows(ctx context.Context, bundle appliedBundle) (map[queue.EvidenceKind]*queue.EvidenceRecord, error) {
	proto, err := s.research.GetProtocol(ctx, bundle.protocolID, bundle.protocolVersion)
	if err != nil {
		return nil, err
	}
	trials, err := s.research.ListTrials(ctx, proto.ContentHash)
	if err != nil {
		return nil, err
	}
	seen := make(map[string]bool, len(trials))
	out := make(map[queue.EvidenceKind]*queue.EvidenceRecord, 5)
	for _, t := range trials {
		if strings.TrimSpace(t.DefinitionHash) != bundle.b.DefinitionHash {
			continue
		}
		// 与 evidencebundle 同口径：trial.run_id 为空时用 parent_job_id 定位子 run；
		// 定位不了就跳过该 trial（其余 trial 仍读；全部定位不了 ⇒ 该类缺证据）。
		runIDs, err := research.EvidenceRuns(ctx, s.children, t)
		if err != nil {
			continue
		}
		for _, runID := range runIDs {
			if seen[runID] {
				continue
			}
			seen[runID] = true
			evidences, err := s.evidence.ListEvidence(ctx, runID)
			if err != nil {
				return nil, err
			}
			for _, row := range evidences {
				switch row.Kind {
				case queue.EvidenceKindBatchEventDiff, queue.EvidenceKindInvestmentValidation,
					queue.EvidenceKindTechnicalValidation, queue.EvidenceKindShadowComparison,
					queue.EvidenceKindOOS:
				default:
					continue
				}
				if cur, ok := out[row.Kind]; !ok || !row.CreatedAt.Before(cur.CreatedAt) {
					out[row.Kind] = row
				}
			}
		}
	}
	return out, nil
}

// evidenceRefsOf 收集 bundle 的证据坐标：present 类目的 ref + 协议坐标
// （research_ready 级还没有账本类证据，冻结协议本身就是它的证据坐标）。
// 去重升序（contracts Transition.Validate 的硬判据）。
func evidenceRefsOf(bundle appliedBundle) []string {
	seen := make(map[string]bool, 8)
	var refs []string
	add := func(ref string) {
		if ref == "" || seen[ref] {
			return
		}
		seen[ref] = true
		refs = append(refs, ref)
	}
	add(bundle.b.ProtocolRef)
	for _, item := range bundle.b.Items {
		if item.Status == evidence.StatusPresent {
			add(item.Ref)
		}
	}
	sort.Strings(refs)
	return refs
}
