package queue

// 影子任务的**车道**与提交服务（I-V25.P4）。
//
// 影子任务 = 让候选策略在**基线口径**下再跑一遍，用同口径对照看差异。编排面只做
// 三件事：把影子 run 排出来、给它一条不干扰主任务的车道、把对照坐标落成证据。
// Δ 判定、采纳/淘汰一律不在这里（core / strategy 的口径，ADR 0001）。
//
// **隔离**（docs/adr/0004-shadow-lane-isolation.md）：
//   - 结果：影子行**不写** `parent_job_id`，因此不进任何父计划的汇总与聚合；
//   - 资源：影子行用保留优先级 `ShadowPriority`（低于任何常规任务），`Claim` 按
//     priority DESC 领取 ⇒ 只要主车道还有 pending，影子就不会被领；
//   - 深度：`Enqueue` 的主车道深度**不计**影子行，影子另有 `MaxShadowPending` 上限。
//
// **开关**：只有显式 `POST /api/runs/shadow` 才生成影子任务；不做自动影子
// （自动影子属 P2b，需 P2a 通过 + 动态选包 ADR Accepted）。

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/ruoxizhnya/tellurion-contracts/shadow"
)

const (
	// ShadowPriority 是影子车道的**保留**优先级：低于任何常规任务。
	//
	// 它同时是「这行是影子」的唯一判据（表里没有 kind 列，也不打算为它加列）。
	// 调用方不要用这个值表达「很低的优先级」——那个语义请用别的负数。
	ShadowPriority = -1 << 20

	// DefaultMaxShadowPending 是影子车道 pending 上限的默认值。
	DefaultMaxShadowPending = 64

	// shadowIdempotencyPrefix 是影子 run 的幂等键前缀：与主任务同表不同命名空间，
	// 既避免与调用方自带的键相撞，也让「按前缀找影子」在库里可 grep。
	shadowIdempotencyPrefix = "shadow:"
)

// IsShadowPriority 报告该优先级是否属于影子车道。
func IsShadowPriority(priority int) bool { return priority == ShadowPriority }

// ResolveShadowLaneDepth 返回影子车道上限（<=0 取默认值）。
func ResolveShadowLaneDepth(v int) int {
	if v <= 0 {
		return DefaultMaxShadowPending
	}
	return v
}

// ShadowBaseline 是影子对照的基线身份（strategy 侧的基线 run）。
//
// 只带坐标不带结论：基线是否「正统」由 strategy 的基线身份说了算，本仓不判定。
type ShadowBaseline struct {
	RunID       string `json:"run_id"`
	RunSpecHash string `json:"run_spec_hash"`
}

// ShadowRequest 是一次影子任务的提交输入。
//
// RunSpec 是**已按基线口径锁好**的候选执行参数；口径指纹**不在请求体里**：
// 它由 core 在基线 run 完成时用实际生效值产出，落成 `kind=shadow_spec` 证据，
// 收单按 `baseline.run_id` 读出来搬运（V-25.P2）。调用方自报 hash 会让「同口径」
// 变成调用方的一句声明，那不是证据。
type ShadowRequest struct {
	IdempotencyKey string
	RunSpec        json.RawMessage
	Baseline       ShadowBaseline
	MaxAttempts    int
}

// Validate 检查影子提交的自洽性。坐标缺一不可——缺哪一项，事后的对照都无法成立。
// 口径指纹不在这里判：它来自基线证据（见 Submit），不来自请求体。
func (r ShadowRequest) Validate() error {
	key := strings.TrimSpace(r.IdempotencyKey)
	if key == "" {
		return fmt.Errorf("%w: idempotency_key is required", ErrInvalidInput)
	}
	if len(shadowIdempotencyPrefix)+len(key) > MaxIdempotencyKeyLen {
		return fmt.Errorf("%w: shadow idempotency_key too long (max %d bytes with %q prefix)",
			ErrInvalidInput, MaxIdempotencyKeyLen-len(shadowIdempotencyPrefix), shadowIdempotencyPrefix)
	}
	if len(r.RunSpec) == 0 || !json.Valid(r.RunSpec) {
		return fmt.Errorf("%w: run_spec must be valid JSON", ErrInvalidInput)
	}
	if strings.TrimSpace(r.Baseline.RunID) == "" {
		return fmt.Errorf("%w: baseline.run_id is required", ErrInvalidInput)
	}
	if strings.TrimSpace(r.Baseline.RunSpecHash) == "" {
		return fmt.Errorf("%w: baseline.run_spec_hash is required", ErrInvalidInput)
	}
	return nil
}

// ShadowRun 是一次影子提交的结果：队列里的行 + 落下的证据 + 搬运来的口径指纹。
type ShadowRun struct {
	Record   *RunRecord
	Evidence *EvidenceRecord
	// ShadowSpecHash 是基线 run 的 `kind=shadow_spec` 证据里的口径指纹（原样搬运）。
	ShadowSpecHash string
	// Replayed 表示这次提交命中了既有幂等键（行与证据都已存在）。
	Replayed bool
}

// ShadowOptions 是 ShadowService 的可注入项。
type ShadowOptions struct {
	// Now 返回当前时间（默认 time.Now，统一 UTC）。
	Now func() time.Time
}

// ShadowService 把影子任务写进队列并落证据。
//
// 它只组合两条 port（JobQueue + EvidenceStore），不新增表、不改领取语义：车道隔离
// 靠保留优先级与 `Enqueue` 的深度口径，收尾仍走原有的 Claim / Complete。
type ShadowService struct {
	jobs     JobQueue
	evidence EvidenceStore
	now      func() time.Time
}

// NewShadowService 构造影子提交服务。
//
// jobs / evidence 任一为 nil 直接 panic：没有证据门就没有「对照」可言，没有队列
// 就排不出影子——两种半装配都只会把错误推迟到第一次提交。
func NewShadowService(jobs JobQueue, evidence EvidenceStore, opts ...ShadowOptions) *ShadowService {
	if jobs == nil {
		panic("queue: ShadowService requires a JobQueue")
	}
	if evidence == nil {
		panic("queue: ShadowService requires an EvidenceStore")
	}
	var o ShadowOptions
	if len(opts) > 0 {
		o = opts[0]
	}
	now := o.Now
	if now == nil {
		now = time.Now
	}
	return &ShadowService{jobs: jobs, evidence: evidence, now: now}
}

// Submit 排出一条影子任务并落 `kind=shadow` 证据。
//
// 影子行：保留优先级、**无 parent_job_id**（不进任何父汇总）。幂等键加 `shadow:`
// 前缀后入队，因此重放同一请求拿回同一行、不再重复留证。
//
// 错误：坐标不全 ⇒ ErrInvalidInput；影子车道满 ⇒ ErrShadowLaneFull（**不占**主车道
// 深度，所以主任务不会被影子堵住）；证据写失败 ⇒ 原样上抛（影子行已入队，
// 重放会被「同 kind 同载荷」补上）。
func (s *ShadowService) Submit(ctx context.Context, req ShadowRequest) (ShadowRun, error) {
	if err := req.Validate(); err != nil {
		return ShadowRun{}, err
	}

	// 口径指纹只能来自基线 run 的证据（core 用实际生效值产出）。缺证据 ⇒ 拒绝，
	// 而不是退回「调用方说什么就是什么」：那会把假红换成假绿。
	specHash, err := s.baselineShadowSpecHash(ctx, req.Baseline.RunID)
	if err != nil {
		return ShadowRun{}, err
	}

	row, created, err := s.jobs.Enqueue(ctx, &RunRecord{
		IdempotencyKey: shadowIdempotencyPrefix + strings.TrimSpace(req.IdempotencyKey),
		RequestJSON:    req.RunSpec,
		Priority:       ShadowPriority,
		MaxAttempts:    req.MaxAttempts,
		CreatedAt:      s.now().UTC(),
	})
	if err != nil {
		return ShadowRun{}, err
	}
	if row.ParentJobID != "" {
		// 队列不该替调用方塞父：影子一旦挂上父计划，就会混进父汇总（结果被污染）。
		return ShadowRun{}, fmt.Errorf("queue: shadow run %s unexpectedly carries parent_job_id %q", row.ID, row.ParentJobID)
	}

	payload := shadowEvidencePayload(row.ID, req, specHash)
	evidence, err := s.ensureEvidence(ctx, row.ID, payload)
	if err != nil {
		return ShadowRun{}, err
	}
	return ShadowRun{Record: row, Evidence: evidence, ShadowSpecHash: specHash, Replayed: !created}, nil
}

// baselineShadowSpecHash 从基线 run 的 `kind=shadow_spec` 证据里读口径指纹。
//
// 多条时取最后一条（证据表只追加，写入顺序即时间顺序）：基线若被重跑，最新的
// 锁档才是这次对照的口径。没有证据时错误里点名 run 与 kind —— 执行侧要能直接
// 判断「是基线没跑完（worker 没上报锁档）」还是「拿错了 run」。
func (s *ShadowService) baselineShadowSpecHash(ctx context.Context, baselineRunID string) (string, error) {
	rows, err := s.evidence.ListEvidence(ctx, strings.TrimSpace(baselineRunID))
	if err != nil {
		return "", fmt.Errorf("queue: list evidence for baseline run %s: %w", baselineRunID, err)
	}
	var latest *EvidenceRecord
	for _, row := range rows {
		if row.Kind == EvidenceKindShadowSpec {
			latest = row
		}
	}
	if latest == nil {
		return "", fmt.Errorf("%w: baseline run %q has no kind=%s evidence —— 口径指纹只能由 core 用实际生效值产出（worker 完成上报时带入），收单不接受调用方自报",
			ErrInvalidInput, baselineRunID, EvidenceKindShadowSpec)
	}
	var spec shadow.Spec
	if err := json.Unmarshal(latest.Payload, &spec); err != nil {
		return "", fmt.Errorf("%w: baseline run %q 的 shadow_spec 证据不可解码：%v", ErrInvalidInput, baselineRunID, err)
	}
	if strings.TrimSpace(spec.Hash) == "" {
		return "", fmt.Errorf("%w: baseline run %q 的 shadow_spec 证据没有指纹", ErrInvalidInput, baselineRunID)
	}
	return spec.Hash, nil
}

// shadowEvidencePayload 折出影子证据的载荷（字段名与 `kind=shadow` 的校验一致）。
// 口径指纹是**搬运值**（来自基线证据），不是调用方输入。
func shadowEvidencePayload(runID string, req ShadowRequest, specHash string) json.RawMessage {
	raw, err := json.Marshal(map[string]string{
		"candidate_run_id":       runID,
		"baseline_run_id":        req.Baseline.RunID,
		"baseline_run_spec_hash": req.Baseline.RunSpecHash,
		"shadow_spec_hash":       strings.TrimSpace(specHash),
	})
	if err != nil {
		panic(fmt.Sprintf("queue: marshal shadow evidence: %v", err))
	}
	return raw
}

// ensureEvidence 追加一条影子证据；同一 run 上已有同 kind 同载荷的行时直接返回旧行。
func (s *ShadowService) ensureEvidence(ctx context.Context, runID string, payload json.RawMessage) (*EvidenceRecord, error) {
	canonical, err := Canonicalize(payload)
	if err != nil {
		return nil, fmt.Errorf("queue: canonicalize shadow evidence for run %s: %w", runID, err)
	}
	existing, err := s.evidence.ListEvidence(ctx, runID)
	if err != nil {
		return nil, fmt.Errorf("queue: list evidence for run %s: %w", runID, err)
	}
	for _, row := range existing {
		if row.Kind == EvidenceKindShadow && string(row.Payload) == string(canonical) {
			return row, nil
		}
	}
	saved, err := s.evidence.SaveEvidence(ctx, &EvidenceRecord{
		Kind:    EvidenceKindShadow,
		RunID:   runID,
		Payload: canonical,
	})
	if err != nil {
		return nil, fmt.Errorf("queue: save shadow evidence for run %s: %w", runID, err)
	}
	return saved, nil
}
