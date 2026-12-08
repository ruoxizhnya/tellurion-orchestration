// Package httpapi 是 `run` 队列的 HTTP 面（C 组 jobs 4 端点 + X5b 父作业
// 2 端点 + X0 provenance 端点，docs/ARCHITECTURE.md §9.4）。worker 端点属 X5c，
// 不在本切片。
//
// 领域语义全部在 internal/queue + internal/plan（哨兵 → wire code 的映射表 =
// docs/api-schema.md §2）；本包只做传输：严格解码、状态码选择、零值字段转 null。
package httpapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"strconv"
	"time"

	"tellurion-orchestration/internal/dualrun"
	"tellurion-orchestration/internal/evidencebundle"
	"tellurion-orchestration/internal/forwardpaper"
	"tellurion-orchestration/internal/monitor"
	"tellurion-orchestration/internal/parents"
	"tellurion-orchestration/internal/plan"
	"tellurion-orchestration/internal/promotion"
	"tellurion-orchestration/internal/queue"
	"tellurion-orchestration/internal/replay"
	"tellurion-orchestration/internal/research"
	"tellurion-orchestration/internal/revalidation"
)

// MaxBodyBytes 是单个请求体上限。提交的 run_spec 是完整 RunSpec JSON，管理面小 JSON。
const MaxBodyBytes = 1 << 20

// Server 是 jobs 4 端点 + 父作业 2 端点 + provenance / 证据读面 +
// 重放提交 + 相关性证据端点的 HTTP 面。
//
// artifacts / evidence 为 nil 时对应路由不注册：没有留痕表就没有三 hash 可答，
// 注册了只会给一个假的 404「run 从未产出」，把「未装配」伪装成「没产出」。
type Server struct {
	q           queue.JobQueue
	parentStore queue.ParentStore
	psvc        *parents.Service
	artifacts   queue.ArtifactStore
	evidence    queue.EvidenceStore
	reuse       queue.ReuseIndex
	replays     *replay.Service
	shadow      *queue.ShadowService
	skills      queue.SkillJobStore
	correlation CorrelationRunner
	authorizer  Authorizer
	limiter     *rateLimiter
	workers     queue.WorkerRegistry
	workerLease time.Duration
	windowLock  parents.WindowLockSigner
	// V3 M0-01：协议主账（store 为 nil 时七条 research 路由不注册）。
	researchStore     research.Store
	researchResolver  research.Resolver
	researchCalendar  research.CalendarSource
	researchSubmitter research.WalkForwardSubmitter
	researchTrades    research.TradeCountSource
	researchUniverse  research.UniverseMemberResolver
	researchOOS       research.OOSProducer
	// V3 M2 T2：strategy 定义读面（bundle 的 `strategy_identity`）。nil = 未装配，
	// bundle 如实报 `unavailable + definition_reader_unwired`，不伪造 present。
	definitions evidencebundle.DefinitionReader
	// V3 M2 T3：策略晋级账本（store 为 nil 或研究账本 / 证据门缺席时三条
	// promotions 路由不注册）。promo 在 New 收尾构造（装配项齐才建，不建半截）。
	promotionStore promotion.Store
	promo          *promotion.Service
	rsvc           *research.Service
	// V3 M2 T7：ForwardPaper 控制面（store 为 nil 时六条 forward-paper 路由不
	// 注册）。fp 在 New 收尾构造；runner 为 nil 时 Start/RunDay 运行期 503
	// `forward_paper_runner_unwired`（fail-closed）。
	fpStore  forwardpaper.Store
	fpRunner forwardpaper.Runner
	fp       *forwardpaper.Service
	// V3 M3a T2：双跑控制面（store 为 nil 时八条 dual-runs 路由不注册）。
	// dr 在 New 收尾构造（装配项齐才建，不建半截）。
	drStore dualrun.Store
	dr      *dualrun.Service
	// V3 M3b T10：五维监控服务（svc 为 nil 时两条 monitor 路由不注册）。
	monitorSvc *monitor.Service
	// V3 M3c T13：再验证触发评估服务（svc 为 nil 时两条 revalidation 路由不注册）。
	revalidationSvc *revalidation.Service
	mux             *http.ServeMux
}

// Option 是装配可选项（父作业端点需要 ParentStore，单跑 jobs 时不必提供）。
type Option func(*Server)

// WithWindowLockSigner 装配 core 的窗口锁签发端点（V-27.P3）。
//
// 不装配时 walk-forward 提交返回 503 `window_lock_unavailable`，而不是「先跑起来、
// 以后补锁」：没有锁的滚动前向报告不能当样本外证据，静默放行等于生产一份不可采信
// 的证据。批量（batch）与它无关，不受影响。
func WithWindowLockSigner(signer parents.WindowLockSigner) Option {
	return func(s *Server) { s.windowLock = signer }
}

// WithParents 装配 `POST/GET /api/runs/parents` 与 `POST /api/runs/grid`。
// 未提供时这几条路由不注册：没有父表就没法回答，注册了只会给一个假的 404
// 「父记录不存在」。
//
// 父作业的提交会用到两条 port：ParentStore 写 `run.parent_jobs`，JobQueue 写
// 子 run 的 `parent_job_id`。后者就是构造 Server 时的 q，不另立装配项——否则
// 两条路径可能指向不同的队列实现。
//
// service 在 New 的收尾统一构造（不在这里），因为复用索引与证据门可能在本选项
// 之后装配：顺序无关，且不会出现「先拿一半装配项构造」的半截 service。
func WithParents(store queue.ParentStore) Option {
	return func(s *Server) {
		if store != nil {
			s.parentStore = store
		}
	}
}

// WithReuseIndex 装配网格搜索的结果复用门（I-V24.P6）。
//
// 未提供时 `POST /api/runs/grid` 仍可用，但**全部重算**（预算是硬闸，复用是可选的）。
// 复用一旦生效，命中与冲突都要落证据，所以它要求同时装配 WithEvidence——缺了
// 就在装配期 panic，而不是运行到第一次命中才发现无处留证。
func WithReuseIndex(index queue.ReuseIndex) Option {
	return func(s *Server) {
		if index != nil {
			s.reuse = index
		}
	}
}

// WithArtifacts 装配 `GET /api/runs/{id}/provenance`（X0）。
// 未提供时该路由不注册（见 Server 的注释）。
func WithArtifacts(store queue.ArtifactStore) Option {
	return func(s *Server) {
		if store != nil {
			s.artifacts = store
		}
	}
}

// WithEvidence 装配 v2 的门禁证据面（P1a / P1c）：
//   - `GET /api/runs/{id}/evidence`（读）；
//   - `POST /api/runs/replays`（重放提交，入队 + 写 kind=replay 证据）。
//
// 未提供时这两条都不注册：没有证据表就答不出坐标，注册只会给假 404。
func WithEvidence(store queue.EvidenceStore) Option {
	return func(s *Server) {
		if store != nil {
			s.evidence = store
			s.replays = replay.New(s.q, store)
		}
	}
}

// WithCorrelation 装配 `POST /api/runs/jobs/{id}/correlation-evidence`（P1c）。
//
// 依赖证据门：相关性调用成功就是一条证据，没有证据表就没有成功可言。
// 两个装配项顺序无关——校验在 New 的收尾统一做（见下）。
func WithCorrelation(runner CorrelationRunner) Option {
	return func(s *Server) {
		if runner != nil {
			s.correlation = runner
		}
	}
}

// WithSkillJobs 装配技能运行面（I-V40.P3）：
//   - `POST /api/runs/skills`（提交，入队 + 落 `submitted_by`）；
//   - `GET /api/runs/skills/{id}`（读一行：执行了什么、什么口径、谁提交、几次尝试、
//     终态与错误码、对端 core run）；
//   - `GET /api/runs/skills/{id}/evidence`（读该技能行在 `run.run_evidence` 里的
//     证据；需要 WithEvidence 一并装配，ADR 0005 证据表合并）。
//
// 未提供时两条都不注册：没有技能表就答不出「这次技能执行落在哪」，注册只会给
// 一个假的 404。装配了它**不等于**会执行——执行宿主在进程装配层，且只在
// `CORE_BACKTEST_URL` 非空时启动（未配置 = 不执行，fail-closed）。
func WithSkillJobs(store queue.SkillJobStore) Option {
	return func(s *Server) {
		if store != nil {
			s.skills = store
		}
	}
}

// WithDefinitionReader 装配 strategy 的定义读面（V3 M2 T2，bundle 的
// `strategy_identity`）。nil = 不装配：bundle 如实报
// `unavailable + definition_reader_unwired`，不得用「读面没接」伪造 present。
func WithDefinitionReader(reader evidencebundle.DefinitionReader) Option {
	return func(s *Server) {
		if reader != nil {
			s.definitions = reader
		}
	}
}

// WithPromotionLedger 装配策略晋级账本（V3 M2 T3）：
//   - `POST /api/promotions/reviews`（复核声明，append-only）；
//   - `POST /api/promotions/transitions`（晋级迁移，先判边与准入再落账）；
//   - `GET /api/promotions/{definition_hash}`（当前态 + 历史 + 复核摘要）。
//
// 未提供时三条都不注册（同 T2 风格）；且研究账本或证据门缺席时同样不注册——
// 迁移门禁要聚 EvidenceBundle，少一半装配就会把「读不到」伪装成「没有证据」。
func WithPromotionLedger(store promotion.Store) Option {
	return func(s *Server) {
		if store != nil {
			s.promotionStore = store
		}
	}
}

// WithRateLimit 覆盖默认限流（每秒 perSecond 个令牌、突发 burst）。
// perSecond <= 0 或 burst <= 0 ⇒ 关闭限流（仅测试用）。默认值与兄弟仓
// 一致（50 rps / 突发 200），部署参数见 cmd/orchestrationservice 的
// `-rate-limit` / `-rate-limit-burst`。
func WithRateLimit(perSecond float64, burst int) Option {
	return func(s *Server) {
		if perSecond <= 0 || burst <= 0 {
			s.limiter = nil
			return
		}
		s.limiter = newRateLimiter(perSecond, float64(burst))
	}
}

// New 构造 Server 并注册路由。
func New(q queue.JobQueue, opts ...Option) *Server {
	s := &Server{
		q:       q,
		mux:     http.NewServeMux(),
		limiter: newRateLimiter(DefaultRateLimitPerSecond, DefaultRateLimitBurst),
	}
	for _, opt := range opts {
		opt(s)
	}
	// worker 打活面（X5c）：装配期能力断言，fail-closed。ClaimByKernel 是
	// 可选接口——派活装配若不能按内核过滤，就会把「以为按能力派活」变成
	// 静默退回不过滤（docs/ARCHITECTURE.md §9.8 取舍 6）。父汇总写回同理：
	// 没有 ParentChildLister 就重算不出父记录，不能在运行到第一次上报时才发现。
	if s.workers != nil {
		if s.workerLease <= 0 {
			panic("httpapi: WithWorkers requires a positive lease")
		}
		if _, ok := s.q.(queue.KernelAwareJobQueue); !ok {
			panic(fmt.Sprintf("httpapi: WithWorkers requires queue.KernelAwareJobQueue, got %T", s.q))
		}
		if s.psvc != nil {
			if _, ok := s.q.(queue.ParentChildLister); !ok {
				panic(fmt.Sprintf("httpapi: WithParents + WithWorkers requires queue.ParentChildLister, got %T", s.q))
			}
		}
	}
	// 相关性端点没有证据门就没有「成功」可言：装配期 fail-closed，而不是运行到
	// 第一次调用才发现结果无处可写。
	if s.correlation != nil && s.evidence == nil {
		panic("httpapi: WithCorrelation requires WithEvidence")
	}
	// 复用索引没有证据门同理：命中与冲突都要留证，否则「同值」只是口头承诺。
	if s.reuse != nil && s.evidence == nil {
		panic("httpapi: WithReuseIndex requires WithEvidence")
	}
	// 父 service 在装配项全部到位后统一构造：它要用到 q / evidence / reuse / 签发门。
	if s.parentStore != nil {
		s.psvc = parents.New(s.parentStore, s.q, parents.Options{
			Reuse:      s.reuse,
			Evidence:   s.evidence,
			WindowLock: s.windowLock,
		})
	}
	// 影子提交面没有证据门就没有「对照」可言：装配了证据就一并可用（显式提交才生成，
	// 不存在自动影子的开关，所以不需要额外的装配项）。
	if s.evidence != nil {
		s.shadow = queue.NewShadowService(s.q, s.evidence)
	}
	// V3 M2 T7：ForwardPaper 控制面 service。store 装配才建（runner 可缺席，
	// Start/RunDay 运行期 503）；晋级迁移的 FP 探针同一实例（只读）。
	if s.fpStore != nil {
		s.fp = forwardpaper.New(forwardpaper.Deps{Store: s.fpStore, Runner: s.fpRunner})
		s.registerForwardPaperRoutes()
	}
	// V3 M3a T2：双跑控制面 service。store 装配才建；没有 runner 端口——两链的执行
	// 与对比本体归 core T3，本仓只收日账与判状态（设计 D-1）。
	if s.drStore != nil {
		s.dr = dualrun.New(s.drStore)
		s.registerDualRunRoutes()
	}
	// V3 M3b T10：五维监控两条路由（触发 + 回读）。调度触发在进程装配层，
	// 不在 HTTP 面里；端点本身不重算指标（core 只读端点算，设计 D-4）。
	if s.monitorSvc != nil {
		s.registerMonitorRoutes()
	}
	// V3 M3c T13：再验证触发两条路由（评估入账 + 回读）。只产事件、不写状态；
	// core 只读源未配置时 POST 运行期 503 `revalidation_source_unwired`，GET 照常。
	if s.revalidationSvc != nil {
		s.registerRevalidationRoutes()
	}
	// V3 M0-01：协议主账的 service。submitter 复用父作业 service（切窗 / 窗锁都在
	// 那里，本包不复制），parents / evidence / trades 复用已有装配项；任一项缺失时
	// 该能力在运行期 fail-closed（replay 503 / 结论 environment_failed / inconclusive），
	// 不在装配期 panic——协议登记与读回不依赖它们。
	if s.researchStore != nil {
		submitter := s.researchSubmitter
		if submitter == nil {
			submitter = s.psvc
		}
		opts := research.Options{
			Resolver:        s.researchResolver,
			Submitter:       submitter,
			Calendar:        s.researchCalendar,
			UniverseMembers: s.researchUniverse,
			Parents:         s.parentStore,
			Evidence:        s.evidence,
			Trades:          s.researchTrades,
		}
		// 回写腿同时是 locator：replay 只记父作业，结论要靠它把父作业折成
		// 「哪条子 run 上的证据」。用可选接口断言而不是新增装配项——同一个
		// 采集器装两遍只会让人以为有两个生产者。
		if locator, ok := s.researchOOS.(research.OOSLocator); ok {
			opts.OOSLocator = locator
		}
		s.rsvc = research.New(s.researchStore, opts)
	}
	s.mux.HandleFunc("POST /api/runs/jobs", s.guarded(s.submit))
	s.mux.HandleFunc("GET /api/runs/jobs", s.guarded(s.list))
	s.mux.HandleFunc("GET /api/runs/jobs/{id}", s.guarded(s.get))
	s.mux.HandleFunc("DELETE /api/runs/jobs/{id}", s.guarded(s.cancel))
	if s.psvc != nil {
		s.mux.HandleFunc("POST /api/runs/parents", s.guarded(s.submitParent))
		s.mux.HandleFunc("GET /api/runs/parents/{id}", s.guarded(s.getParent))
		// V-27.P3 读面：读面端点算完报告后把「指针 + 指纹」写回父记录。
		// 编排不存指标内容（唯一实现在 core），也不为写这一笔去调 core。
		s.mux.HandleFunc("PATCH /api/runs/parents/{id}/report", s.guarded(s.setParentReport))
		s.mux.HandleFunc("POST /api/runs/grid", s.guarded(s.submitGrid))
	}
	if s.shadow != nil {
		s.mux.HandleFunc("POST /api/runs/shadow", s.guarded(s.submitShadow))
	}
	if s.skills != nil {
		// `GET /api/runs/skills/{id}` 比 catch-all `GET /api/runs/{rest...}` 更具体，
		// 两者可共存（注册期不冲突）。
		s.mux.HandleFunc("POST /api/runs/skills", s.guarded(s.submitSkill))
		s.mux.HandleFunc("GET /api/runs/skills/{id}", s.guarded(s.getSkill))
		if s.evidence != nil {
			// 证据合并后的读面：技能证据在 `run.run_evidence`（kind=skill），
			// 没有证据门就查不出东西，故不注册假端点。
			s.mux.HandleFunc("GET /api/runs/skills/{id}/evidence", s.guarded(s.getSkillEvidence))
		}
	}
	if s.replays != nil {
		s.mux.HandleFunc("POST /api/runs/replays", s.guarded(s.serveReplay))
	}
	if s.evidence != nil {
		s.mux.Handle("POST /api/runs/jobs/{id}/correlation-evidence", s.requireAuth(http.HandlerFunc(s.serveCorrelationEvidence)))
		// B1（I-V43.P5 / ADR-0006）：影子对照结论与样本外结论的写入口。
		s.mux.Handle("POST /api/runs/jobs/{id}/shadow-comparison", s.requireAuth(http.HandlerFunc(s.recordShadowComparison)))
		s.mux.Handle("POST /api/runs/jobs/{id}/oos-evidence", s.requireAuth(http.HandlerFunc(s.recordOOSEvidence)))
	}
	// V3 M2 T2：三类策略级报告证据的写入口。证据门或研究账本缺席时不注册——
	// 写入口做不了 `definition_hash` 绑定校验，注册只会给一个绕过身份的假通道。
	if s.evidence != nil && s.rsvc != nil {
		s.mux.HandleFunc("POST /api/runs/jobs/{id}/batch-event-diff", s.guarded(s.recordBatchEventDiff))
		s.mux.HandleFunc("POST /api/runs/jobs/{id}/investment-validation", s.guarded(s.recordInvestmentValidation))
		s.mux.HandleFunc("POST /api/runs/jobs/{id}/technical-validation", s.guarded(s.recordTechnicalValidation))
	}
	if s.artifacts != nil || s.evidence != nil {
		// catch-all 而不是 `GET /api/runs/{id}/provenance`：后者与
		// `GET /api/runs/parents/{id}` 在 `/api/runs/parents/provenance` 上冲突
		// （互不更具体 ⇒ 注册期 panic）。jobs / parents 都比它具体，仍优先。
		// 同一个 catch-all 承载 provenance 与 evidence 两个子资源（按后缀分派）。
		s.mux.HandleFunc("GET /api/runs/{rest...}", s.guarded(s.runSubresource))
	}
	if s.artifacts != nil {
		// X0 生产者（裁决 ⑱）：唯一写路径。
		s.mux.Handle("POST /api/runs/jobs/{id}/artifacts", s.requireAuth(http.HandlerFunc(s.saveArtifact)))
	}
	if s.workers != nil {
		s.registerWorkerRoutes()
	}
	if s.rsvc != nil {
		// 七条 research 路由。注意 `/api/research/...` 与 `/api/runs/...` 不共享前缀，
		// 与既有 catch-all `GET /api/runs/{rest...}` 无注册冲突。
		s.mux.HandleFunc("POST /api/research/specs", s.guarded(s.registerResearchSpec))
		s.mux.HandleFunc("GET /api/research/specs/{id}/{version}", s.guarded(s.getResearchSpec))
		s.mux.HandleFunc("POST /api/research/protocols", s.guarded(s.registerResearchProtocol))
		s.mux.HandleFunc("GET /api/research/protocols/{id}/{version}", s.guarded(s.getResearchProtocol))
		s.mux.HandleFunc("POST /api/research/protocols/{id}/{version}/replay", s.guarded(s.replayResearchProtocol))
		s.mux.HandleFunc("GET /api/research/protocols/{id}/{version}/trials", s.guarded(s.listResearchTrials))
		s.mux.HandleFunc("GET /api/research/trials/{trial_id}", s.guarded(s.getResearchTrial))
		if s.researchOOS != nil {
			// C3：OOS 证据的**生产者**端点（与既有 `POST /api/runs/jobs/{id}/oos-evidence`
			// 的自报写入口并存，但这一条不接请求体：坐标全部来自父作业的锁 +
			// core 的指标读面）。未装配生产者时不注册——注册一个永远 503 的端点
			// 会让调用方把「没接 core」读成「证据还没产出」。
			s.mux.HandleFunc("POST /api/research/trials/{trial_id}/oos-evidence", s.guarded(s.collectResearchOOSEvidence))
		}
	}
	// V3 M2 T2：EvidenceBundle 读面。研究账本或证据门缺席时不注册——bundle 要
	// 聚 7 类（含 trial 计数），少一半装配就会把「读不到」伪装成「没有」。
	if s.researchStore != nil && s.evidence != nil {
		s.mux.HandleFunc("GET /api/evidence-bundles/{definition_hash}", s.guarded(s.evidenceBundle))
	}
	// V3 M2 T3：策略晋级账本三路由。三件装配（研究账本 / 证据门 / 晋级账本）齐才
	// 注册：迁移门禁聚 bundle，bundle 聚 trial 与证据——少一件就是假读面。
	if s.promotionStore != nil && s.researchStore != nil && s.evidence != nil {
		// Children：trial.run_id 为空时用 parent_job_id 定位承载证据的子 run
		// （设计 v3-0-m0 §4.1）。pgstore.Queue 实现 ParentChildLister；内存 / 精简
		// 实现缺席时保持 nil（空 run_id 的 trial 读不到证据，与旧行为一致）。
		var children research.ChildLister
		if lister, ok := s.q.(queue.ParentChildLister); ok {
			children = lister
		}
		s.promo = promotion.New(promotion.Deps{
			Store:        s.promotionStore,
			Research:     s.researchStore,
			Evidence:     s.evidence,
			Definitions:  s.definitions,
			ForwardPaper: s.fp,
			Children:     children,
		})
		s.mux.HandleFunc("POST /api/promotions/reviews", s.guarded(s.recordPromotionReview))
		s.mux.HandleFunc("POST /api/promotions/transitions", s.guarded(s.applyPromotionTransition))
		s.mux.HandleFunc("GET /api/promotions/{definition_hash}", s.guarded(s.getPromotion))
	}
	return s
}

// Handler 返回 HTTP handler。
func (s *Server) Handler() http.Handler { return s.mux }

type submitRequest struct {
	IdempotencyKey string          `json:"idempotency_key"`
	Priority       int             `json:"priority"`
	RunSpec        json.RawMessage `json:"run_spec"`
}

// statusBody 是提交 / 取消的响应体（§9.4：202 `{job_id, status, result_status}`，
// 幂等重放加 `idempotent_replay:true`；取消 202 `cancelling` / 200 终态）。
type statusBody struct {
	JobID            string  `json:"job_id"`
	Status           string  `json:"status"`
	ResultStatus     *string `json:"result_status"`
	IdempotentReplay bool    `json:"idempotent_replay,omitempty"`
}

// jobView 是 GET 的响应体（§9.4 冻结字段集；时间为零值时出 null）。
type jobView struct {
	JobID           string     `json:"job_id"`
	Status          string     `json:"status"`
	ResultStatus    *string    `json:"result_status"`
	Error           string     `json:"error,omitempty"`
	ResultURI       string     `json:"result_uri,omitempty"`
	RunSpecHash     string     `json:"run_spec_hash"`
	CancelRequested bool       `json:"cancel_requested"`
	CreatedAt       *time.Time `json:"created_at"`
	StartedAt       *time.Time `json:"started_at"`
	CompletedAt     *time.Time `json:"completed_at"`

	// RunSpec 是本 run 的 canonical RunSpec（入队时原样保存的 request_json）。
	// 加字段 = MINOR。GET 恒返回；list 默认省略、`include_spec=1` 时逐行返回
	// ——单条 run_spec 上限 1 MiB，100 行列表不设护栏就成了 100 MiB 的响应
	// 放大面。消费方（core analysis 作业列表）需要「未跑完的 run 也有策略
	// 元数据」，因为结果面只有跑完之后才有载荷。
	RunSpec json.RawMessage `json:"run_spec,omitempty"`

	// Registration 是 M0 出口 #4 的 registration 标记（additive）：这条 run 是不是
	// 研究协议路径产生的；不是 ⇒ `legacy` / `unfrozen` 为真。旧字段一个不动。
	Registration research.Registration `json:"registration"`
}

type listBody struct {
	Jobs  []jobView `json:"jobs"`
	Total int       `json:"total"`
}

// submit 见 §9.4：202 `{job_id, status:"pending", result_status:null}`；幂等命中 →
// 200 + `idempotent_replay:true`。缺键 → 400 `missing_idempotency_key`（先于
// 领域校验：这是本层的 fail-closed ②，服务端不代生成键）。
func (s *Server) submit(w http.ResponseWriter, r *http.Request) {
	var req submitRequest
	if err := decodeBody(w, r, &req); err != nil {
		writeInvalidParams(w, err)
		return
	}
	if req.IdempotencyKey == "" {
		writeJSON(w, http.StatusBadRequest, errorBody{Error: "idempotency_key is required", Code: "missing_idempotency_key"})
		return
	}
	if len(req.RunSpec) == 0 {
		writeInvalidParams(w, errors.New("run_spec is required"))
		return
	}

	rec := queue.RunRecord{
		IdempotencyKey: req.IdempotencyKey,
		Priority:       req.Priority,
		RequestJSON:    req.RunSpec,
	}
	job, created, err := s.q.Enqueue(r.Context(), &rec)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, submitCode(created), statusBody{
		JobID:            job.ID,
		Status:           string(job.Status),
		ResultStatus:     resultStatusPtr(job.ResultStatus),
		IdempotentReplay: !created,
	})
}

// submitCode：新行 202（异步语义：提交即返回，不等待执行）；重放 200。
func submitCode(created bool) int {
	if created {
		return http.StatusAccepted
	}
	return http.StatusOK
}

// get 见 §9.4。
func (s *Server) get(w http.ResponseWriter, r *http.Request) {
	job, err := s.q.Get(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, err)
		return
	}
	view := jobViewOf(job, true)
	view.Registration = s.registrationOf(r.Context(), job.ID, job.ParentJobID)
	writeJSON(w, http.StatusOK, view)
}

func jobViewOf(job *queue.RunRecord, includeSpec bool) jobView {
	view := jobView{
		JobID:           job.ID,
		Status:          string(job.Status),
		ResultStatus:    resultStatusPtr(job.ResultStatus),
		Error:           job.ErrorMessage,
		ResultURI:       job.ResultURI,
		RunSpecHash:     job.RequestHash,
		CancelRequested: job.CancelRequested,
		CreatedAt:       timePtr(job.CreatedAt),
		StartedAt:       timePtr(job.StartedAt),
		CompletedAt:     timePtr(job.CompletedAt),
	}
	if includeSpec {
		view.RunSpec = job.RequestJSON
	}
	return view
}

// cancel 见 §9.4：`running` → 202 `cancelling`（worker 走 AckCancel 确认）；
// `pending` → 200 `cancelled`；终态 → 200 原状态（幂等，重复取消不报错）。
// RequestCancel 返回 nil 时不区分落在哪个分支，重读一次拿真实状态定状态码。
func (s *Server) cancel(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if err := s.q.RequestCancel(r.Context(), id); err != nil {
		writeError(w, err)
		return
	}
	job, err := s.q.Get(r.Context(), id)
	if err != nil {
		writeError(w, err)
		return
	}
	// 取消也是子 run 的结论变化（pending → cancelled）：父汇总要跟着动，
	// 否则父记录会一直等到一个不会再来的回报。running → cancelling 不是终态，
	// SyncSummary 会把它算成 pending（父记录保持 running）。
	if err := s.syncParent(r.Context(), job); err != nil {
		writeError(w, err)
		return
	}
	code := http.StatusOK
	if job.Status == queue.RunCancelling {
		code = http.StatusAccepted
	}
	writeJSON(w, code, statusBody{JobID: job.ID, Status: string(job.Status), ResultStatus: resultStatusPtr(job.ResultStatus)})
}

// list 见 §9.4：`{jobs:[…], total}`。未知枚举值由 queue 拒成 invalid_params（fail-closed）。
//
// total 语义：**本次返回的行数**（List 按 limit 钳制 ≤100）。全量命中数需要
// Count 能力，冻结方法集没有它——PG 实现落地时一并裁决（TASKS 施工②）。
func (s *Server) list(w http.ResponseWriter, r *http.Request) {
	filter, err := listFilterOf(r)
	if err != nil {
		writeInvalidParams(w, err)
		return
	}
	jobs, err := s.q.List(r.Context(), filter)
	if err != nil {
		writeError(w, err)
		return
	}
	views := make([]jobView, 0, len(jobs))
	includeSpec := r.URL.Query().Get("include_spec") == "1"
	// 列表读面同样带 registration 标记：一次批量查账本，不逐行打。
	regs := s.registrationsOf(r.Context(), jobs)
	for i, j := range jobs {
		view := jobViewOf(j, includeSpec)
		view.Registration = regs[i]
		views = append(views, view)
	}
	writeJSON(w, http.StatusOK, listBody{Jobs: views, Total: len(views)})
}

func listFilterOf(r *http.Request) (queue.ListFilter, error) {
	var f queue.ListFilter
	f.Status = queue.RunStatus(r.URL.Query().Get("status"))
	f.ResultStatus = queue.ResultStatus(r.URL.Query().Get("result_status"))
	if raw := r.URL.Query().Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n <= 0 {
			return f, errors.New("limit must be a positive integer")
		}
		f.Limit = n
	}
	return f, nil
}

func resultStatusPtr(rs queue.ResultStatus) *string {
	if rs == "" {
		return nil
	}
	s := string(rs)
	return &s
}

func timePtr(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}

type errorBody struct {
	Error string `json:"error"`
	Code  string `json:"code"`
}

// decodeBody 严格解码：拒未知字段、拒尾随内容、限制体积。
func decodeBody(w http.ResponseWriter, r *http.Request, dst any) error {
	if r.Body == nil {
		return errors.New("request body is required")
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, MaxBodyBytes))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		if errors.Is(err, io.EOF) {
			return errors.New("request body is required")
		}
		return err
	}
	if dec.More() {
		return errors.New("request body must contain a single JSON object")
	}
	return nil
}

// classify 把领域哨兵映射成 wire code（词表唯一真相 = docs/api-schema.md §2）。
func classify(err error) (int, string) {
	switch {
	case errors.Is(err, queue.ErrJobNotFound):
		return http.StatusNotFound, "job_not_found"
	case errors.Is(err, queue.ErrParentNotFound):
		return http.StatusNotFound, "parent_not_found"
	case errors.Is(err, queue.ErrWorkerNotFound):
		return http.StatusNotFound, "worker_not_found"
	case errors.Is(err, queue.ErrArtifactNotFound):
		return http.StatusNotFound, "artifact_not_found"
	case errors.Is(err, queue.ErrArtifactConflict):
		return http.StatusConflict, "artifact_conflict"
	case errors.Is(err, replay.ErrEvidenceNotStored):
		// 入队成功、证据没落：不是 4xx（请求本身没错），也不是「internal」这种
		// 无信息量的码——调用方需要知道「run 在跑但没有坐标」。
		return http.StatusInternalServerError, "evidence_not_stored"
	case errors.Is(err, plan.ErrInvalidRequest):
		return http.StatusBadRequest, "invalid_params"
	case errors.Is(err, parents.ErrWindowLockRejected):
		// core 明确拒收这份窗计划（4xx）：参数语义问题，调用方改了就能过。
		// 不能折成 500 internal —— 那让人以为服务坏了，实际是自己传的参数不合法。
		return http.StatusBadRequest, "invalid_params"
	case errors.Is(err, parents.ErrWindowLockUnavailable):
		// 装配缺失（未配 core 签发端点）：不是调用方的请求错，也不能降级成
		// 「先跑起来、以后再补锁」—— 那会产出不能当样本外证据的报告。
		return http.StatusServiceUnavailable, "window_lock_unavailable"
	case errors.Is(err, parents.ErrWindowLockMismatch):
		// core 与编排切窗分叉：两侧版本/口径漂移，读的人看到的锁不覆盖实际跑的折。
		return http.StatusInternalServerError, "window_lock_mismatch"
	// V3 M0-01：协议主账的具名错误（词表见 docs/api-schema.md §2）。
	// 顺序放在 409/400 通用分支之前：这些哨兵是对外承诺的 code，不能被
	// `ErrInvalidInput` 之类的兜底吞成 invalid_params。
	case errors.Is(err, research.ErrHashMismatch):
		return http.StatusBadRequest, "hash_mismatch"
	// T6：定义身份请求侧校验 / 坐标侧一致性。顺序在 ErrInvalidInput 之前，
	// 让 400 的具名码不被兜底吞成 invalid_params。
	case errors.Is(err, research.ErrDefinitionHashRequired):
		return http.StatusBadRequest, "definition_hash_required"
	case errors.Is(err, research.ErrDefinitionHashInvalid):
		return http.StatusBadRequest, "definition_hash_invalid"
	case errors.Is(err, research.ErrStrategyDefinitionMismatch):
		return http.StatusConflict, "strategy_definition_mismatch"
	// V3 M2 T2：报告证据的定义归属三态。查不到（run 没 trial 行 / M0 遗留 NULL）
	// 是**结论**（409），查不了（账本读失败 / 装配缺席）是**读不到**（503）——
	// 两者不得互相冒充，错误码分开登记。
	case errors.Is(err, research.ErrDefinitionUnbound):
		return http.StatusConflict, "definition_unbound"
	case errors.Is(err, research.ErrDefinitionReaderUnavailable):
		return http.StatusServiceUnavailable, "definition_reader_unavailable"
	// V3 M2 T2：EvidenceBundle 读面的具名错误。协议不存在是 404（读模型对
	// 「这份协议」无话可说）；装配/入参不完整是 400，不塌成 500。
	case errors.Is(err, evidencebundle.ErrProtocolNotFound):
		return http.StatusNotFound, "protocol_not_found"
	case errors.Is(err, evidencebundle.ErrInvalidRequest):
		return http.StatusBadRequest, "invalid_params"
	// V3 M2 T3：策略晋级账本的具名错误（词表见 docs/api-schema.md §2）。顺序在
	// ErrInvalidRequest 兜底之前：这些哨兵是对外承诺的 code。
	case errors.Is(err, promotion.ErrRoleSeparationViolation):
		return http.StatusConflict, "role_separation_violation"
	case errors.Is(err, promotion.ErrAgentCannotApprove):
		return http.StatusBadRequest, "agent_cannot_approve"
	case errors.Is(err, promotion.ErrStageMismatch):
		return http.StatusConflict, "stage_mismatch"
	case errors.Is(err, promotion.ErrSkipLevel):
		return http.StatusConflict, "skip_level"
	case errors.Is(err, promotion.ErrMissingEvidence):
		return http.StatusConflict, "missing_evidence"
	case errors.Is(err, promotion.ErrForwardPaperSpecMissing):
		return http.StatusConflict, "forward_paper_spec_missing"
	case errors.Is(err, promotion.ErrForwardPaperNotFinished):
		return http.StatusConflict, "forward_paper_not_finished"
	// V3 M2 T7：ForwardPaper 控制面的具名错误（词表见 docs/api-schema.md §13）。
	// 顺序在通用兜底之前：这些哨兵是对外承诺的 code。
	case errors.Is(err, forwardpaper.ErrPaperIDConflict):
		return http.StatusConflict, "paper_id_conflict"
	case errors.Is(err, forwardpaper.ErrSpecHashConflict):
		return http.StatusConflict, "spec_hash_conflict"
	case errors.Is(err, forwardpaper.ErrPaperNotFound):
		return http.StatusNotFound, "paper_not_found"
	case errors.Is(err, forwardpaper.ErrNotRunning):
		return http.StatusConflict, "forward_paper_not_running"
	case errors.Is(err, forwardpaper.ErrRunnerUnwired):
		// runner 端口未装配：不是调用方的请求错，也不能降级成「先跑起来再说」
		// ——那等于启动一个没人执行的 FP。
		return http.StatusServiceUnavailable, "forward_paper_runner_unwired"
	case errors.Is(err, forwardpaper.ErrRunnerUnavailable):
		return http.StatusServiceUnavailable, "forward_paper_runner_unavailable"
	case errors.Is(err, forwardpaper.ErrRunnerRejected):
		return http.StatusBadGateway, "forward_paper_runner_rejected"
	case errors.Is(err, forwardpaper.ErrAbortReasonMissing):
		return http.StatusBadRequest, "abort_reason_missing"
	case errors.Is(err, forwardpaper.ErrInvalidTransition):
		return http.StatusConflict, "invalid_transition"
	case errors.Is(err, forwardpaper.ErrInvalidRequest):
		return http.StatusBadRequest, "invalid_params"
	// V3 M3a T2：双跑控制面的具名错误（词表见 docs/api-schema.md §14）。
	// 顺序在通用兜底之前：这些哨兵是对外承诺的 code。
	case errors.Is(err, dualrun.ErrAgentCannotApprove):
		return http.StatusBadRequest, "agent_cannot_approve"
	case errors.Is(err, dualrun.ErrSpecNotFound):
		return http.StatusNotFound, "dual_run_not_found"
	case errors.Is(err, dualrun.ErrSpecConflict):
		return http.StatusConflict, "dual_run_spec_conflict"
	case errors.Is(err, dualrun.ErrNotRunning):
		return http.StatusConflict, "dual_run_not_running"
	case errors.Is(err, dualrun.ErrDayOutOfWindow):
		return http.StatusConflict, "day_outside_window"
	case errors.Is(err, dualrun.ErrDayLedgerIncomplete):
		return http.StatusConflict, "day_ledger_incomplete"
	case errors.Is(err, dualrun.ErrDualRunNotCompleted):
		return http.StatusConflict, "dual_run_not_completed"
	case errors.Is(err, dualrun.ErrConclusionNotAdmissible):
		return http.StatusConflict, "conclusion_not_admissible"
	case errors.Is(err, dualrun.ErrAuthorityMismatch):
		return http.StatusConflict, "authority_mismatch"
	case errors.Is(err, dualrun.ErrSwitchAlreadyRecorded):
		return http.StatusConflict, "switch_already_recorded"
	case errors.Is(err, dualrun.ErrSwitchConflict):
		return http.StatusConflict, "switch_conflict"
	case errors.Is(err, dualrun.ErrInvalidTransition):
		return http.StatusConflict, "invalid_transition"
	case errors.Is(err, dualrun.ErrInvalidRequest):
		return http.StatusBadRequest, "invalid_params"
	// V3 M3b T10：五维监控的具名错误（词表见 docs/api-schema.md §15）。
	// 顺序在通用兜底之前：这些哨兵是对外承诺的 code。
	case errors.Is(err, monitor.ErrSnapshotNotFound):
		return http.StatusNotFound, "monitor_snapshot_not_found"
	case errors.Is(err, monitor.ErrReporterUnwired):
		return http.StatusServiceUnavailable, "monitor_reporter_unwired"
	case errors.Is(err, monitor.ErrReporterUnavailable):
		return http.StatusServiceUnavailable, "monitor_reporter_unavailable"
	case errors.Is(err, monitor.ErrReporterRejected):
		return http.StatusBadGateway, "monitor_reporter_rejected"
	case errors.Is(err, monitor.ErrSnapshotMismatch):
		return http.StatusBadGateway, "monitor_snapshot_mismatch"
	case errors.Is(err, monitor.ErrEvidenceUnwired):
		return http.StatusServiceUnavailable, "monitor_evidence_unwired"
	case errors.Is(err, monitor.ErrEvidenceUnreadable):
		return http.StatusInternalServerError, "monitor_evidence_unreadable"
	case errors.Is(err, monitor.ErrInvalidRequest):
		return http.StatusBadRequest, "invalid_params"
	// V3 M3c T13：再验证触发的具名错误（词表见 docs/api-schema.md §16）。
	// 顺序在通用兜底之前：这些哨兵是对外承诺的 code。
	case errors.Is(err, revalidation.ErrSourceUnwired):
		return http.StatusServiceUnavailable, "revalidation_source_unwired"
	case errors.Is(err, revalidation.ErrSourceUnavailable):
		return http.StatusServiceUnavailable, "revalidation_source_unavailable"
	case errors.Is(err, revalidation.ErrSourceRejected):
		return http.StatusBadGateway, "revalidation_source_rejected"
	case errors.Is(err, revalidation.ErrSourceMismatch):
		return http.StatusBadGateway, "revalidation_source_mismatch"
	case errors.Is(err, revalidation.ErrEvidenceUnwired):
		return http.StatusServiceUnavailable, "revalidation_evidence_unwired"
	case errors.Is(err, revalidation.ErrEvidenceUnreadable):
		return http.StatusInternalServerError, "revalidation_evidence_unreadable"
	case errors.Is(err, revalidation.ErrInvalidRequest):
		return http.StatusBadRequest, "invalid_params"
	case errors.Is(err, promotion.ErrConflict):
		// 同 review_id / transition_hash 不同载荷：与队列幂等键同一档语义。
		return http.StatusConflict, "idempotency_conflict"
	case errors.Is(err, promotion.ErrInvalidRequest):
		return http.StatusBadRequest, "invalid_params"
	case errors.Is(err, research.ErrRefNotFound):
		return http.StatusNotFound, "ref_not_found"
	case errors.Is(err, research.ErrRefHashMismatch):
		return http.StatusConflict, "ref_hash_mismatch"
	case errors.Is(err, research.ErrTrialBudgetExhausted):
		return http.StatusConflict, "trial_budget_exhausted"
	case errors.Is(err, research.ErrLegacyUnfrozen):
		return http.StatusConflict, "legacy_unfrozen"
	case errors.Is(err, research.ErrConflict):
		return http.StatusConflict, "research_conflict"
	case errors.Is(err, research.ErrNotFound):
		return http.StatusNotFound, "research_not_found"
	case errors.Is(err, research.ErrReplayAttemptFailed):
		// 同键重放指向一个已失败的 attempt：不是 4xx（请求没错），也不是 200
		// （那次执行确实没成功）。
		return http.StatusBadGateway, "replay_attempt_failed"
	case errors.Is(err, research.ErrCalendarUnavailable):
		return http.StatusServiceUnavailable, "calendar_unavailable"
	case errors.Is(err, research.ErrSubmitterUnavailable):
		return http.StatusServiceUnavailable, "walkforward_unavailable"
	// C1：票池成员解析门。解析门未装配/不可达是依赖故障（503）；成员不完整
	// 与非研究档是内容状态冲突（409）——请求本身没错，但这份票池不能跑研究 replay。
	case errors.Is(err, research.ErrUniverseResolverUnavailable):
		return http.StatusServiceUnavailable, "universe_resolver_unavailable"
	case errors.Is(err, research.ErrUniverseUnavailable):
		return http.StatusConflict, "universe_unavailable"
	case errors.Is(err, research.ErrUniverseNotResearchOnly):
		return http.StatusConflict, "universe_not_research_only"
	// C3：OOS 证据生产者侧。core 读不到 / 拒绝是依赖面问题（503 / 502）；
	// 「子 run 还没跑完」「锁没复判」「缺 version_hash」是状态问题（409）。
	case errors.Is(err, research.ErrCoreUnavailable):
		return http.StatusServiceUnavailable, "core_unavailable"
	case errors.Is(err, research.ErrCoreRejected):
		return http.StatusBadGateway, "core_rejected"
	case errors.Is(err, research.ErrRunNotReady):
		return http.StatusConflict, "run_not_ready"
	case errors.Is(err, research.ErrRunNotFound):
		return http.StatusConflict, "run_not_found"
	case errors.Is(err, research.ErrReplayNotReady):
		return http.StatusConflict, "replay_not_ready"
	case errors.Is(err, research.ErrWindowLockIncomplete):
		return http.StatusConflict, "window_lock_incomplete"
	case errors.Is(err, research.ErrVersionHashUnavailable):
		return http.StatusConflict, "version_hash_unavailable"
	case errors.Is(err, research.ErrOOSProducerUnavailable):
		return http.StatusServiceUnavailable, "oos_producer_unavailable"
	case errors.Is(err, research.ErrInvalidInput):
		return http.StatusBadRequest, "invalid_params"
	case errors.Is(err, plan.ErrBudgetExceeded):
		// 网格提交的 handler 会先接住并带判决；这里兜住其它路径上的同一哨兵，
		// 不让它退化成 500 `internal`（那会让「超预算」看起来像服务坏了）。
		return http.StatusUnprocessableEntity, "budget_exceeded"
	case errors.Is(err, queue.ErrIdempotencyConflict):
		return http.StatusConflict, "idempotency_conflict"
	case errors.Is(err, queue.ErrQueueFull):
		return http.StatusTooManyRequests, "queue_full"
	case errors.Is(err, queue.ErrShadowLaneFull):
		// 影子车道满只影响影子：主任务不受影响，调用方退避重试即可。
		return http.StatusTooManyRequests, "shadow_lane_full"
	case errors.Is(err, queue.ErrReportConflict):
		// 父作业已指向另一份报告：不覆盖（覆盖等于把两份报告并成一份）。
		// 与 artifact_conflict 同一档：这是身份漂移，不是请求格式错。
		return http.StatusConflict, "report_conflict"
	case errors.Is(err, queue.ErrInvalidTransition):
		return http.StatusConflict, "invalid_transition"
	case errors.Is(err, queue.ErrLeaseLost):
		return http.StatusConflict, "lease_lost"
	case errors.Is(err, queue.ErrWorkerDraining):
		return http.StatusConflict, "worker_draining"
	case errors.Is(err, errKernelFilterUnavailable):
		return http.StatusServiceUnavailable, "kernel_filter_unavailable"
	case errors.Is(err, errParentSummary):
		return http.StatusInternalServerError, "parent_summary_failed"
	case errors.Is(err, queue.ErrInvalidInput):
		return http.StatusBadRequest, "invalid_params"
	default:
		return http.StatusInternalServerError, "internal"
	}
}

func writeInvalidParams(w http.ResponseWriter, err error) {
	writeJSON(w, http.StatusBadRequest, errorBody{Error: err.Error(), Code: "invalid_params"})
}

func writeError(w http.ResponseWriter, err error) {
	status, code := classify(err)
	// 4xx 的原文透传给调用方（便于修正请求），5xx 才隐藏细节。
	msg := err.Error()
	if status == http.StatusInternalServerError {
		log.Printf("httpapi: internal error: %v", err)
		msg = "internal error"
	}
	// 所有 429（queue_full 等）都带 Retry-After：调用方据此区分「队列满」
	// 与「服务坏」，知道何时重试（与限流 429 `rate_limited` 同口径）。
	if status == http.StatusTooManyRequests {
		w.Header().Set("Retry-After", retryAfterSeconds)
	}
	writeJSON(w, status, errorBody{Error: msg, Code: code})
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(body); err != nil {
		log.Printf("httpapi: encode response: %v", err)
	}
}
