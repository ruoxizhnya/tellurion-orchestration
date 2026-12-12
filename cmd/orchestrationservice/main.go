// Command orchestrationservice 是编排服务的进程装配（X5 的第一个可运行件）。
//
// 今天它做的五件事：连库（DSN 空即拒绝启动）→ 启动迁移（queue.Migrations() 按序
// 幂等执行）→ 全量 HTTP 面（jobs 4 + parents 2 + provenance / 证据读面 1 +
// 重放 1 + 相关性证据 1 + artifacts 1 + workers 8 + 网格 1 + 影子 1 + 技能 3 + research 7
// + M2 T2 报告证据 3 + bundle 1 + 晋级账本 3 + M2 T7 FP 控制面 6 + M3a T2 双跑控制面 8
// + M3b T10 五维监控 2 + M3c T13 再验证触发 2
// = 54 条 `/api/*`，加 `/healthz` / `/readyz`）→ 周期回收（租约过期 + 心跳超时 + 技能租约）
// → 技能宿主 loop + （可选）技能调度触发（仅当 `CORE_BACKTEST_URL` 非空）。
//
// 它**不做**的（都在 docs/ARCHITECTURE.md §9.8 如实登记）：
//   - 不执行回测 run：领取后的内核装配属 core / NT 两侧，本仓没有引擎（§5 边界）；
//   - 不做 worker 进程本身：worker 在 core（`tellurion:cmd/worker`），本仓只提供
//     派活 / 打活 HTTP 面；心跳超时回收走可选接口 queue.WorkerReaper（§9.7 R10）。
//   - 技能宿主不是第二个引擎：它只把技能行上的**锁定参数原字节**与调用方给的
//     回测请求体拼起来，打 core 的 `POST /api/backtest`（ADR 0005）。未配置
//     `CORE_BACKTEST_URL` ⇒ 技能行只入队、不执行（fail-closed，不静默假装跑过）。
//   - 不执行 FP 日循环：runner 本体归 core T8 的 `cmd/paperday`；`CORE_PAPER_URL`
//     未配置 ⇒ FP 的 Start/RunDay 503 `forward_paper_runner_unwired`（fail-closed，
//     不启动一个没人执行的 FP）。
//
// 鉴权（全量 R5，SVC-ORCH-G1，2026-11-09）：`/api/*` 54 条路由全部要凭证；
// `/healthz` / `/readyz` 公开。R5 最小面先由 SVC-ORCH-G2 ④ 覆盖 artifact 写端点。
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/ruoxizhnya/tellurion-kit/auth"
	kithttp "github.com/ruoxizhnya/tellurion-kit/auth/httpadapter"

	"tellurion-orchestration/internal/corelock"
	"tellurion-orchestration/internal/coreskill"
	"tellurion-orchestration/internal/correlation"
	"tellurion-orchestration/internal/dualrun"
	"tellurion-orchestration/internal/evidencebundle"
	"tellurion-orchestration/internal/forwardpaper"
	"tellurion-orchestration/internal/httpapi"
	"tellurion-orchestration/internal/monitor"
	"tellurion-orchestration/internal/parents"
	"tellurion-orchestration/internal/pgstore"
	"tellurion-orchestration/internal/queue"
	"tellurion-orchestration/internal/research"
	"tellurion-orchestration/internal/revalidation"
	"tellurion-orchestration/internal/strategyclient"
)

// Deps 是装配点的依赖，字段一律用**接口类型**：写成具体类型会让
// 「换实现 = 改装配代码」重新出现（core 的 QT-16 为此把 NewEngineDeps 的
// 字段改成了接口）。
type Deps struct {
	Jobs      queue.JobQueue
	Parents   queue.ParentStore
	Workers   queue.WorkerRegistry
	Artifacts queue.ArtifactStore
	Evidence  queue.EvidenceStore
	Reuse     queue.ReuseIndex
	Skills    queue.SkillJobStore
	Store     *pgstore.Store

	// WindowLock 是 core 窗口锁签发端点（V-27.P3）；nil = 未配置 core 基地址，
	// walk-forward 提交据此 fail-closed（503 window_lock_unavailable）。
	WindowLock parents.WindowLockSigner

	// V3 M0-01 C1：协议主账。ResearchStore 非 nil 才注册七条 research 路由；
	// resolver / calendar / universe 缺省时对应能力运行期 fail-closed（见 httpapi）。
	ResearchStore    research.Store
	ResearchResolver research.Resolver
	ResearchCalendar research.CalendarSource
	ResearchUniverse research.UniverseMemberResolver

	// V3 M0-01 C3：OOS 证据的**生产者**（同时是成交数来源与 run 定位门）。
	// nil = 未配置 core 读面 ⇒ 生产端点不注册、结论固定 inconclusive
	//（`trade_count_unavailable` / `oos_evidence_absent`），不伪造「已验证」。
	ResearchOOS research.OOSProducer

	// V3 M2 T7：strategy 定义读面（bundle 的 `strategy_identity`）。
	// nil = STRATEGY_SERVICE_URL 未配置 ⇒ bundle 如实
	// `unavailable + definition_reader_unwired`，不伪造 present。
	DefinitionReader evidencebundle.DefinitionReader

	// V3 M2 T7：ForwardPaper 控制面。FPStore 随启动迁移恒装配（两张表都在
	// queue/ddl.go）；FPRunner nil = CORE_PAPER_URL 未配置 ⇒ Start/RunDay
	// 503 `forward_paper_runner_unwired`（fail-closed，日循环本体归 core T8）。
	FPStore  forwardpaper.Store
	FPRunner forwardpaper.Runner

	// V3 M3a T2：双跑控制面。三张表（dual_run_specs / dual_run_days /
	// authority_switches）随启动迁移恒装配；没有 runner 端口——两链的执行与对比本体
	// 归 core T3，本仓只收日账、判状态、记切换裁决。
	DRStore dualrun.Store

	// V3 M3b T10：五维监控服务。证据账本（run_evidence）恒装配；Reporter 缺省
	// （CORE_PAPER_URL 未配置）⇒ 两条路由里 POST 503 `monitor_reporter_unwired`，
	// GET 照常可读。nil = 未装配（路由不注册）。
	MonitorSvc *monitor.Service

	// V3 M3c T13：八类再验证触发评估。证据账本同上；Source 缺省（CORE_PAPER_URL 未配置）
	// ⇒ POST 运行期 503 `revalidation_source_unwired`，GET 照常可读。
	// 没有后台调度（本单只做显式触发，台账登记为已知边界）。
	RevalidationSvc *revalidation.Service
}

// 编译期断言：装配点声明的 port 必须真能被 pgstore 的实现满足。
var (
	_ queue.JobQueue                  = (*pgstore.Queue)(nil)
	_ queue.KernelAwareJobQueue       = (*pgstore.Queue)(nil)
	_ queue.ParentChildLister         = (*pgstore.Queue)(nil)
	_ queue.CacheCompleter            = (*pgstore.Queue)(nil)
	_ queue.ParentStore               = (*pgstore.Parents)(nil)
	_ queue.WorkerRegistry            = (*pgstore.Registry)(nil)
	_ queue.WorkerReaper              = (*pgstore.Registry)(nil)
	_ queue.ArtifactStore             = (*pgstore.Artifacts)(nil)
	_ queue.EvidenceStore             = (*pgstore.Evidence)(nil)
	_ queue.ReuseIndex                = (*pgstore.ReuseIndex)(nil)
	_ queue.SkillJobStore             = (*pgstore.SkillJobs)(nil)
	_ research.Store                  = (*pgstore.Research)(nil)
	_ forwardpaper.Store              = (*pgstore.ForwardPaper)(nil)
	_ forwardpaper.Runner             = (*forwardpaper.HTTPRunner)(nil)
	_ dualrun.Store                   = (*pgstore.DualRun)(nil)
	_ evidencebundle.DefinitionReader = (*strategyclient.HTTPDefinitionReader)(nil)
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "orchestrationservice:", err)
		os.Exit(1)
	}
}

func run() error {
	var (
		dsnFlag     = flag.String("dsn", "", "PostgreSQL DSN（空则读环境变量 ORCHESTRATION_DSN；两者都空即拒绝启动）")
		addr        = flag.String("addr", "127.0.0.1:8088", "listen address")
		depth       = flag.Int("max-queue-depth", queue.DefaultMaxQueueDepth, "pending 深度上限（达上限提交回 429；R7：阈值属部署，不进契约）")
		maxAttempts = flag.Int("default-max-attempts", queue.DefaultMaxAttempts, "未指定 max_attempts 时的重试预算")
		reapEvery   = flag.Duration("reap-interval", 30*time.Second, "租约回收周期（0 = 关闭）")
		heartbeatTO = flag.Duration("heartbeat-timeout", 90*time.Second, "超过该时长没有心跳的 worker → offline（0 = 关闭；按 worker 心跳间隔配置）")
		workerLease = flag.Duration("worker-lease", httpapi.DefaultWorkerLease, "worker 领取时写入的租约时长（worker 必须在此之前续租）")
		ratePerSec  = flag.Float64("rate-limit", httpapi.DefaultRateLimitPerSecond, "按调用方身份的令牌桶：每秒令牌数（与兄弟仓同口径，<=0 关闭）")
		rateBurst   = flag.Int("rate-limit-burst", httpapi.DefaultRateLimitBurst, "令牌桶突发上限（<=0 关闭）")
		startupTO   = flag.Duration("startup-timeout", 30*time.Second, "连库 + 迁移的超时")
		jwtSecret   = flag.String("jwt-secret", envFirst("JWT_SECRET", "AUTH_JWT_SECRET"),
			"JWT secret shared with core（空 = 回环开放访问；非回环无 secret 拒绝启动）")
		exposure = flag.String("insecure-exposure", os.Getenv("AUTH_INSECURE_EXPOSURE"),
			"显式开放声明（只接受 loopback-published）；有声明时任何绑定都放开写面")
		allowInsecure = flag.Bool("allow-insecure", envBool("AUTH_ALLOW_INSECURE", true),
			"允许无 secret 的降级/开放态（false = JWT_SECRET 必填，缺则拒绝启动）")
		analyticsURL = flag.String("analytics-url", os.Getenv("ANALYTICS_URL"),
			"analytics 基地址（空 = 不装配相关性证据端点，P1c 端点不注册）")
		analyticsToken = flag.String("analytics-token", os.Getenv("ANALYTICS_SERVICE_TOKEN"),
			"调用 analytics 的服务凭证（空 = 不带 Authorization，部署未开鉴权时如此）")
		dataURL = flag.String("data-url", os.Getenv("DATA_URL"),
			"data 服务基地址（V3 M0 C1：研究票池读回/解析 + 交易日历；空 = 不装配，replay fail-closed）")
		dataToken = flag.String("data-token", envFirst("DATA_SERVICE_TOKEN", "SERVICE_TOKEN"),
			"调用 data 的服务凭证（空 = 不带 Authorization）")
		coreBacktestURL = flag.String("core-backtest-url", os.Getenv("CORE_BACKTEST_URL"),
			"core 分析服务基地址：回测入口（/api/backtest）+ 窗口锁签发（/api/walkforward/window-lock）；"+
				"空 = 不装配技能提交面、不启动技能宿主，且 walk-forward 提交 503 window_lock_unavailable")
		corePaperURL = flag.String("core-paper-url", os.Getenv("CORE_PAPER_URL"),
			"core paper 日循环基地址（V3 M2 T8 的 cmd/paperday，/api/paper/run-day）；"+
				"空 = runner 不装配，FP 的 Start/RunDay 503 forward_paper_runner_unwired（fail-closed）")
		strategyURL = flag.String("strategy-url", os.Getenv("STRATEGY_SERVICE_URL"),
			"strategy 服务基地址（V3 M2 T4，/api/strategy-definitions/...）；"+
				"空 = 定义读面不装配，bundle 的 strategy_identity 如实 definition_reader_unwired")
		strategyToken = flag.String("strategy-token", envFirst("STRATEGY_SERVICE_TOKEN", "SERVICE_TOKEN"),
			"调用 strategy 的 service 凭证（空 = 不带 Authorization）")
		coreToken = flag.String("core-token", envFirst("CORE_SERVICE_TOKEN", "SERVICE_TOKEN"),
			"调用 core 的 service 凭证（空 = 不带 Authorization）")
		skillEvery = flag.Duration("skill-interval", time.Second,
			"技能宿主轮询间隔（<=0 取 1s）")
		skillLease = flag.Duration("skill-lease", queue.DefaultSkillLease,
			"技能领取的租约时长（宿主必须在到期前写回；过期由回收接手）")
		skillScheduleFile = flag.String("skill-schedule-file", os.Getenv("SKILL_SCHEDULE_FILE"),
			"技能调度配置 JSON 文件（空 = 不启动调度触发；非空但无执行端 ⇒ 拒绝启动）")
		skillScheduleTick = flag.Duration("skill-schedule-tick", time.Minute,
			"调度器 tick 间隔（<=0 取 1m；去重靠窗口，不靠 tick 频率）")
		skillScheduleMaxPending = flag.Int("skill-schedule-max-pending", queue.DefaultMaxScheduledPending,
			"调度车道 pending 上限（<=0 取默认；宿主没在跑时调度器到上限就跳过本轮）")
		// V3 M3b T10：五维监控的调度触发源（默认关闭 = 不改既有行为）。
		monitorScheduleFile = flag.String("monitor-schedule-file", os.Getenv("MONITOR_SCHEDULE_FILE"),
			"五维监控调度配置 JSON 文件（空 = 不启动调度触发；非空但无 CORE_PAPER_URL ⇒ 拒绝启动）")
		monitorTick = flag.Duration("monitor-tick", time.Minute,
			"五维监控 tick 间隔（<=0 取 1m；去重靠 (definition_hash, period) 幂等键，不靠 tick 频率）")
	)
	flag.Parse()

	// 「显式声明」= 部署者主动写下 AUTH_INSECURE_EXPOSURE=loopback-published，或显式把
	// AUTH_ALLOW_INSECURE / -allow-insecure 置为 true。默认值（未设置）**不算**声明。
	allowInsecureDeclared := insecureDeclared(*allowInsecure)

	dsn, err := resolveDSN(*dsnFlag)
	if err != nil {
		return err
	}

	// 三态启动裁决（2026-11-12 收紧，同日修正第 3 态）：
	//   1. 有 secret                → 全闸；
	//   2. 无 secret + 无显式声明    → 只读降级：读端点公开，写端点 503 auth_unavailable；
	//   3. 无 secret + 显式声明      → 任何绑定都放开（写面无鉴权），启动 WARN 同时写出
	//      「写面无鉴权」与绑定地址；非回环绑定额外点名「已对外暴露」。
	// allowInsecure 来自配置（AUTH_ALLOW_INSECURE / -allow-insecure），不再是代码里的常量。
	mode, err := resolveAuthMode(*jwtSecret, *allowInsecure, allowInsecureDeclared, bindHost(*addr), *exposure)
	if err != nil {
		return fmt.Errorf("auth: %w", err)
	}
	logAuthPosture(mode, *addr)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	startCtx, cancel := context.WithTimeout(ctx, *startupTO)
	defer cancel()

	store, err := pgstore.Open(startCtx, dsn)
	if err != nil {
		return err
	}
	defer store.Close()

	// 启动迁移在监听之前：半套表开始领活比启动失败难查得多（docs/db-schema.md §4）。
	if err := store.Migrate(startCtx); err != nil {
		return err
	}

	workers := store.Registry()
	jobs := store.Queue(workers, pgstore.Options{MaxQueueDepth: *depth, DefaultMaxAttempts: *maxAttempts})
	deps := Deps{
		Jobs:      jobs,
		Parents:   store.Parents(),
		Workers:   workers,
		Artifacts: store.Artifacts(),
		Evidence:  store.Evidence(),
		Reuse:     store.ReuseIndex(),
		Skills:    store.SkillJobs(pgstore.Options{DefaultMaxAttempts: *maxAttempts}),
		Store:     store,
	}

	// 技能宿主需要一个真执行端：core 的 `POST /api/backtest`。URL 空 ⇒ 不起宿主、
	// 也不注册提交面（见 apiOptions）——技能行走不到「看着排上了、其实没人跑」那一步。
	executor, err := skillExecutor(*coreBacktestURL, *coreToken)
	if err != nil {
		return err
	}
	if executor == nil {
		// 没有执行端就**不装任务面**：注册了提交路由等于让人把活排给一个没人跑的
		// 队列（比 404 更难查）。回收也一并跳过——没有生产者就没有过期行。
		deps.Skills = nil
	}

	// 窗口锁签发端点与回测入口**同一个 core 服务**（`cmd/analysis` 同时提供
	// `/api/backtest` 与 `/api/walkforward/window-lock`），所以复用同一个基地址：
	// 多一个只指向同一主机的环境变量，只会多一条会配错、且错了没人发现的开关。
	// 基地址空 ⇒ signer 为 nil ⇒ walk-forward 提交 503（fail-closed，见 httpapi）。
	if url := strings.TrimSpace(*coreBacktestURL); url != "" {
		deps.WindowLock = corelock.New(url, *coreToken, 0)
	}

	// 相关性证据端点需要一个真上游：URL 空 ⇒ 不装配（不注册假端点，
	// 否则「未接通」会被调用方读成「分析说没关系」）。
	runner, err := analyticsRunner(*analyticsURL, *analyticsToken)
	if err != nil {
		return err
	}

	// V3 M0-01 C1：协议主账接线。主账表随启动迁移已建（queue/ddl.go 的
	// run.research_*），store 恒装配 ⇒ 七条 research 路由恒注册；owner 对拍 /
	// 日历 / 成员解析按 DATA_URL / ANALYTICS_URL 装配，缺省时 replay 运行期
	// fail-closed（503），协议登记与读回不受影响。
	deps.ResearchStore = store.Research()
	ownerResolver, err := researchOwnerResolver(*dataURL, *dataToken, *analyticsURL, *analyticsToken)
	if err != nil {
		return err
	}
	if ownerResolver != nil {
		deps.ResearchResolver = ownerResolver
		deps.ResearchUniverse = ownerResolver
	}
	calendar, err := researchCalendar(*dataURL, *dataToken)
	if err != nil {
		return err
	}
	if calendar != nil {
		deps.ResearchCalendar = calendar
	}

	// V3 M0-01 C3：OOS 证据生产者。读的是**同一个** core 分析服务（报告读面
	// `/api/backtest/{id}/report` 与聚合 `/api/walkforward/metrics`），所以同样复用
	// `CORE_BACKTEST_URL`，不多开第二个基地址开关。基地址空 ⇒ 不装配：生产端点
	// 不注册、结论停在 inconclusive（读不到），绝不假装「已经跑过样本外」。
	if url := strings.TrimSpace(*coreBacktestURL); url != "" {
		core, err := research.NewHTTPCore(url, *coreToken)
		if err != nil {
			return fmt.Errorf("research core source: %w", err)
		}
		collector, err := research.NewOOSCollector(deps.Parents, jobs, core, deps.Evidence, deps.Artifacts)
		if err != nil {
			return fmt.Errorf("research oos producer: %w", err)
		}
		deps.ResearchOOS = collector
	}

	// V3 M2 T7：strategy 定义读面接线（T2 留的 DefinitionReader 端口）。
	// STRATEGY_SERVICE_URL 空 ⇒ reader 为 nil + 日志：bundle 如实
	// `definition_reader_unwired`，不伪造 present。
	if url := strings.TrimSpace(*strategyURL); url != "" {
		reader, err := strategyclient.New(url, *strategyToken)
		if err != nil {
			return fmt.Errorf("strategy definition reader: %w", err)
		}
		deps.DefinitionReader = reader
	} else {
		log.Printf("orchestrationservice: STRATEGY_SERVICE_URL 未配置：bundle 的 strategy_identity 如实 definition_reader_unwired（不伪造 present）")
	}

	// V3 M2 T7：ForwardPaper 控制面。spec / run 两张表随启动迁移已建
	// （queue/ddl.go 的 run.forward_paper_*），store 恒装配；runner 端口打
	// `CORE_PAPER_URL`（日循环本体归 core T8 的 cmd/paperday），未配置 ⇒ nil，
	// Start/RunDay 503 forward_paper_runner_unwired（fail-closed）。
	deps.FPStore = store.ForwardPaper()
	// V3 M3a T2：双跑控制面。三张表随启动迁移已建（queue/ddl.go 的
	// run.dual_run_* + run.authority_switches），store 恒装配 ⇒ 八条 dual-runs 路由
	// 恒注册。没有执行端开关：两链跑在 core（T3），控制面只记账。
	deps.DRStore = store.DualRun()
	if url := strings.TrimSpace(*corePaperURL); url != "" {
		runner, err := forwardpaper.NewHTTPRunner(url, *coreToken)
		if err != nil {
			return fmt.Errorf("forward paper runner: %w", err)
		}
		deps.FPRunner = runner
	} else {
		log.Printf("orchestrationservice: CORE_PAPER_URL 未配置：FP runner 不装配，Start/RunDay 503 forward_paper_runner_unwired（日循环本体归 core T8）")
	}

	// V3 M3b T10：五维监控。证据账本恒装配（run_evidence 已在迁移里），reporter 打
	// `CORE_PAPER_URL`（快照由 core T8 的只读端点算，本仓不重算指标）。
	// 未配置 ⇒ nil：POST 503 monitor_reporter_unwired，GET 仍可回读既有证据。
	var monitorReporter monitor.Reporter
	if url := strings.TrimSpace(*corePaperURL); url != "" {
		reporter, err := monitor.NewHTTPReporter(url, *coreToken)
		if err != nil {
			return fmt.Errorf("monitor reporter: %w", err)
		}
		monitorReporter = reporter
	}
	deps.MonitorSvc = monitor.New(monitor.Deps{Reporter: monitorReporter, Evidence: deps.Evidence})

	// V3 M3c T13：八类再验证触发。同一个 `CORE_PAPER_URL`（触发源与 FP / 监控是同一个
	// core paper 服务）；未配置 ⇒ source 为 nil：POST 503 revalidation_source_unwired，
	// GET 仍可回读既有触发行。**不加后台调度**（本单只做显式触发）。
	var revalidationSource revalidation.SourceReader
	if url := strings.TrimSpace(*corePaperURL); url != "" {
		reader, err := revalidation.NewHTTPSourceReader(url, *coreToken)
		if err != nil {
			return fmt.Errorf("revalidation source reader: %w", err)
		}
		revalidationSource = reader
	}
	deps.RevalidationSvc = revalidation.New(revalidation.Deps{Source: revalidationSource, Evidence: deps.Evidence})

	// 心跳回收是可选能力：要开就得真能开，装配期 fail-closed，而不是运行到
	// 第一轮才发现注册表根本没实现它（§9.8 取舍 6 的同一类代价）。
	var reaper queue.WorkerReaper
	if *reapEvery > 0 && *heartbeatTO > 0 {
		var ok bool
		reaper, ok = deps.Workers.(queue.WorkerReaper)
		if !ok {
			return fmt.Errorf("worker registry %T does not implement queue.WorkerReaper: "+
				"关掉 -heartbeat-timeout 才能启动（否则 offline 回收永远不会发生）", deps.Workers)
		}
	}
	if *reapEvery > 0 {
		go reap(ctx, deps.Jobs, deps.Skills, reaper, *reapEvery, *heartbeatTO)
	}

	// 技能宿主：只有执行端就位才启动（fail-closed）。租约为 0 属于部署错误，
	// 在监听之前拒绝——带着 0 租约的宿主会每次领取立刻被判过期。
	if executor != nil {
		if *skillLease <= 0 {
			return fmt.Errorf("-skill-lease must be positive, got %s", *skillLease)
		}
		host := queue.NewSkillHost(deps.Skills, executor, queue.SkillHostOptions{
			Lease:    *skillLease,
			Alarm:    logSkillAlarm{},
			Evidence: deps.Evidence,
		})
		go host.Run(ctx, *skillEvery)
	} else if strings.TrimSpace(*skillScheduleFile) != "" {
		// 配了调度却没有执行端：排进去没人跑，等于把「自动触发」变成静默积压。
		return fmt.Errorf("-skill-schedule-file requires a core executor: set CORE_BACKTEST_URL " +
			"(未配置执行端时不启动调度触发，fail-closed)")
	}

	// 调度触发（ADR 0006）：与宿主同一前提（有执行端）。配置在启动期校验，
	// 任一配置非法 ⇒ 拒绝启动；窗口对齐由 clock 决定，去重由幂等键+唯一索引兜底。
	if executor != nil && strings.TrimSpace(*skillScheduleFile) != "" {
		schedules, err := loadSkillSchedules(*skillScheduleFile)
		if err != nil {
			return err
		}
		scheduler, err := queue.NewSkillScheduler(deps.Skills, schedules, queue.SkillSchedulerOptions{
			MaxScheduledPending: *skillScheduleMaxPending,
			Alarm:               logSkillAlarm{},
		})
		if err != nil {
			return fmt.Errorf("skill scheduler: %w", err)
		}
		go scheduler.Run(ctx, *skillScheduleTick)
		log.Printf("skill scheduler: %d schedule(s) from %s, tick %s",
			len(schedules), *skillScheduleFile, *skillScheduleTick)
	}

	// V3 M3b T10：五维监控调度。默认关闭（不配文件就不启动）；配了文件但 core 的
	// 只读端点没配 ⇒ 拒绝启动（「调度在跑但永远算不出快照」比不跑更糟）。
	if strings.TrimSpace(*monitorScheduleFile) != "" {
		if monitorReporter == nil {
			return fmt.Errorf("-monitor-schedule-file requires CORE_PAPER_URL: " +
				"五维快照由 core 的只读端点计算，未配置时不启动调度（fail-closed）")
		}
		schedules, err := loadMonitorSchedules(*monitorScheduleFile)
		if err != nil {
			return err
		}
		scheduler, err := monitor.NewScheduler(deps.MonitorSvc, schedules, monitor.SchedulerOptions{
			OnError: func(name string, cause error) {
				log.Printf("monitor scheduler: schedule %q failed: %v", name, cause)
			},
		})
		if err != nil {
			return fmt.Errorf("monitor scheduler: %w", err)
		}
		go scheduler.Run(ctx, *monitorTick)
		log.Printf("monitor scheduler: %d schedule(s) from %s, tick %s",
			len(schedules), *monitorScheduleFile, *monitorTick)
	}

	// worker 打活面的两条能力断言（X5c）。放在监听之前：带着「以为会按内核
	// 派活 / 以为会写回父汇总」的进程启动，错误只会在第一次领取 / 第一次上报
	// 时才现形，而那时已经有运行中的行了。
	if _, ok := deps.Jobs.(queue.KernelAwareJobQueue); !ok {
		return fmt.Errorf("job queue %T does not implement queue.KernelAwareJobQueue: "+
			"worker 声明的 kernels 无法生效（拒绝启动）", deps.Jobs)
	}
	if _, ok := deps.Jobs.(queue.ParentChildLister); !ok {
		return fmt.Errorf("job queue %T does not implement queue.ParentChildLister: "+
			"子 run 结论无法重算父汇总（拒绝启动）", deps.Jobs)
	}
	if *workerLease <= 0 {
		return fmt.Errorf("-worker-lease must be positive, got %s", *workerLease)
	}

	var tokens *auth.TokenService
	var authorizer httpapi.Authorizer
	if mode == authModeOpen {
		authorizer = httpapi.NewOpenAuthorizer()
	} else {
		secret := ""
		if mode == authModeEnforced {
			secret = *jwtSecret
		}
		tokens = auth.NewTokenService(auth.Config{JWTSecret: []byte(secret)})
		authorizer = httpapi.NewAuthorizer(tokens)
	}

	api := httpapi.New(deps.Jobs, apiOptions(deps, authorizer, *ratePerSec, *rateBurst, *workerLease, runner)...).Handler()

	srv := &http.Server{
		Addr:              *addr,
		Handler:           newMux(api, deps.Store),
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			log.Printf("orchestrationservice: shutdown: %v", err)
		}
	}()

	log.Printf("orchestrationservice: listening on %s (max_pending=%d, reap=%s, heartbeat_timeout=%s, auth=%t, auth_scope=%s, rate_limit=%g/s burst=%d, analytics=%t, skill_host=%t)",
		*addr, *depth, *reapEvery, *heartbeatTO, mode == authModeEnforced, httpapi.AuthStatus, *ratePerSec, *rateBurst, runner != nil, executor != nil)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("listen: %w", err)
	}
	return nil
}

// resolveDSN 取 flag，其次取环境变量；两者都空即 fail-closed。
//
// 不给默认 DSN：默认值会替部署方猜库，猜错了服务照样起来「正常工作」。
func resolveDSN(fromFlag string) (string, error) {
	if dsn := strings.TrimSpace(fromFlag); dsn != "" {
		return dsn, nil
	}
	if dsn := strings.TrimSpace(os.Getenv("ORCHESTRATION_DSN")); dsn != "" {
		return dsn, nil
	}
	return "", errors.New("no PostgreSQL DSN: pass -dsn or set ORCHESTRATION_DSN " +
		"(本仓不在启动时退回内存队列——那会把「重启即丢」伪装成 durable 部署)")
}

// analyticsRunner 按配置构造相关性上游调用面（P1c）。
//
// URL 空 ⇒ nil：调用方据此**不注册**端点。不注册比注册一个「永远 503」的假端点
// 好——后者会让调用方把「未接通」读成「分析说没关系」。
func analyticsRunner(baseURL, token string) (httpapi.CorrelationRunner, error) {
	if strings.TrimSpace(baseURL) == "" {
		return nil, nil
	}
	client, err := correlation.New(baseURL, correlation.Options{Token: token})
	if err != nil {
		return nil, fmt.Errorf("analytics: %w", err)
	}
	return client, nil
}

// researchOwnerResolver 按配置构造 owner refs 读回门（C1）。
//
// 两个基地址都空 ⇒ nil：协议登记只做形状校验（不声称「已对拍 owner」）。
// 任一非空即构造：未配置的那一侧 Resolve 跳过对拍、ResolveMembers fail-closed
// （见 research.HTTPResolver）——「没配 data」不会伪装成「票池已核实」。
func researchOwnerResolver(dataURL, dataToken, analyticsURL, analyticsToken string) (*research.HTTPResolver, error) {
	if strings.TrimSpace(dataURL) == "" && strings.TrimSpace(analyticsURL) == "" {
		return nil, nil
	}
	resolver, err := research.NewOwnerResolver(research.OwnerHTTPOptions{
		UniverseBaseURL: dataURL,
		LabelBaseURL:    analyticsURL,
		UniverseToken:   dataToken,
		LabelToken:      analyticsToken,
	})
	if err != nil {
		return nil, fmt.Errorf("research owner resolver: %w", err)
	}
	return resolver, nil
}

// researchCalendar 按配置构造交易日历读回门（data 的只读兼容端点）。
// DATA_URL 空 ⇒ nil：replay 503 calendar_unavailable（不猜交易日）。
func researchCalendar(dataURL, dataToken string) (research.CalendarSource, error) {
	if strings.TrimSpace(dataURL) == "" {
		return nil, nil
	}
	cal, err := research.NewHTTPCalendar(dataURL, dataToken)
	if err != nil {
		return nil, fmt.Errorf("research calendar: %w", err)
	}
	return cal, nil
}

// skillSubmitTimeout 覆盖 coreskill.DefaultTimeout（30s）的生产取值。
//
// C1（2026-12-12）：异步提交在 core 侧要过参数锁定闸门、建 job 并落库，30s 在
// 有排队/GC 抖动时会把一次**已提交**的请求误报成 core_unreachable（可重试），
// 重试虽然由幂等键兜住，但诊断上会读成对端不可达。提交本身不跑回测，取 2 分钟
// 足够宽裕；真正的运行预算由 core 的 job 自己掌握。
const skillSubmitTimeout = 2 * time.Minute

// skillExecutor 按配置构造技能执行端（core 的 `POST /api/backtest`）。
//
// URL 空 ⇒ nil：调用方据此**不注册**技能面、不启动宿主。与 analyticsRunner 同一条
// 理由——注册一个没人执行的任务面，会把「未接通」伪装成「已排上」。
func skillExecutor(baseURL, token string) (queue.SkillExecutor, error) {
	if strings.TrimSpace(baseURL) == "" {
		return nil, nil
	}
	client, err := coreskill.New(baseURL, coreskill.Options{Token: token, Timeout: skillSubmitTimeout})
	if err != nil {
		return nil, fmt.Errorf("core backtest: %w", err)
	}
	return client, nil
}

// logSkillAlarm 是生产装配的告警出口：技能执行失败必须留下一条能被人读到的日志
// （行上的 `error_code` 回答「为什么失败」，这里回答「谁该被叫醒」）。
type logSkillAlarm struct{}

// Alarm 实现 queue.SkillAlarm。
func (logSkillAlarm) Alarm(_ context.Context, ev queue.SkillAlarmEvent) error {
	log.Printf("orchestrationservice: SKILL ALARM job=%s skill=%s@%s kind=%s code=%s attempts=%d/%d submitted_by=%s: %s",
		ev.JobID, ev.SkillName, ev.SkillVersion, ev.FailureKind, ev.Code, ev.Attempts, ev.MaxAttempts, ev.SubmittedBy, ev.Message)
	return nil
}

// apiOptions 组装 HTTP 面的装配项。
//
// 抽成纯函数是为了让「证据门接没接、相关性面接没接」成为可测事实：装配漏一项
// 不会在启动时报错，只会在调用方那里表现成一条不存在的路由（404）。
func apiOptions(deps Deps, authorizer httpapi.Authorizer, ratePerSec float64, rateBurst int,
	workerLease time.Duration, runner httpapi.CorrelationRunner) []httpapi.Option {
	opts := []httpapi.Option{
		httpapi.WithParents(deps.Parents),
		httpapi.WithArtifacts(deps.Artifacts),
		httpapi.WithEvidence(deps.Evidence),
		httpapi.WithReuseIndex(deps.Reuse),
		httpapi.WithAuthorizer(authorizer),
		httpapi.WithRateLimit(ratePerSec, rateBurst),
		httpapi.WithWorkers(deps.Workers, httpapi.WorkerOptions{Lease: workerLease}),
	}
	if deps.Skills != nil {
		opts = append(opts, httpapi.WithSkillJobs(deps.Skills))
	}
	if runner != nil {
		opts = append(opts, httpapi.WithCorrelation(runner))
	}
	if deps.WindowLock != nil {
		opts = append(opts, httpapi.WithWindowLockSigner(deps.WindowLock))
	}
	if deps.ResearchStore != nil {
		opts = append(opts, httpapi.WithResearch(deps.ResearchStore, deps.ResearchResolver, deps.ResearchCalendar))
		if deps.ResearchUniverse != nil {
			opts = append(opts, httpapi.WithResearchUniverseMembers(deps.ResearchUniverse))
		}
		if deps.ResearchOOS != nil {
			// 生产者同时是成交数来源与 run 定位门（同一个采集器的三张脸）。
			opts = append(opts, httpapi.WithResearchOOS(deps.ResearchOOS))
		}
	}
	// V3 M2 T3：策略晋级账本。账本表随启动迁移已建（queue/ddl.go 的
	// run.strategy_promotions / run.promotion_reviews），研究账本与证据门齐时
	// 三条 promotions 路由注册；FP 探针（T7）已装配时迁移门禁据此放行
	// forward_paper / 判 champion_candidate 的 finished。
	if deps.Store != nil {
		opts = append(opts, httpapi.WithPromotionLedger(deps.Store.Promotion()))
	}
	// V3 M2 T7：ForwardPaper 控制面六条路由 + 晋级迁移的 FP 探针（同一实例，只读）。
	// runner 未装配不影响注册：Start/RunDay 运行期 503（fail-closed），读面照常可用。
	if deps.FPStore != nil {
		opts = append(opts, httpapi.WithForwardPaper(deps.FPStore, deps.FPRunner))
	}
	// V3 M2 T7：strategy 定义读面（T2 留的端口）。nil 时不装配：
	// bundle 如实 definition_reader_unwired。
	if deps.DefinitionReader != nil {
		opts = append(opts, httpapi.WithDefinitionReader(deps.DefinitionReader))
	}
	// V3 M3a T2：双跑控制面八条路由（spec / start / days / complete / abort /
	// 读面 / 链读面 / 切换记录）。store 恒装配 ⇒ 恒注册。
	if deps.DRStore != nil {
		opts = append(opts, httpapi.WithDualRun(deps.DRStore))
	}
	// V3 M3b T10：五维监控两条路由（触发 + 回读）。reporter 未装配时仍注册：
	// POST 运行期 503 monitor_reporter_unwired，GET 照常回读既有证据。
	if deps.MonitorSvc != nil {
		opts = append(opts, httpapi.WithMonitor(deps.MonitorSvc))
	}
	// V3 M3c T13：再验证触发两条路由。source 未装配时仍注册：POST 运行期 503
	// revalidation_source_unwired，GET 照常回读既有触发行。
	if deps.RevalidationSvc != nil {
		opts = append(opts, httpapi.WithRevalidation(deps.RevalidationSvc))
	}
	return opts
}

// readiness 是 /readyz 的最小依赖面：PG 池可连 + run.* 七表已迁移。
// 声明成接口是为了让探针本身可测（不需要真库）。
type readiness interface {
	Ready(ctx context.Context) error
}

// newMux 把公开探针与业务 HTTP 面拼起来（SVC-ORCH-G4 ②）。
//
// 探针分工固定：
//   - `/healthz` = 进程在监听（text/plain "ok"），不查任何依赖；
//   - `/readyz` = 能接活（PG 可连 + 迁移已执行），未就绪 503 且带原因。
//
// 两者都在鉴权之外：部署面必须无凭证可用。抽成函数是为了能测「探针确实
// 注册了、且 readyz 的判定真的接上了」——这不是靠读代码能断言的事实。
func newMux(api http.Handler, ready readiness) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/", api)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		fmt.Fprintln(w, "ok")
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if ready == nil {
			writeProbe(w, http.StatusServiceUnavailable, map[string]string{"status": "not_ready", "store": "unwired"})
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := ready.Ready(ctx); err != nil {
			writeProbe(w, http.StatusServiceUnavailable, map[string]string{
				"status": "not_ready", "store": "postgres", "error": err.Error(),
			})
			return
		}
		writeProbe(w, http.StatusOK, map[string]string{"status": "ready", "store": "postgres"})
	})
	return mux
}

func writeProbe(w http.ResponseWriter, code int, body map[string]string) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	if err := json.NewEncoder(w).Encode(body); err != nil {
		log.Printf("orchestrationservice: write probe: %v", err)
	}
}

// bindHost 从 -addr 取绑定主机；取不到端口时原样当主机比（空 = 全网卡）。
func bindHost(addr string) string {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return addr
	}
	return host
}

// insecureDeclared 判断部署者是否**主动**声明了放开（第 3 态）。
//
// AUTH_ALLOW_INSECURE 出厂值就是 true（envBool 默认），所以「没设置」不能算声明；
// 只有环境变量实际存在且为 true，或命令行显式给出 -allow-insecure=true 才算。
func insecureDeclared(allowInsecure bool) bool {
	if strings.TrimSpace(os.Getenv("AUTH_ALLOW_INSECURE")) != "" {
		return allowInsecure
	}
	declared := false
	flag.Visit(func(f *flag.Flag) {
		if f.Name == "allow-insecure" {
			declared = allowInsecure
		}
	})
	return declared
}

// authMode 是本进程的鉴权三态（六仓统一口径）。
type authMode int

const (
	// authModeEnforced：有 JWT_SECRET，所有端点过 kit 闸（401 / 403）。
	authModeEnforced authMode = iota
	// authModeDegraded：无 secret、无显式开放声明、回环绑定。读端点公开，写端点 503。
	authModeDegraded
	// authModeOpen：无 secret + 显式声明（loopback-published 或显式 allow-insecure），
	// 任何绑定都放开写面（启动 WARN 点名「写面无鉴权」）。
	authModeOpen
)

// resolveAuthMode 按三态口径裁决启动模式；返回 error = 拒绝启动。
//
// 第 2 态（2026-11-12 二次修正）与兄弟仓统一：无 secret + 无显式声明时必须绑回环，
// 非回环绑定拒绝启动。容器内要绑 0.0.0.0 又想无 secret 跑，只能显式声明（第 3 态），
// 由启动 WARN 承担暴露后果。
//
// 第 3 态（2026-11-12 规则修正）不再因绑定地址拒绝启动：显式声明即允许任何绑定，
// 启动 WARN 负责把「写面无鉴权」与「绑定地址」写清楚；非回环绑定额外点名「已对外暴露」。
func resolveAuthMode(secret string, allowInsecure, allowInsecureDeclared bool, host, exposure string) (authMode, error) {
	if strings.TrimSpace(secret) != "" {
		return authModeEnforced, nil
	}
	switch strings.TrimSpace(exposure) {
	case "":
		if allowInsecureDeclared {
			return authModeOpen, nil
		}
		if !allowInsecure {
			return 0, errors.New("JWT secret missing and insecure mode disabled (AUTH_ALLOW_INSECURE=false) — refusing to start")
		}
		if !kithttp.IsLoopbackHost(host) {
			return 0, fmt.Errorf("JWT secret missing and no explicit AUTH_INSECURE_EXPOSURE declaration; bind %q is not loopback — refusing to start", host)
		}
		return authModeDegraded, nil
	case kithttp.InsecureExposureLoopbackPublished:
		return authModeOpen, nil
	default:
		return 0, fmt.Errorf("unknown AUTH_INSECURE_EXPOSURE %q (only %q is accepted) — refusing to start",
			exposure, kithttp.InsecureExposureLoopbackPublished)
	}
}

// logAuthPosture 打印三态启动 WARN。第 3 态必须同时写清「写面无鉴权」与绑定地址；
// 非回环绑定额外点名「已对外暴露」。
func logAuthPosture(mode authMode, addr string) {
	host := bindHost(addr)
	switch mode {
	case authModeOpen:
		if kithttp.IsLoopbackHost(host) {
			log.Printf("orchestrationservice: WARNING 写面无鉴权（authentication disabled）：绑定地址 %s（回环）；写端点不再校验 token", addr)
			return
		}
		log.Printf("orchestrationservice: WARNING 写面无鉴权（authentication disabled）：绑定地址 %s，已对外暴露；发布层必须回环或前置鉴权网关", addr)
	case authModeDegraded:
		log.Printf("orchestrationservice: WARNING authentication is not configured (no JWT_SECRET)：读端点公开、写端点 503 auth_unavailable；绑定地址 %s", addr)
	}
}

// envBool 解析布尔环境变量；缺省或无法解析时返回 def。
func envBool(name string, def bool) bool {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return def
	}
	v, err := strconv.ParseBool(raw)
	if err != nil {
		return def
	}
	return v
}

// envFirst 按顺序取第一个非空环境变量（core 历史用法 JWT_SECRET、配置口径 AUTH_JWT_SECRET）。
func envFirst(names ...string) string {
	for _, name := range names {
		if v := strings.TrimSpace(os.Getenv(name)); v != "" {
			return v
		}
	}
	return ""
}

// reap 周期回收：租约过期的行（docs/dataflow.md §2 第 7 步）+ 心跳过期的 worker
// （第 8 步的收尾）。两件事同一轮做：它们判的是同一种「owner 已经不在了」，但
// 对象不同——前者是行，后者是派活对象。
//
// 为什么要有它：worker 崩溃后那一行会一直卡在 running，没有 reaper 就没人再派活；
// core 侧的旧做法是**启动时**把 running 刷成 failed（CleanupStaleRunning），
// 多 worker 下等于互相误杀（§9.1 F1），这里按租约过期判定、不按进程生死。
func reap(ctx context.Context, jobs queue.JobQueue, skills queue.SkillJobStore, workers queue.WorkerReaper, every, heartbeatTimeout time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			reapOnce(ctx, jobs, skills, workers, heartbeatTimeout, time.Now().UTC())
		}
	}
}

// reapOnce 是一轮回收。抽出来是为了能测：ticker 循环本身没有可断言的行为，
// 「两个回收都真的被调用」才是。
//
// 技能车道的回收与主队列同轮做：它判的同样是「owner 已经不在了」，只是对象换成了
// `run.skill_jobs`。skills 为 nil（未装配执行端）时跳过——没有生产者就没有过期行。
//
// 失败只记日志、不返回错误：下一轮还会再来（这条腿必须可重入）。把它升级成退出
// 会让一次数据库抖动停掉整个服务。
func reapOnce(ctx context.Context, jobs queue.JobQueue, skills queue.SkillJobStore, workers queue.WorkerReaper, heartbeatTimeout time.Duration, now time.Time) {
	if n, err := jobs.ReapExpired(ctx, now); err != nil {
		log.Printf("orchestrationservice: reap expired leases: %v", err)
	} else if n > 0 {
		log.Printf("orchestrationservice: reaped %d expired leases", n)
	}
	if skills != nil {
		if n, err := skills.ReapExpiredSkills(ctx, now); err != nil {
			log.Printf("orchestrationservice: reap expired skill leases: %v", err)
		} else if n > 0 {
			log.Printf("orchestrationservice: reaped %d expired skill leases", n)
		}
	}
	if workers == nil || heartbeatTimeout <= 0 {
		return
	}
	if n, err := workers.ReapOffline(ctx, now, heartbeatTimeout); err != nil {
		log.Printf("orchestrationservice: reap offline workers: %v", err)
	} else if n > 0 {
		log.Printf("orchestrationservice: marked %d stale workers offline", n)
	}
}

// loadSkillSchedules 读调度配置（JSON 数组；空数组 = 不排任何窗口）。
//
// 解析与形状错误在启动期抛出去：一个格式错的配置文件不该表现为「窗口一直没到」。
// 单条配置的字段校验由 queue.SkillSchedule.Validate（NewSkillScheduler 里逐条调用）。
func loadSkillSchedules(path string) ([]queue.SkillSchedule, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("skill schedules: %w", err)
	}
	var schedules []queue.SkillSchedule
	if err := json.Unmarshal(raw, &schedules); err != nil {
		return nil, fmt.Errorf("skill schedules %s: %w", path, err)
	}
	return schedules, nil
}

// loadMonitorSchedules 读五维监控的调度配置（JSON 数组；空数组 = 不排任何窗口）。
//
// 与技能调度同一条纪律：解析 / 形状错误在启动期抛出去，单条字段校验由
// monitor.MonitorSchedule.Validate（NewScheduler 里逐条调用）。
func loadMonitorSchedules(path string) ([]monitor.MonitorSchedule, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("monitor schedules: %w", err)
	}
	var schedules []monitor.MonitorSchedule
	if err := json.Unmarshal(raw, &schedules); err != nil {
		return nil, fmt.Errorf("monitor schedules %s: %w", path, err)
	}
	return schedules, nil
}
