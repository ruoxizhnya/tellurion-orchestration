package httpapi

// X5b 父作业 HTTP 面：`POST /api/runs/parents`（batch / walkforward 共用）与
// `GET /api/runs/parents/{id}`（三值汇总 + 逐子状态）。
//
// 端点形状对表 docs/api-schema.md §1「批量 / 前向」。本文件只做传输：严格解码、
// 把 wire 请求折成 internal/plan 的输入、状态码选择。计划展开、身份计算
// （plan_canonical / plan_hash）与汇总口径全部在 internal/plan + internal/parents。

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/ruoxizhnya/tellurion-contracts/run"

	"tellurion-orchestration/internal/plan"
	"tellurion-orchestration/internal/queue"
	"tellurion-orchestration/internal/research"
)

// 提交请求的形状归 contracts/run（CT-04 收编，ORCH-G1）：ParentSubmitRequest /
// ParentBatchRequest / ParentWalkForwardRequest / ParentWindows 在本仓不再复刻。
// 本文件只保留**校验**（kind 二者取一、必填字段点名）与到 plan 输入的折叠。

// parentCountsView 是三值汇总 + 两个派生值。`settled` 与 `pending` 由 total
// 推出，不另存列——落库的是四个计数，读侧不制造第二份真相。
type parentCountsView struct {
	Completed int `json:"completed"`
	Invalid   int `json:"invalid"`
	Failed    int `json:"failed"`
	Pending   int `json:"pending"`
	Settled   int `json:"settled"`
}

func countsOf(parent *queue.ParentRecord) parentCountsView {
	settled := parent.Completed + parent.Invalid + parent.Failed
	return parentCountsView{
		Completed: parent.Completed,
		Invalid:   parent.Invalid,
		Failed:    parent.Failed,
		Pending:   parent.Total - settled,
		Settled:   settled,
	}
}

// parentSubmitBody 是 POST 的响应体（202 新建 / 200 幂等重放）。
//
// walk-forward 追加 core 签发的测试窗锁与它的判据（V-27.P3）；batch 没有这三项，
// 键整段省略（`omitempty` 只压掉 nil/空值，batch 也从不写"unlocked"来凑数）。
type parentSubmitBody struct {
	ParentJobID      string           `json:"parent_job_id"`
	Kind             string           `json:"kind"`
	Status           string           `json:"status"`
	PlanHash         string           `json:"plan_hash"`
	Total            int              `json:"total"`
	Counts           parentCountsView `json:"counts"`
	IdempotentReplay bool             `json:"idempotent_replay,omitempty"`
	TestWindowLock   *run.OOSLock     `json:"test_window_lock,omitempty"`
	OOSStatus        string           `json:"oos_status,omitempty"`
	OOSValid         bool             `json:"oos_valid,omitempty"`
}

// parentChildView 是「逐子状态」的一行。子 run 的结论看 result_status（K9），
// 不看父状态——两轴不合并（docs/dataflow.md §4 第 8 条）。
//
// 三 hash 来自 `run_artifacts`（X0）：`run_spec_hash` 对任何子 run 都取得到
// （`backtest_jobs.request_hash`），`dataset_snapshot_hash` / `artifact_hash`
// 只有留痕已写入时才有——未跑完 / 未产出结果时省略键，不伪造空值。
type parentChildView struct {
	RunID               string     `json:"run_id"`
	Status              string     `json:"status"`
	ResultStatus        *string    `json:"result_status"`
	Error               string     `json:"error,omitempty"`
	RunSpecHash         string     `json:"run_spec_hash"`
	DatasetSnapshotHash string     `json:"dataset_snapshot_hash,omitempty"`
	ArtifactHash        string     `json:"artifact_hash,omitempty"`
	CreatedAt           *time.Time `json:"created_at"`
}

// parentView 是 GET 的响应体：父记录 + 三值汇总 + 逐子状态 + 汇总明细 + 窗锁。
type parentView struct {
	ParentJobID string            `json:"parent_job_id"`
	Kind        string            `json:"kind"`
	Status      string            `json:"status"`
	PlanHash    string            `json:"plan_hash"`
	Total       int               `json:"total"`
	Counts      parentCountsView  `json:"counts"`
	Children    []parentChildView `json:"children"`
	Summary     json.RawMessage   `json:"summary,omitempty"`
	// 测试窗锁与判据（V-27.P3）：读的是**父记录里落库的那份**，不重算、不自评。
	// batch / 历史行是 `unlocked` + false + 无锁（键省略）。
	TestWindowLock *run.OOSLock `json:"test_window_lock,omitempty"`
	OOSStatus      string       `json:"oos_status"`
	OOSValid       bool         `json:"oos_valid"`
	// 产出报告的指针 + 内容指纹（V-27.P3 读面）。没有报告时两个键都省略 ——
	// 不写空串凑数：`"report_ref": ""` 会被读成「报告存在但没有地址」。
	ReportRef   string     `json:"report_ref,omitempty"`
	ReportHash  string     `json:"report_hash,omitempty"`
	CreatedAt   *time.Time `json:"created_at"`
	CompletedAt *time.Time `json:"completed_at"`
	// Registration 是 M0 出口 #4 的 registration 标记（additive）：这条父作业是不是
	// 研究协议 replay 产生的。逐子 run 的标记在 `GET /api/runs/jobs/{id}`。
	Registration research.Registration `json:"registration"`
}

// submitParent 见 docs/api-schema.md §1「批量 / 前向」：新建 202、幂等重放 200。
// 缺幂等键先于领域校验（与 jobs 端点同一 fail-closed 口径，服务端不代生成键）。
func (s *Server) submitParent(w http.ResponseWriter, r *http.Request) {
	var req run.ParentSubmitRequest
	if err := decodeBody(w, r, &req); err != nil {
		writeInvalidParams(w, err)
		return
	}
	if req.IdempotencyKey == "" {
		writeJSON(w, http.StatusBadRequest, errorBody{Error: "idempotency_key is required", Code: "missing_idempotency_key"})
		return
	}

	switch queue.ParentKind(req.Kind) {
	case queue.ParentBatch:
		planReq, err := batchRequest(req)
		if err != nil {
			writeInvalidParams(w, err)
			return
		}
		parent, created, err := s.psvc.SubmitBatch(r.Context(), req.IdempotencyKey, planReq)
		if err != nil {
			writeError(w, err)
			return
		}
		s.writeParentSubmit(w, parent, created)

	case queue.ParentWalkForward:
		base, cfg, days, err := walkForwardRequest(req)
		if err != nil {
			writeInvalidParams(w, err)
			return
		}
		parent, created, err := s.psvc.SubmitWalkForward(r.Context(), req.IdempotencyKey, base, cfg, days)
		if err != nil {
			writeError(w, err)
			return
		}
		s.writeParentSubmit(w, parent, created)

	default:
		writeInvalidParams(w, fmt.Errorf("kind must be %q or %q, got %q",
			queue.ParentBatch, queue.ParentWalkForward, req.Kind))
	}
}

// writeParentSubmit 写提交回执。锁与判据直接读**已落库的父记录**（V-27.P3）：
// 提交回执与 GET 共用同一个来源，两处不会各说一套。
//
// 锁与 `oos_status` / `oos_valid` **必须一起下发**：只给锁不给判据，读的人会自己
// 从 digest 猜「算不算锁定」；只给判据不给锁，又没人能复核这份判据是对哪组折盖的章。
// 判据由签发方写入，本仓只搬运。batch 没有锁，落库值就是 `unlocked` / false
// （与 core 的 `leakage_control` 同一词表），`test_window_lock` 键省略。
func (s *Server) writeParentSubmit(w http.ResponseWriter, parent *queue.ParentRecord, created bool) {
	lock, err := decodeWindowLock(parent)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, submitCode(created), parentSubmitBody{
		ParentJobID:      parent.ID,
		Kind:             string(parent.Kind),
		Status:           string(parent.Status),
		PlanHash:         parent.PlanHash,
		Total:            parent.Total,
		Counts:           countsOf(parent),
		IdempotentReplay: !created,
		TestWindowLock:   lock,
		OOSStatus:        parent.OOSStatus,
		OOSValid:         parent.OOSValid,
	})
}

// decodeWindowLock 把父记录里的锁原字节解成契约形状（nil = 没有锁）。
//
// 解不开就是**存储违约**（写进去的必须是 core 回执里那把锁的原字节）：报内部错误，
// 不吞成「没有锁」—— 吞掉会让一份其实锁过的父作业在读出时变成 unlocked。
func decodeWindowLock(parent *queue.ParentRecord) (*run.OOSLock, error) {
	if len(parent.TestWindowLock) == 0 {
		return nil, nil
	}
	var lock run.OOSLock
	if err := json.Unmarshal(parent.TestWindowLock, &lock); err != nil {
		return nil, fmt.Errorf("parent %s has an undecodable test_window_lock: %w", parent.ID, err)
	}
	return &lock, nil
}

// batchRequest 把 wire 载荷折成 plan.BatchRequest，并拒绝歧义 / 缺字段。
// 展开期错误（空网格、非标量、超上限）由 plan.ExpandBatch 报出并点名参数。
func batchRequest(r run.ParentSubmitRequest) (plan.BatchRequest, error) {
	if r.WalkForward != nil {
		return plan.BatchRequest{}, fmt.Errorf("walkforward must be absent when kind=%q", queue.ParentBatch)
	}
	if r.Batch == nil {
		return plan.BatchRequest{}, fmt.Errorf("batch is required when kind=%q", queue.ParentBatch)
	}
	if len(r.Batch.BaseRunSpec) == 0 {
		return plan.BatchRequest{}, fmt.Errorf("batch.base_run_spec is required")
	}
	return plan.BatchRequest{BaseRunSpec: r.Batch.BaseRunSpec, Grid: r.Batch.Grid}, nil
}

// walkForwardRequest 把 wire 载荷折成 plan 的三元输入，并逐项点名非法字段。
// 日期只接受 `YYYY-MM-DD`（不 trim、不猜）：日历严格递增与窗口参数范围由
// plan.SplitWindows 继续校验。
//
// **隔离带必填**（V-27.P2）：`ParentWalkForwardRequest.Validate` 是唯一判据 ——
// 缺 `purge_embargo`、两项皆 0、任一为负都在这里 400，且不展开任何子 run。
// 没有隔离带的滚动前向报告不能当样本外证据，本仓不代填默认值（默认值也无法自证
// 「测试前就定死」，更不知道策略标签的跨度）。
func walkForwardRequest(r run.ParentSubmitRequest) (json.RawMessage, plan.WindowConfig, []time.Time, error) {
	if r.Batch != nil {
		return nil, plan.WindowConfig{}, nil, fmt.Errorf("batch must be absent when kind=%q", queue.ParentWalkForward)
	}
	if r.WalkForward == nil {
		return nil, plan.WindowConfig{}, nil, fmt.Errorf("walkforward is required when kind=%q", queue.ParentWalkForward)
	}
	wf := r.WalkForward
	if len(wf.BaseRunSpec) == 0 {
		return nil, plan.WindowConfig{}, nil, fmt.Errorf("walkforward.base_run_spec is required")
	}
	if len(wf.TradingDays) == 0 {
		return nil, plan.WindowConfig{}, nil, fmt.Errorf("walkforward.trading_days is required")
	}
	if err := wf.Validate(); err != nil {
		return nil, plan.WindowConfig{}, nil, fmt.Errorf("walkforward: %w", err)
	}

	days := make([]time.Time, len(wf.TradingDays))
	for i, raw := range wf.TradingDays {
		day, err := time.Parse(plan.DateLayout, raw)
		if err != nil {
			return nil, plan.WindowConfig{}, nil,
				fmt.Errorf("walkforward.trading_days[%d] must be YYYY-MM-DD, got %q", i, raw)
		}
		days[i] = day
	}

	cfg, err := foldWindows(wf.Windows, *wf.PurgeEmbargo)
	if err != nil {
		return nil, plan.WindowConfig{}, nil, err
	}
	return wf.BaseRunSpec, cfg, days, nil
}

// foldWindows 把契约的三态窗口（`*int`）+ 隔离带折成生效窗口。
//
// 口径（`tellurion-contracts v0.17.0` AD-5）：`nil` = 未提供 ⇒ plan 的默认
// （250/60/60）；显式 `0` / 负数 ⇒ 400 并点名是哪个窗口。**两件事不许互换**：
//   - 把 nil 折成 0 再走「0 = 默认」，等于把「没填」当成「填了 0」（AD-5 废止的口径）；
//   - 把 0 当成「未提供」，等于把一次非法的窗口请求静默跑成默认窗口——
//     用户以为自己定义了零长度训练段，实际跑的是 250 天。
//
// 隔离带**没有默认值**：传入的是调用方显式给出的 `purge_embargo`（调用点已由
// `ParentWalkForwardRequest.Validate` 保证非 nil 且合计 ≥1），这里只做搬运；
// `Normalize` 仍会再拒一次合计 0（不依赖上游校验的不变量）。
//
// 校验顺序也是口径的一部分：先 Validate 再折叠。反过来的话，`{train_days: 0}`
// 会先被默认值覆盖，0 就再也看不见了。
func foldWindows(w run.ParentWindows, gap run.PurgeEmbargoSpec) (plan.WindowConfig, error) {
	if err := w.Validate(); err != nil {
		return plan.WindowConfig{}, fmt.Errorf("walkforward.windows: %w", err)
	}
	cfg := plan.DefaultWindowConfig()
	if w.TrainDays != nil {
		cfg.TrainDays = *w.TrainDays
	}
	if w.TestDays != nil {
		cfg.TestDays = *w.TestDays
	}
	if w.StepDays != nil {
		cfg.StepDays = *w.StepDays
	}
	if w.MinTrainDays != nil {
		cfg.MinTrainDays = *w.MinTrainDays
	}
	cfg.PurgeDays = gap.PurgeDays
	cfg.EmbargoDays = gap.EmbargoDays
	return cfg, nil
}

// getParent 见 docs/api-schema.md §1：父记录 + 三值汇总 + 逐子状态。
//
// 状态与计数读的是已落库的值（写回入口 = internal/parents.Apply*Summary），
// 不在读路径重算；`children` 由 JobQueue 的可选能力 ParentChildLister 提供，
// 实现不支持时返回空数组而不是伪造状态。
func (s *Server) getParent(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	parent, err := s.psvc.Get(r.Context(), id)
	if err != nil {
		writeError(w, err)
		return
	}

	children := make([]parentChildView, 0)
	if lister, ok := s.q.(queue.ParentChildLister); ok {
		rows, err := lister.ListChildren(r.Context(), id)
		if err != nil {
			writeError(w, err)
			return
		}
		for _, row := range rows {
			child := parentChildView{
				RunID:        row.ID,
				Status:       string(row.Status),
				ResultStatus: resultStatusPtr(row.ResultStatus),
				Error:        row.ErrorMessage,
				RunSpecHash:  row.RequestHash,
				CreatedAt:    timePtr(row.CreatedAt),
			}
			// 只有可能已有留痕的子（终态结论已写）才去读 artifact：pending /
			// running 的子没有结论，查了必然 NotFound，也答不出坐标。
			if s.artifacts != nil && row.ResultStatus != "" {
				art, err := s.artifacts.GetArtifact(r.Context(), row.ID)
				switch {
				case err == nil:
					child.DatasetSnapshotHash = art.DatasetSnapshotHash
					child.ArtifactHash = art.ArtifactHash
				case errors.Is(err, queue.ErrArtifactNotFound):
					// 终态却没有留痕：这里不制造第二个完整性判据——三 hash 的
					// 完整性由 `/provenance` 的 provenance_missing 报，父列表只
					// 如实省略这两列。
				default:
					// 真错误（连接 / 扫描）不吞：吞掉等于把「读坏了」伪装成
					// 「这个子没有留痕」。
					writeError(w, err)
					return
				}
			}
			children = append(children, child)
		}
	}

	lock, err := decodeWindowLock(parent)
	if err != nil {
		writeError(w, err)
		return
	}

	writeJSON(w, http.StatusOK, parentView{
		ParentJobID:    parent.ID,
		Kind:           string(parent.Kind),
		Status:         string(parent.Status),
		PlanHash:       parent.PlanHash,
		Total:          parent.Total,
		Counts:         countsOf(parent),
		Children:       children,
		Summary:        parent.SummaryJSON,
		TestWindowLock: lock,
		OOSStatus:      parent.OOSStatus,
		OOSValid:       parent.OOSValid,
		ReportRef:      parent.ReportRef,
		ReportHash:     parent.ReportHash,
		CreatedAt:      timePtr(parent.CreatedAt),
		CompletedAt:    timePtr(parent.CompletedAt),
		Registration:   s.registrationOf(r.Context(), "", id),
	})
}

// parentReportBody 是 `PATCH /api/runs/parents/{id}/report` 的请求体。
//
// 只有两个字段，且**必须成对**：`report_ref` 是报告指针（`scheme://...`），
// `report_hash` 是报告内容的 sha256。没有「只改其中一个」的语义 —— 换地址不换
// 指纹等于让指针与内容脱钩，那正是这份记录要防的事。
type parentReportBody struct {
	ReportRef  string `json:"report_ref"`
	ReportHash string `json:"report_hash"`
}

// parentReportAck 是写回的回执。复用 GET 的视图没有意义（写路径不列子 run），
// 但坐标必须与原样回显：写的人要能对账「我写进去的是不是这条」。
type parentReportAck struct {
	ParentJobID string `json:"parent_job_id"`
	ReportRef   string `json:"report_ref"`
	ReportHash  string `json:"report_hash"`
}

// setParentReport 记录父作业产出报告的指针与内容指纹（V-27.P3 读面）。
//
// 为什么由编排记这一笔：父作业跑完的产物（逐窗指标 + 汇总）由**读面**按需产出，
// 编排不该为了写这份记录去调 core、也不该把指标内容存进 `parent_jobs`。
// 所以分工是：读面算完、自己存内容，再把「指针 + 指纹」写回父记录 ——
// 父记录从此能回答「这份父作业的报告在哪、是不是当初那份」。
//
// 语义：同值重放幂等（200）；已指向另一份 → 409 `report_conflict`（不覆盖，
// 与 artifact 的留痕同一纪律）。
func (s *Server) setParentReport(w http.ResponseWriter, r *http.Request) {
	var body parentReportBody
	if err := decodeBody(w, r, &body); err != nil {
		writeInvalidParams(w, err)
		return
	}
	if body.ReportRef == "" || body.ReportHash == "" {
		writeInvalidParams(w, errors.New("report_ref and report_hash are both required (它们成对出现：只有地址无法核对内容，只有指纹取不到内容)"))
		return
	}
	parent, err := s.psvc.SetReport(r.Context(), r.PathValue("id"), body.ReportRef, body.ReportHash)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, parentReportAck{
		ParentJobID: parent.ID,
		ReportRef:   parent.ReportRef,
		ReportHash:  parent.ReportHash,
	})
}
