package researche2e

// 真实 replay 腿（env-gated）：把 C3 的「登记 → replay → 父作业 → OOS 证据 →
// 三态结论 → 重试计数」跑在**真栈**上（真 orchestration + 真 core WFA + 真 PG），
// 不再用 httptest 夹具与桩。
//
// 为什么必须 env-gated：它打真实服务、会真的提交父作业（干净栈上一次约 6 分钟），
// 并往 `run.*` 主账写行。缺 `C3_REAL_ORCHESTRATION_URL` 时 skip，skip 原因写明
// 「未接线真栈」——不是「通过」。
//
// 坐标一律来自环境变量（带当前 C3 栈的默认值）；**缺坐标必须 t.Fatalf**，不许
// 悄悄用占位值跑出假绿。
//
// 协议身份默认每次运行新开（`c3-real-replay-e2e-<UTC>`）：预算按 attempt 计且
// MaxTrials 冻结为 3，固定 ID 跑三次就会撞 `409 trial_budget_exhausted`。新身份
// **不改变任何冻结参数** —— base_run_spec / 窗口 / purge+embargo / 票池 / 区间逐字
// 相同，所以 `plan_hash` 与既有父作业相同（父作业身份是内容寻址，见
// docs/api-schema.md）：干净栈上它会真的执行，暖栈上幂等复用同一个父作业。
// 两条路都走真提交、真 core 窗锁、真 worker，不复制切窗算法。

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"tellurion-orchestration/internal/research"
)

const (
	envRealURL      = "C3_REAL_ORCHESTRATION_URL"
	envRealTimeout  = "C3_REAL_TIMEOUT"
	envE2EProtocol  = "C3_E2E_PROTOCOL_ID"
	envE2EUniverse  = "C3_E2E_UNIVERSE_ID"
	envE2EUnivVer   = "C3_E2E_UNIVERSE_VERSION"
	envE2EUnivHash  = "C3_E2E_UNIVERSE_HASH"
	envE2ELabel     = "C3_E2E_LABEL_ID"
	envE2ELabelVer  = "C3_E2E_LABEL_VERSION"
	envE2ELabelHash = "C3_E2E_LABEL_HASH"
	envE2ESnapshot  = "C3_E2E_SNAPSHOT_IDENTITY"
	envE2EDataVer   = "C3_E2E_DATA_VERSION"
)

// coord 取坐标：env 优先，缺省兜底；两者都空 ⇒ t.Fatalf（坐标缺失必须响亮）。
func coord(t *testing.T, env, def string) string {
	t.Helper()
	v := strings.TrimSpace(os.Getenv(env))
	if v == "" {
		v = def
	}
	if v == "" {
		t.Fatalf("坐标缺失：%s 未设置且无默认值（真栈腿不许用占位值跑假绿）", env)
	}
	return v
}

type realStack struct {
	base string
	hc   *http.Client
}

func newRealStack(t *testing.T) (*realStack, time.Duration) {
	t.Helper()
	base := strings.TrimRight(strings.TrimSpace(os.Getenv(envRealURL)), "/")
	if base == "" {
		t.Skipf("%s 未设置：真栈腿未接线（这不是通过）", envRealURL)
	}
	timeout := 30 * time.Minute
	if raw := strings.TrimSpace(os.Getenv(envRealTimeout)); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil {
			t.Fatalf("%s=%q 不是合法时长: %v", envRealTimeout, raw, err)
		}
		timeout = d
	}
	return &realStack{base: base, hc: &http.Client{Timeout: 60 * time.Second}}, timeout
}

// call 打真栈；want 列出可接受的状态码，全部不中即 t.Fatalf（带响应体）。
func (c *realStack) call(t *testing.T, method, path string, body any, want ...int) []byte {
	t.Helper()
	var rdr io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal %s %s: %v", method, path, err)
		}
		rdr = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, c.base+path, rdr)
	if err != nil {
		t.Fatalf("new request %s %s: %v", method, path, err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read %s %s: %v", method, path, err)
	}
	for _, w := range want {
		if resp.StatusCode == w {
			return raw
		}
	}
	t.Fatalf("%s %s = %d, want one of %v: %s", method, path, resp.StatusCode, want, string(raw))
	return nil
}

type realCounts struct {
	Completed int `json:"completed"`
	Invalid   int `json:"invalid"`
	Failed    int `json:"failed"`
	Pending   int `json:"pending"`
	Settled   int `json:"settled"`
}

type realParent struct {
	ParentJobID string     `json:"parent_job_id"`
	Kind        string     `json:"kind"`
	Status      string     `json:"status"`
	PlanHash    string     `json:"plan_hash"`
	Total       int        `json:"total"`
	Counts      realCounts `json:"counts"`
	OOSStatus   string     `json:"oos_status"`
	OOSValid    bool       `json:"oos_valid"`
	ReportRef   string     `json:"report_ref"`
	ReportHash  string     `json:"report_hash"`
}

// awaitParent 轮询到全部单元结算；失败 / 无效单元 ⇒ t.Fatalf（不许把半成品当完成）。
func (c *realStack) awaitParent(t *testing.T, id string, timeout time.Duration) realParent {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		raw := c.call(t, http.MethodGet, "/api/runs/parents/"+id, nil, http.StatusOK)
		var p realParent
		if err := json.Unmarshal(raw, &p); err != nil {
			t.Fatalf("decode parent %s: %v (%s)", id, err, string(raw))
		}
		if p.Total > 0 && p.Counts.Settled >= p.Total {
			if p.Counts.Failed > 0 || p.Counts.Invalid > 0 {
				t.Fatalf("父作业 %s 有失败/无效单元（不得当完成）: %+v", id, p.Counts)
			}
			return p
		}
		if time.Now().After(deadline) {
			t.Fatalf("父作业 %s 未在 %s 内收敛: %s", id, timeout, string(raw))
		}
		time.Sleep(5 * time.Second)
	}
}

type realReplayBody struct {
	TrialID          string `json:"trial_id"`
	Attempt          int    `json:"attempt"`
	ParentJobID      string `json:"parent_job_id"`
	Status           string `json:"status"`
	ProtocolHash     string `json:"protocol_hash"`
	IdempotentReplay bool   `json:"idempotent_replay"`
	Created          bool   `json:"created"`
}

type realEvidence struct {
	EvidenceID  string          `json:"evidence_id"`
	Kind        string          `json:"kind"`
	SubjectKind string          `json:"subject_kind"`
	SubjectID   string          `json:"subject_id"`
	RunID       string          `json:"run_id"`
	Payload     json.RawMessage `json:"payload"`
	PayloadHash string          `json:"payload_hash"`
}

type realTrial struct {
	ProtocolHash    string    `json:"protocol_hash"`
	ProtocolID      string    `json:"protocol_id"`
	ProtocolVersion string    `json:"protocol_version"`
	TrialID         string    `json:"trial_id"`
	Attempt         int       `json:"attempt"`
	ParentJobID     string    `json:"parent_job_id"`
	Status          string    `json:"status"`
	Reason          string    `json:"reason"`
	CreatedAt       time.Time `json:"created_at"`
}

type realConclusion struct {
	Status     string `json:"status"`
	Reason     string `json:"reason"`
	ReportRef  string `json:"report_ref"`
	ReportHash string `json:"report_hash"`
}

type realTrialView struct {
	TrialID    string         `json:"trial_id"`
	Attempts   []realTrial    `json:"attempts"`
	Conclusion realConclusion `json:"conclusion"`
}

type realTrialsView struct {
	TrialCount int         `json:"trial_count"`
	Trials     []realTrial `json:"trials"`
}

// TestRealReplayAgainstStack 是 C3 的真栈腿：登记 → replay → 父作业收敛 →
// OOS 证据（无入参生产端点）→ 三态结论 → 重试（新 attempt / 旧保留 / 计数 +1）。
//
// 结论断言口径：`passed` / `failed` / `inconclusive` 都是**合法真实结论**（设计 §6.1
// + ADR-052），只记日志不判红；`environment_failed` / `uncovered` 意味着依赖故障或
// 未执行 —— 本腿要证明链路是通的，出现这两态即 t.Fatalf。
func TestRealReplayAgainstStack(t *testing.T) {
	stack, timeout := newRealStack(t)

	universe := research.ObjectRef{
		ID:          coord(t, envE2EUniverse, "c3-replay-50-real"),
		Version:     coord(t, envE2EUnivVer, "v1"),
		ContentHash: coord(t, envE2EUnivHash, "d679161f9cb6c4bb38c988c3561992f07a5e59cf01ff44a13a558a7331aaab2a"),
	}
	label := research.ObjectRef{
		ID:          coord(t, envE2ELabel, "label-momentum-v1"),
		Version:     coord(t, envE2ELabelVer, "v1"),
		ContentHash: coord(t, envE2ELabelHash, "5ff602e3817732ed2c25747bc158d33d6d01b675337c08ccc45a1a5559b406b5"),
	}
	snapshotIdentity := coord(t, envE2ESnapshot, "818340287695feebe704f7ddfe6a74a9d8bd1bd3564bf9f43cc44271173fab42")
	dataVersion := coord(t, envE2EDataVer, "1d:2026-11-13+n=41224#c=730d469802cb14a4")

	// 1) 登记 ResearchSpec（与 C3 同一身份：幂等 200 / 首次 201）。
	spec := research.ResearchSpec{
		ResearchID:            "c3-real-replay",
		Version:               "v1",
		Owner:                 "research-desk",
		InvestmentQuestion:    "动量在 2025-01-02..2026-11-13 的 A 股样本外是否仍有超额？",
		EconomicHypothesis:    "调整滞后导致的价格动量延续",
		CounterHypotheses:     []string{"流动性溢价", "样本内过拟合"},
		AssetScope:            []string{"a_share"},
		AccountScope:          "paper",
		Benchmark:             "hs300",
		PredictionHorizonDays: 10,
		HoldingHorizonDays:    10,
		CapacityBudget:        1000000,
		RiskBudget:            0.1,
		ForbiddenScope:        []string{},
		DataRights:            "internal",
		DecisionRights:        "head",
		ApprovalPolicy:        "two-eyes",
		RegistrationMode:      research.RegistrationRetrospectiveReplay,
		EvidenceEligibility:   research.EligibilityResearchOnly,
	}
	spec.ContentHash = research.ResearchSpecHash(spec)
	if err := research.ValidateSpec(spec); err != nil {
		t.Fatalf("spec 形状非法（坐标漂移，不是环境问题）: %v", err)
	}
	var specView struct {
		ResearchID  string `json:"research_id"`
		ContentHash string `json:"content_hash"`
		Created     bool   `json:"created"`
	}
	raw := stack.call(t, http.MethodPost, "/api/research/specs", spec, http.StatusCreated, http.StatusOK)
	if err := json.Unmarshal(raw, &specView); err != nil {
		t.Fatalf("decode spec: %v (%s)", err, string(raw))
	}
	if specView.ContentHash != spec.ContentHash {
		t.Fatalf("spec content_hash = %s, want %s（服务端重算与客户端不一致）", specView.ContentHash, spec.ContentHash)
	}

	// 2) 登记协议：冻结参数与 C3 逐字相同，只换协议身份以取得独立预算。
	protocolID := strings.TrimSpace(os.Getenv(envE2EProtocol))
	if protocolID == "" {
		protocolID = "c3-real-replay-e2e-" + time.Now().UTC().Format("20060102150405")
	}
	proto := research.ResearchProtocol{
		ProtocolID:  protocolID,
		Version:     "v1",
		ResearchRef: research.ObjectRef{ID: spec.ResearchID, Version: spec.Version, ContentHash: spec.ContentHash},
		SnapshotRef: research.SnapshotRef{
			DatasetIdentity: snapshotIdentity,
			DataVersion:     &dataVersion,
			Source:          "data-service GET /datasets/resolve (as_of=2026-12-07T00:00:00Z, freq=1d, adjustment=qfq)",
		},
		UniverseRef: universe,
		LabelRef:    label,
		BaseRunSpec: research.BaseRunSpec{
			Strategy: "momentum",
			StrategyParams: map[string]research.Scalar{
				"top_n":         scalarOf(5),
				"lookback_days": scalarOf(10),
			},
			StartDate:      "2025-01-02",
			EndDate:        "2026-11-13",
			InitialCapital: 1000000,
			CommissionRate: 0.0003,
			SlippageRate:   0.001,
			FillTiming:     research.FillTimingNextOpen,
			Seed:           7,
		},
		WFAPlan:      research.WalkForwardPlan{TrainDays: 90, TestDays: 90, StepDays: 90, MinTrainDays: 45},
		PurgeEmbargo: research.PurgeEmbargo{PurgeDays: 2, EmbargoDays: 2},
		ParameterSpace: map[string]research.Scalar{
			"top_n":         scalarOf(5),
			"lookback_days": scalarOf(10),
		},
		TrialBudget:               research.TrialBudget{MaxTrials: 3, CountingRule: research.CountingRuleAttempts},
		PrimaryMetric:             "avg_test_sharpe",
		SecondaryMetrics:          []string{"avg_degradation"},
		RiskConstraints:           "dd 20%",
		CostModelRef:              "fees.a-share/v1",
		ExecutionAssumptions:      "next_open",
		RandomSeeds:               []int64{7},
		StoppingRules:             []string{"budget"},
		PassFailInconclusiveRules: "§6.1",
		RegistrationMode:          research.RegistrationRetrospectiveReplay,
		EvidenceEligibility:       research.EligibilityResearchOnly,
		FrozenAt:                  "2026-12-07T00:00:00Z",
	}
	proto.ContentHash = research.ResearchProtocolHash(proto)
	if err := research.ValidateProtocol(proto); err != nil {
		t.Fatalf("protocol 形状非法（坐标漂移，不是环境问题）: %v", err)
	}
	var protoView struct {
		ProtocolID  string `json:"protocol_id"`
		ContentHash string `json:"content_hash"`
		Created     bool   `json:"created"`
	}
	raw = stack.call(t, http.MethodPost, "/api/research/protocols", proto, http.StatusCreated, http.StatusOK)
	if err := json.Unmarshal(raw, &protoView); err != nil {
		t.Fatalf("decode protocol: %v (%s)", err, string(raw))
	}
	if protoView.ContentHash != proto.ContentHash {
		t.Fatalf("protocol content_hash = %s, want %s", protoView.ContentHash, proto.ContentHash)
	}

	// 3) replay：真提交，走 core 窗锁 + 真 worker。
	firstKey := protocolID + "-a1"
	var replay realReplayBody
	raw = stack.call(t, http.MethodPost,
		"/api/research/protocols/"+protocolID+"/v1/replay",
		map[string]string{"idempotency_key": firstKey, "definition_hash": e2eDefinitionHash},
		http.StatusAccepted, http.StatusOK)
	if err := json.Unmarshal(raw, &replay); err != nil {
		t.Fatalf("decode replay: %v (%s)", err, string(raw))
	}
	if replay.TrialID == "" || replay.ParentJobID == "" || replay.Attempt != 1 {
		t.Fatalf("replay = %+v, want 非空 trial_id/parent_job_id 且 attempt=1", replay)
	}
	if replay.ProtocolHash != proto.ContentHash {
		t.Fatalf("replay protocol_hash = %s, want %s", replay.ProtocolHash, proto.ContentHash)
	}
	t.Logf("replay: trial_id=%s attempt=%d parent_job_id=%s status=%s created=%v",
		replay.TrialID, replay.Attempt, replay.ParentJobID, replay.Status, replay.Created)

	// 4) 父作业收敛（真 core WFA；干净栈约 6 分钟）。
	parent := stack.awaitParent(t, replay.ParentJobID, timeout)
	t.Logf("parent: kind=%s status=%s total=%d counts=%+v oos_status=%s oos_valid=%v plan_hash=%s",
		parent.Kind, parent.Status, parent.Total, parent.Counts, parent.OOSStatus, parent.OOSValid, parent.PlanHash)
	if parent.OOSStatus != "locked" || !parent.OOSValid {
		t.Fatalf("父作业窗锁未签发：oos_status=%s oos_valid=%v（core 窗锁是唯一权威）",
			parent.OOSStatus, parent.OOSValid)
	}

	// 5) OOS 证据：**无入参**生产端点（调用方传任何字段都会被拒）。
	var ev realEvidence
	raw = stack.call(t, http.MethodPost,
		"/api/research/trials/"+replay.TrialID+"/oos-evidence", nil,
		http.StatusCreated, http.StatusOK)
	if err := json.Unmarshal(raw, &ev); err != nil {
		t.Fatalf("decode oos evidence: %v (%s)", err, string(raw))
	}
	if ev.Kind != "oos" || ev.SubjectKind != "run" || strings.TrimSpace(ev.SubjectID) == "" {
		t.Fatalf("OOS 证据坐标不对：kind=%s subject_kind=%s subject_id=%s", ev.Kind, ev.SubjectKind, ev.SubjectID)
	}
	if len(ev.PayloadHash) != 64 {
		t.Fatalf("OOS payload_hash = %q, want 64 位 hex", ev.PayloadHash)
	}
	t.Logf("oos evidence: id=%s subject=%s/%s payload_hash=%s", ev.EvidenceID, ev.SubjectKind, ev.SubjectID, ev.PayloadHash)

	// 6) 三态结论（读面；passed/failed/inconclusive 都是合法真实结论）。
	var view realTrialView
	raw = stack.call(t, http.MethodGet, "/api/research/trials/"+replay.TrialID, nil, http.StatusOK)
	if err := json.Unmarshal(raw, &view); err != nil {
		t.Fatalf("decode trial: %v (%s)", err, string(raw))
	}
	t.Logf("conclusion: %s/%s report_ref=%s report_hash=%s",
		view.Conclusion.Status, view.Conclusion.Reason, view.Conclusion.ReportRef, view.Conclusion.ReportHash)
	switch view.Conclusion.Status {
	case research.StatusPassed, research.StatusFailed, research.StatusInconclusive:
		// 合法真实结论：failed 也是平台侧通过（ADR-052），不改参数、不放宽判据。
	default:
		t.Fatalf("结论 = %s/%s：本腿要证明链路是通的，environment_failed / uncovered 视为未通过",
			view.Conclusion.Status, view.Conclusion.Reason)
	}
	if len(view.Attempts) != 1 {
		t.Fatalf("attempts = %d, want 1", len(view.Attempts))
	}
	firstAttempt := view.Attempts[0]

	// 7) 重试：新 attempt 可见、旧 attempt 保留、计数 +1（预算按 attempt 计）。
	var retry realReplayBody
	raw = stack.call(t, http.MethodPost,
		"/api/research/protocols/"+protocolID+"/v1/replay",
		map[string]string{"idempotency_key": protocolID + "-a2", "definition_hash": e2eDefinitionHash, "trial_id": replay.TrialID},
		http.StatusAccepted, http.StatusOK)
	if err := json.Unmarshal(raw, &retry); err != nil {
		t.Fatalf("decode retry: %v (%s)", err, string(raw))
	}
	if retry.TrialID != replay.TrialID || retry.Attempt != 2 {
		t.Fatalf("retry = %+v, want 同 trial 且 attempt=2", retry)
	}
	raw = stack.call(t, http.MethodGet, "/api/research/trials/"+replay.TrialID, nil, http.StatusOK)
	if err := json.Unmarshal(raw, &view); err != nil {
		t.Fatalf("decode trial after retry: %v (%s)", err, string(raw))
	}
	if len(view.Attempts) != 2 {
		t.Fatalf("重试后 attempts = %d, want 2（新 attempt 可见 + 旧 attempt 保留）", len(view.Attempts))
	}
	if view.Attempts[0].Attempt != 1 || view.Attempts[1].Attempt != 2 {
		t.Fatalf("attempt 顺序 = %d/%d, want 1/2", view.Attempts[0].Attempt, view.Attempts[1].Attempt)
	}
	// 旧 attempt 必须**原样**保留：坐标与时间都不得被重试改写。
	if view.Attempts[0].ParentJobID != firstAttempt.ParentJobID ||
		view.Attempts[0].Status != firstAttempt.Status ||
		!view.Attempts[0].CreatedAt.Equal(firstAttempt.CreatedAt) {
		t.Fatalf("旧 attempt 被改写：before=%+v after=%+v", firstAttempt, view.Attempts[0])
	}
	raw = stack.call(t, http.MethodGet,
		"/api/research/protocols/"+protocolID+"/v1/trials", nil, http.StatusOK)
	var trials realTrialsView
	if err := json.Unmarshal(raw, &trials); err != nil {
		t.Fatalf("decode trials: %v (%s)", err, string(raw))
	}
	if trials.TrialCount != 1 || len(trials.Trials) != 2 {
		t.Fatalf("trials = count %d / rows %d, want 1 trial / 2 attempts（计数按 attempt +1）",
			trials.TrialCount, len(trials.Trials))
	}
	t.Logf("retry: attempt=2 parent_job_id=%s（父作业身份是 plan_hash 内容寻址，同计划返回同一父作业）",
		retry.ParentJobID)
}
