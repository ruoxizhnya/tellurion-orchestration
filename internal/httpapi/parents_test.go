package httpapi

// X5b 父作业端点的 HTTP 腿（内存实现，无库）。
//
// 钉住四件事：
//   - plan_hash 是身份：同计划（哪怕换幂等键）返回同一父 id；同键换计划 = 409；
//   - 无效计划 400 且报文点名出错的字段；
//   - 父状态不塌缩：三值计数逐项可见，pending 挡住完成、failed 不被吞；
//   - GET 给出逐子状态（子 run 的 K9 结论），不是把父状态复制 N 遍。

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"testing"
	"time"

	"github.com/ruoxizhnya/tellurion-contracts/run"

	"tellurion-orchestration/internal/corelock"
	"tellurion-orchestration/internal/parents"
	"tellurion-orchestration/internal/plan"
	"tellurion-orchestration/internal/queue"
)

const parentBaseSpec = `{"strategy":"momentum","start_date":"2024-01-02","end_date":"2024-12-31","kernel":"go"}`

func newParentServer(t *testing.T) (*Server, *queue.Memory, *queue.MemoryParents) {
	t.Helper()
	m := queue.NewMemory(queue.MemoryOptions{Now: func() time.Time { return baseTime }})
	store := queue.NewMemoryParents(queue.MemoryOptions{
		Now:   func() time.Time { return baseTime },
		NewID: func() string { return "parent-fixed" },
	})
	// 窗锁签发门装的是桩（真实现打 core，测试不该出网）：桩用 plan.SplitWindows
	// 切同一份输入，所以「签发方折 = 本地折」，走的就是生产上必须成立的那条路径。
	return New(m, WithParents(store), WithWindowLockSigner(stubLockSigner{}), WithAuthorizer(allowAllAuthorizer{})), m, store
}

// stubLockSigner 是 core 签发端点的桩：按请求里的日历 + 参数 + 隔离带用
// `plan.SplitWindows` 切窗并返回折。`shift` 非 0 时把第一折的 test_end 挪走，
// 用来验证「签发方与本地不一致」那条 fail-closed 路径。
type stubLockSigner struct {
	shift int
}

func (s stubLockSigner) Sign(_ context.Context, req run.WindowLockRequest) (run.WindowLockResponse, error) {
	days := make([]time.Time, len(req.TradingDays))
	for i, raw := range req.TradingDays {
		d, err := time.Parse(plan.DateLayout, raw)
		if err != nil {
			return run.WindowLockResponse{}, err
		}
		days[i] = d
	}
	params := req.WalkForwardParams
	cfg := plan.DefaultWindowConfig()
	for _, f := range []struct {
		src *int
		dst *int
	}{
		{params.TrainDays, &cfg.TrainDays},
		{params.TestDays, &cfg.TestDays},
		{params.StepDays, &cfg.StepDays},
		{params.MinTrainDays, &cfg.MinTrainDays},
	} {
		if f.src != nil {
			*f.dst = *f.src
		}
	}
	cfg.PurgeDays = req.PurgeEmbargo.PurgeDays
	cfg.EmbargoDays = req.PurgeEmbargo.EmbargoDays

	windows, err := plan.SplitWindows(days, cfg)
	if err != nil {
		return run.WindowLockResponse{}, err
	}
	folds := make([]run.LockedFold, len(windows))
	for i, w := range windows {
		folds[i] = run.LockedFold{
			Fold:       w.Index,
			TrainStart: w.TrainStart.Format(plan.DateLayout),
			TrainEnd:   w.TrainEnd.Format(plan.DateLayout),
			TestStart:  w.TestStart.Format(plan.DateLayout),
			TestEnd:    w.TestEnd.Format(plan.DateLayout),
		}
	}
	if s.shift != 0 && len(folds) > 0 {
		folds[0].TestEnd = folds[0].TestStart
	}
	return run.WindowLockResponse{
		TestWindowLock: run.OOSLock{Folds: folds, Digest: "stub-digest"},
		OOSStatus:      "locked",
		OOSValid:       true,
		IssuedAt:       "2026-12-01T00:00:00Z",
	}, nil
}

func batchParentBody(key string) string {
	return fmt.Sprintf(`{"idempotency_key":%q,"kind":"batch","batch":{"base_run_spec":%s,"grid":{"lookback":[10,20],"threshold":[0.1,0.2]}}}`,
		key, parentBaseSpec)
}

func decodeParentSubmit(t *testing.T, body string) parentSubmitBody {
	t.Helper()
	var out parentSubmitBody
	if err := json.Unmarshal([]byte(body), &out); err != nil {
		t.Fatalf("parent submit body: %v\n%s", err, body)
	}
	return out
}

func TestSubmitParent_BatchPlanHashIsTheIdentity(t *testing.T) {
	s, jobs, _ := newParentServer(t)

	code, resp := do(t, s, "POST", "/api/runs/parents", batchParentBody("key-1"))
	if code != http.StatusAccepted {
		t.Fatalf("first submit: status = %d, want 202 (body %s)", code, resp)
	}
	first := decodeParentSubmit(t, resp)
	if first.ParentJobID == "" || first.Kind != "batch" || first.Status != "running" || first.Total != 4 {
		t.Fatalf("first submit body = %s", resp)
	}
	if !regexp.MustCompile(`^[0-9a-f]{64}$`).MatchString(first.PlanHash) {
		t.Fatalf("plan_hash = %q, want 64 hex", first.PlanHash)
	}
	if first.Counts != (parentCountsView{Pending: 4}) {
		t.Fatalf("counts = %+v, want 0/0/0 pending 4", first.Counts)
	}
	if first.IdempotentReplay {
		t.Fatal("first submit must not be marked as a replay")
	}
	// 提交即入队：4 个网格点各一行 `backtest_jobs`，全部指向该父记录。
	if kids, err := jobs.ListChildren(t.Context(), first.ParentJobID); err != nil || len(kids) != 4 {
		t.Fatalf("children after submit = %d / %v, want 4", len(kids), err)
	}

	// 同键同计划 → 200 重放原行。
	code, resp = do(t, s, "POST", "/api/runs/parents", batchParentBody("key-1"))
	if code != http.StatusOK {
		t.Fatalf("same key replay: status = %d, want 200 (body %s)", code, resp)
	}
	replay := decodeParentSubmit(t, resp)
	if !replay.IdempotentReplay || replay.ParentJobID != first.ParentJobID {
		t.Fatalf("same key replay = %s", resp)
	}

	// 换幂等键、同一份计划 → 仍返回同一父 id（身份是 plan_hash，不是键）。
	code, resp = do(t, s, "POST", "/api/runs/parents", batchParentBody("key-2"))
	if code != http.StatusOK {
		t.Fatalf("same plan different key: status = %d, want 200 (body %s)", code, resp)
	}
	byPlan := decodeParentSubmit(t, resp)
	if !byPlan.IdempotentReplay || byPlan.ParentJobID != first.ParentJobID {
		t.Fatalf("same plan with a new key must return the original parent: %s", resp)
	}
	// 重放不得重复入队。
	if kids, err := jobs.ListChildren(t.Context(), first.ParentJobID); err != nil || len(kids) != 4 {
		t.Fatalf("children after replays = %d / %v, want 4", len(kids), err)
	}

	// 同键换计划 → 409；调用方的意图被改写，不得静默复用。
	other := fmt.Sprintf(`{"idempotency_key":"key-1","kind":"batch","batch":{"base_run_spec":%s,"grid":{"lookback":[5]}}}`, parentBaseSpec)
	doWant(t, s, "POST", "/api/runs/parents", other, http.StatusConflict, "idempotency_conflict")
}

func TestSubmitParent_InvalidPlanIs400AndNamesTheField(t *testing.T) {
	s, _, _ := newParentServer(t)

	cases := []struct {
		name string
		body string
		code int
		want string
	}{
		{"missing key", fmt.Sprintf(`{"kind":"batch","batch":{"base_run_spec":%s,"grid":{"a":[1]}}}`, parentBaseSpec),
			http.StatusBadRequest, "missing_idempotency_key"},
		{"unknown kind", `{"idempotency_key":"k","kind":"mystery"}`,
			http.StatusBadRequest, "kind"},
		{"missing batch payload", `{"idempotency_key":"k","kind":"batch"}`,
			http.StatusBadRequest, "batch"},
		{"batch without base spec", `{"idempotency_key":"k","kind":"batch","batch":{"grid":{"a":[1]}}}`,
			http.StatusBadRequest, "batch.base_run_spec"},
		{"empty grid", fmt.Sprintf(`{"idempotency_key":"k","kind":"batch","batch":{"base_run_spec":%s,"grid":{}}}`, parentBaseSpec),
			http.StatusBadRequest, "grid"},
		{"both payloads", fmt.Sprintf(`{"idempotency_key":"k","kind":"batch","batch":{"base_run_spec":%s,"grid":{"a":[1]}},"walkforward":{}}`, parentBaseSpec),
			http.StatusBadRequest, "walkforward"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code, resp := do(t, s, "POST", "/api/runs/parents", tc.body)
			if code != tc.code {
				t.Fatalf("status = %d, want %d (body %s)", code, tc.code, resp)
			}
			if !contains(resp, tc.want) {
				t.Fatalf("error must name %q, got %s", tc.want, resp)
			}
		})
	}
}

func TestSubmitParent_WalkForwardCountsWindowsAndNamesBadDays(t *testing.T) {
	s, jobs, _ := newParentServer(t)

	days := make([]string, 10)
	start := time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC)
	for i := range days {
		days[i] = start.AddDate(0, 0, i).Format(plan.DateLayout)
	}
	daysJSON, err := json.Marshal(days)
	if err != nil {
		t.Fatal(err)
	}
	body := fmt.Sprintf(`{"idempotency_key":"wf-1","kind":"walkforward","walkforward":{
		"base_run_spec":%s,
		"windows":{"train_days":3,"test_days":2,"step_days":2},
		"purge_embargo":{"purge_days":1,"embargo_days":0},
		"trading_days":%s}}`, parentBaseSpec, daysJSON)

	code, resp := do(t, s, "POST", "/api/runs/parents", body)
	if code != http.StatusAccepted {
		t.Fatalf("walkforward submit: status = %d, want 202 (body %s)", code, resp)
	}
	out := decodeParentSubmit(t, resp)
	if out.Kind != "walkforward" || out.Total != 3 {
		t.Fatalf("walkforward body = %s, want kind=walkforward total=3 windows", resp)
	}
	// 3 个窗口 × (train, test) = 6 条子 run；父的 total 仍是窗口数 3。
	if kids, err := jobs.ListChildren(t.Context(), out.ParentJobID); err != nil || len(kids) != 6 {
		t.Fatalf("children = %d / %v, want 6", len(kids), err)
	}

	// 收单即签发（V-27.P3）：回执必须带上 core 签发的锁**和**它的判据。
	// 只给锁不给判据，读的人会自己从 digest 猜「算不算锁定」；只给判据不给锁，
	// 没人能复核这份判据是对哪组折盖的章。
	if out.TestWindowLock == nil || len(out.TestWindowLock.Folds) != 3 {
		t.Fatalf("回执缺窗锁或折数不对: %+v", out.TestWindowLock)
	}
	if out.TestWindowLock.Digest == "" {
		t.Fatal("回执的锁必须带 digest")
	}
	if out.OOSStatus != "locked" || !out.OOSValid {
		t.Fatalf("oos_status=%q oos_valid=%v, want locked/true", out.OOSStatus, out.OOSValid)
	}
	// 折边界必须与本地切出来的窗口一致（service 内部已对账，这里钉住回给调用方的那份）。
	// train 3 / purge 1 / embargo 0：train_end 被 purge 切到第 2 天（days[1]），
	// 测试段从 days[3] 起 —— 与 core 的 buildWindowsWithGap 同口径。
	if first := out.TestWindowLock.Folds[0]; first.TrainStart != days[0] || first.TrainEnd != days[1] || first.TestStart != days[3] {
		t.Fatalf("fold 1 = %+v, want train %s..%s test_start=%s（purge 从训练尾部切除）",
			first, days[0], days[1], days[3])
	}

	// 读面同源（V-27.P3）：`GET /api/runs/parents/{id}` 读的是**父记录里落库的那份**，
	// 所以它给出的锁与判据必须与提交回执逐字节一致 —— 异步路径跑完之后，读的人
	// 只有这条路能回答「这份报告锁没锁、锁的是哪组折」。
	code, got := do(t, s, "GET", "/api/runs/parents/"+out.ParentJobID, "")
	if code != http.StatusOK {
		t.Fatalf("GET parent = %d %s", code, got)
	}
	var view parentView
	if err := json.Unmarshal([]byte(got), &view); err != nil {
		t.Fatalf("decode parent view: %v (%s)", err, got)
	}
	if view.OOSStatus != "locked" || !view.OOSValid || view.TestWindowLock == nil {
		t.Fatalf("GET 的 oos = %q/%v lock=%v", view.OOSStatus, view.OOSValid, view.TestWindowLock)
	}
	if view.TestWindowLock.Digest != out.TestWindowLock.Digest {
		t.Fatalf("GET 的锁 digest = %q, 提交回执 = %q（两处必须同源）",
			view.TestWindowLock.Digest, out.TestWindowLock.Digest)
	}

	bad := fmt.Sprintf(`{"idempotency_key":"wf-2","kind":"walkforward","walkforward":{
		"base_run_spec":%s,
		"windows":{"train_days":3,"test_days":2,"step_days":2},
		"purge_embargo":{"purge_days":1,"embargo_days":0},
		"trading_days":["2024-01-02","02/01/2024"]}}`, parentBaseSpec)
	code, resp = do(t, s, "POST", "/api/runs/parents", bad)
	if code != http.StatusBadRequest || !contains(resp, "walkforward.trading_days[1]") {
		t.Fatalf("bad trading day: status = %d body = %s", code, resp)
	}
}

// TestSubmitParent_WalkForwardWithoutSignerIs503 钉住「没装签发门就别收单」：
// 未配置 core 基地址时 walk-forward 提交 503，而不是「先排上、以后补锁」——
// 那会产出不能当样本外证据的报告，而调用方从 202 上看不出任何异常。
func TestSubmitParent_WalkForwardWithoutSignerIs503(t *testing.T) {
	m := queue.NewMemory(queue.MemoryOptions{Now: func() time.Time { return baseTime }})
	s := New(m, WithParents(queue.NewMemoryParents(queue.MemoryOptions{
		Now:   func() time.Time { return baseTime },
		NewID: func() string { return "parent-fixed" },
	})), WithAuthorizer(allowAllAuthorizer{}))

	days := make([]string, 10)
	start := time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC)
	for i := range days {
		days[i] = start.AddDate(0, 0, i).Format(plan.DateLayout)
	}
	daysJSON, err := json.Marshal(days)
	if err != nil {
		t.Fatal(err)
	}
	body := fmt.Sprintf(`{"idempotency_key":"wf-nosigner","kind":"walkforward","walkforward":{
		"base_run_spec":%s,
		"windows":{"train_days":3,"test_days":2,"step_days":2},
		"purge_embargo":{"purge_days":1,"embargo_days":0},
		"trading_days":%s}}`, parentBaseSpec, daysJSON)

	code, resp := do(t, s, "POST", "/api/runs/parents", body)
	if code != http.StatusServiceUnavailable || !contains(resp, "window_lock_unavailable") {
		t.Fatalf("status = %d body = %s, want 503 window_lock_unavailable", code, resp)
	}
}

// TestSubmitParent_WalkForwardIssuerStatusIsPassedThrough 钉住签发失败的分档：
// core 4xx（计划被拒）⇒ 400 invalid_params；core 5xx ⇒ 503 window_lock_unavailable。
// 曾经两者都被折成 500 internal —— 调用方看到的永远是「服务内部错误」，
// 分不清该改参数还是该等依赖恢复。
func TestSubmitParent_WalkForwardIssuerStatusIsPassedThrough(t *testing.T) {
	cases := map[string]struct {
		status int
		want   int
		code   string
	}{
		"issuer 400": {http.StatusBadRequest, http.StatusBadRequest, "invalid_params"},
		"issuer 500": {http.StatusInternalServerError, http.StatusServiceUnavailable, "window_lock_unavailable"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			m := queue.NewMemory(queue.MemoryOptions{Now: func() time.Time { return baseTime }})
			s := New(m,
				WithParents(queue.NewMemoryParents(queue.MemoryOptions{
					Now:   func() time.Time { return baseTime },
					NewID: func() string { return "parent-fixed" },
				})),
				WithWindowLockSigner(failingLockSigner{status: c.status}),
				WithAuthorizer(allowAllAuthorizer{}))

			days := make([]string, 10)
			start := time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC)
			for i := range days {
				days[i] = start.AddDate(0, 0, i).Format(plan.DateLayout)
			}
			daysJSON, err := json.Marshal(days)
			if err != nil {
				t.Fatal(err)
			}
			body := fmt.Sprintf(`{"idempotency_key":"wf-issuer-%d","kind":"walkforward","walkforward":{
				"base_run_spec":%s,
				"windows":{"train_days":3,"test_days":2,"step_days":2},
				"purge_embargo":{"purge_days":1,"embargo_days":0},
				"trading_days":%s}}`, c.status, parentBaseSpec, daysJSON)

			code, resp := do(t, s, "POST", "/api/runs/parents", body)
			if code != c.want || !contains(resp, c.code) {
				t.Fatalf("status = %d body = %s, want %d %s", code, resp, c.want, c.code)
			}
		})
	}
}

type failingLockSigner struct{ status int }

func (f failingLockSigner) Sign(context.Context, run.WindowLockRequest) (run.WindowLockResponse, error) {
	return run.WindowLockResponse{}, &corelock.StatusError{StatusCode: f.status, Body: "issuer says no"}
}

// TestSubmitParent_WalkForwardRequiresPurgeEmbargo 钉住「缺隔离带即 400」：
// 缺键、两项皆 0、任一为负都要在收单前拒，且报文点名 `purge_embargo`。
//
// 这三条最容易退化成「按 0 跑」：`purge_embargo` 是结构体指针，少了它 deref 会
// panic（变 500），而「两项皆 0」在切窗上完全合法（只是没有隔离带）。两者都必须在
// 契约的 Validate 里被判，不能靠下游走运。
func TestSubmitParent_WalkForwardRequiresPurgeEmbargo(t *testing.T) {
	s, jobs, _ := newParentServer(t)
	days := make([]string, 10)
	start := time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC)
	for i := range days {
		days[i] = start.AddDate(0, 0, i).Format(plan.DateLayout)
	}
	daysJSON, err := json.Marshal(days)
	if err != nil {
		t.Fatal(err)
	}

	cases := map[string]string{
		"缺键":       "",
		"两项皆 0":    `,"purge_embargo":{"purge_days":0,"embargo_days":0}`,
		"purge 为负": `,"purge_embargo":{"purge_days":-1,"embargo_days":2}`,
	}
	for name, fragment := range cases {
		t.Run(name, func(t *testing.T) {
			body := fmt.Sprintf(`{"idempotency_key":"wf-gap","kind":"walkforward","walkforward":{
				"base_run_spec":%s,
				"windows":{"train_days":3,"test_days":2,"step_days":2}%s,
				"trading_days":%s}}`, parentBaseSpec, fragment, daysJSON)
			code, resp := do(t, s, "POST", "/api/runs/parents", body)
			if code != http.StatusBadRequest || !contains(resp, "purge_embargo") {
				t.Fatalf("status = %d body = %s, want 400 且点名 purge_embargo", code, resp)
			}
		})
	}

	// 三次都被拒：不该有半截父作业入队。
	if kids, err := jobs.ListChildren(t.Context(), "parent-fixed"); err == nil && len(kids) != 0 {
		t.Fatalf("被拒的提交不该入队，得到 %d 条子 run", len(kids))
	}
}

// TestWalkForwardWindowsTriState 钉住 contracts v0.17.0 AD-5 的三态窗口：
// 省略 = 按默认（250/60/60）；显式 0 = 400 且点名是哪个窗口；正常值 = 逐字段
// 进到子 run 的 run spec。
//
// 三条必须**分开**验证，因为最容易出的错就是把两条边界合并：
//   - 「省略」若被折成 0 再走「0 = 默认」，本用例的窗口数会与显式默认值一样，
//     但 `{train_days:0}` 那条会从 400 变成 202（静默跑成 250 天训练）；
//   - 「0」若被当成「未提供」，下面的 400 断言会直接红。
func TestWalkForwardWindowsTriState(t *testing.T) {
	// 400 个交易日：默认窗口（250+60）能切出 2 个；3/2/2 能切出 3 个。
	start := time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC)
	days := make([]string, 400)
	for i := range days {
		days[i] = start.AddDate(0, 0, i).Format(plan.DateLayout)
	}
	daysJSON, err := json.Marshal(days)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("省略窗口按默认跑", func(t *testing.T) {
		s, jobs, _ := newParentServer(t)
		body := fmt.Sprintf(`{"idempotency_key":"wf-default","kind":"walkforward","walkforward":{
			"base_run_spec":%s,"purge_embargo":{"purge_days":1,"embargo_days":0},"trading_days":%s}}`, parentBaseSpec, daysJSON)
		code, resp := do(t, s, "POST", "/api/runs/parents", body)
		if code != http.StatusAccepted {
			t.Fatalf("status = %d, want 202（省略窗口按默认 250/60/60）: %s", code, resp)
		}
		out := decodeParentSubmit(t, resp)
		// 400 天、250+60、步长 60 ⇒ 起点 0 与 60 两个完整窗口。
		if out.Total != 2 {
			t.Fatalf("total windows = %d, want 2（默认 250/60/60）", out.Total)
		}
		kids, err := jobs.ListChildren(t.Context(), out.ParentJobID)
		if err != nil {
			t.Fatalf("ListChildren: %v", err)
		}
		if len(kids) != 4 {
			t.Fatalf("children = %d, want 4（2 窗 × train/test）", len(kids))
		}
		// 默认值的可执行证据：首窗训练段起点 = 第 0 天、终点 = 第 249 天减去
		// purge（1 天）⇒ 第 248 天（purge 从训练段尾部切除，与 core 同口径）。
		var train map[string]json.RawMessage
		if err := json.Unmarshal(kids[0].RequestJSON, &train); err != nil {
			t.Fatalf("decode child request: %v", err)
		}
		if got := string(train["start_date"]); got != `"2024-01-02"` {
			t.Fatalf("first child start_date = %s, want 2024-01-02", got)
		}
		if got := string(train["end_date"]); got != `"`+days[248]+`"` {
			t.Fatalf("first child end_date = %s, want %s（train_days=250 先减 purge=1）", got, days[248])
		}
	})

	t.Run("显式 0 是 400 且点名窗口", func(t *testing.T) {
		s, _, _ := newParentServer(t)
		for _, tc := range []struct{ field, body string }{
			{"train_days", `{"train_days":0}`},
			{"test_days", `{"test_days":0}`},
			{"step_days", `{"step_days":0}`},
			{"min_train_days", `{"min_train_days":0}`},
		} {
			body := fmt.Sprintf(`{"idempotency_key":"wf-zero-%s","kind":"walkforward","walkforward":{
				"base_run_spec":%s,"windows":%s,"purge_embargo":{"purge_days":1,"embargo_days":0},"trading_days":%s}}`, tc.field, parentBaseSpec, tc.body, daysJSON)
			code, resp := do(t, s, "POST", "/api/runs/parents", body)
			if code != http.StatusBadRequest {
				t.Fatalf("%s=0: status = %d, want 400 (body %s)", tc.field, code, resp)
			}
			if !contains(resp, "walk_forward."+tc.field) {
				t.Fatalf("%s=0: body = %s, want it to name walk_forward.%s", tc.field, resp, tc.field)
			}
		}
	})

	t.Run("正常值逐字段进 run spec", func(t *testing.T) {
		s, jobs, _ := newParentServer(t)
		body := fmt.Sprintf(`{"idempotency_key":"wf-explicit","kind":"walkforward","walkforward":{
			"base_run_spec":%s,
			"windows":{"train_days":3,"test_days":2,"step_days":2,"min_train_days":2},
			"purge_embargo":{"purge_days":1,"embargo_days":0},
			"trading_days":%s}}`, parentBaseSpec, daysJSON)
		code, resp := do(t, s, "POST", "/api/runs/parents", body)
		if code != http.StatusAccepted {
			t.Fatalf("status = %d, want 202: %s", code, resp)
		}
		out := decodeParentSubmit(t, resp)
		kids, err := jobs.ListChildren(t.Context(), out.ParentJobID)
		if err != nil {
			t.Fatalf("ListChildren: %v", err)
		}
		if len(kids) < 4 {
			t.Fatalf("children = %d, want >= 4", len(kids))
		}

		// 逐字段：训练段 3 天、隔离带 1 天（purge 从训练尾部切）、验证段 2 天、
		// 窗口前进 2 天。purge=1 ⇒ train_end 比原训练段末尾早 1 天，
		// 验证段从 train_days 之后（embargo=0）起。
		want := [][2]string{
			{days[0], days[1]}, // 窗 1 train（3 天减 purge 1 天）
			{days[3], days[4]}, // 窗 1 test
			{days[2], days[3]}, // 窗 2 train（前进 step_days=2）
			{days[5], days[6]}, // 窗 2 test
		}
		for i, pair := range want {
			var req map[string]json.RawMessage
			if err := json.Unmarshal(kids[i].RequestJSON, &req); err != nil {
				t.Fatalf("decode child %d: %v", i, err)
			}
			if got := string(req["start_date"]); got != `"`+pair[0]+`"` {
				t.Fatalf("child %d start_date = %s, want %s", i, got, pair[0])
			}
			if got := string(req["end_date"]); got != `"`+pair[1]+`"` {
				t.Fatalf("child %d end_date = %s, want %s", i, got, pair[1])
			}
		}
	})
}

// TestGetParent_CountsAndChildrenDoNotCollapse 是「父状态不塌缩」的可执行形式：
// 三值计数逐项保留（不是一句 completed 布尔），pending 挡住完成，failed 不被吞；
// children 给出每个子 run 自己的 K9 结论（子 run 由提交时的入队方写入）。
func TestGetParent_CountsAndChildrenDoNotCollapse(t *testing.T) {
	s, jobs, parentStore := newParentServer(t)
	svc := parents.New(parentStore, jobs)
	ctx := t.Context()

	code, resp := do(t, s, "POST", "/api/runs/parents", batchParentBody("batch-1"))
	if code != http.StatusAccepted {
		t.Fatalf("submit: %d %s", code, resp)
	}
	parent := decodeParentSubmit(t, resp)

	// 提交已把 4 个网格点入队；领取其中 3 条分别落 completed / invalid / failed，
	// 第 4 条留在 pending。
	kids, err := jobs.ListChildren(ctx, parent.ParentJobID)
	if err != nil || len(kids) != 4 {
		t.Fatalf("children after submit = %d / %v, want 4", len(kids), err)
	}
	children := make([]string, 0, 3)
	resultByChild := make(map[string]string, 3)
	for i, result := range []string{"completed", "invalid", "failed"} {
		claimed, err := jobs.Claim(ctx, "w-1", time.Minute)
		if err != nil || claimed == nil {
			t.Fatalf("claim %d: job=%v err=%v", i, claimed, err)
		}
		if claimed.ParentJobID != parent.ParentJobID {
			t.Fatalf("claimed child %s parent_job_id = %q, want %q",
				claimed.ID, claimed.ParentJobID, parent.ParentJobID)
		}
		children = append(children, claimed.ID)
		resultByChild[claimed.ID] = result
		if result == "failed" {
			err = jobs.Fail(ctx, claimed.ID, "w-1", "engine boom", "failed")
		} else {
			err = jobs.Complete(ctx, claimed.ID, "w-1", result, "mem://results/"+claimed.ID)
		}
		if err != nil {
			t.Fatalf("terminal %d (%s): %v", i, result, err)
		}
	}

	// 汇总：必须为**每个**子 run 交一条 outcome；未回报的那条用空 ResultStatus。
	outcomes := make([]plan.TaskOutcome, 0, len(kids))
	for _, kid := range kids {
		o := plan.TaskOutcome{RunID: kid.ID}
		if result, ok := resultByChild[kid.ID]; ok {
			o.ResultStatus = queue.ResultStatus(result)
			if o.ResultStatus == queue.ResultCompleted {
				o.Score = ptrFloat(1.2)
			}
			if o.ResultStatus == queue.ResultFailed {
				o.Error = "engine boom"
			}
		}
		outcomes = append(outcomes, o)
	}
	if _, err := svc.ApplyBatchSummary(ctx, parent.ParentJobID, outcomes); err != nil {
		t.Fatalf("apply summary: %v", err)
	}

	code, resp = do(t, s, "GET", "/api/runs/parents/"+parent.ParentJobID, "")
	if code != http.StatusOK {
		t.Fatalf("get parent: %d %s", code, resp)
	}
	var view parentView
	if err := json.Unmarshal([]byte(resp), &view); err != nil {
		t.Fatalf("parent view: %v\n%s", err, resp)
	}
	if view.Status != "running" {
		t.Fatalf("status = %q, want running（还有未回报的子 run）", view.Status)
	}
	want := parentCountsView{Completed: 1, Invalid: 1, Failed: 1, Pending: 1, Settled: 3}
	if view.Counts != want {
		t.Fatalf("counts = %+v, want %+v（三值不得被压成一个布尔）", view.Counts, want)
	}
	if len(view.Children) != 4 {
		t.Fatalf("children = %d, want 4", len(view.Children))
	}
	byID := map[string]parentChildView{}
	for _, c := range view.Children {
		byID[c.RunID] = c
	}
	for _, childID := range children {
		c, ok := byID[childID]
		if !ok {
			t.Fatalf("child %s missing from GET response", childID)
		}
		wantResult := resultByChild[childID]
		wantStatus := "completed"
		if wantResult == "failed" {
			wantStatus = "failed"
		}
		if c.Status != wantStatus {
			t.Fatalf("child %s status = %q, want %q（两轴：invalid 是 completed，failed 才是 failed）", childID, c.Status, wantStatus)
		}
		if c.ResultStatus == nil || *c.ResultStatus != wantResult {
			t.Fatalf("child %s result_status = %v, want %s", childID, c.ResultStatus, wantResult)
		}
	}
	// 未回报的那条：队列生命周期是 pending，K9 结论为空（不伪造结论）。
	settled := make(map[string]bool, len(children))
	for _, id := range children {
		settled[id] = true
	}
	for _, kid := range kids {
		if settled[kid.ID] {
			continue
		}
		c := byID[kid.ID]
		if c.Status != "pending" || c.ResultStatus != nil {
			t.Fatalf("pending child %s = %s/%v, want pending/null", kid.ID, c.Status, c.ResultStatus)
		}
	}

	// 全部落定且含失败 → failed；三值计数仍逐项保留。
	// 第 4 条在汇总里记为 failed（队列行本身仍是 pending——父汇总吃的是调用方
	// 回报，不回头改写队列生命周期）。
	final := make([]plan.TaskOutcome, 0, len(kids))
	for _, kid := range kids {
		o := plan.TaskOutcome{RunID: kid.ID}
		if result, ok := resultByChild[kid.ID]; ok {
			o.ResultStatus = queue.ResultStatus(result)
		} else {
			o.ResultStatus = queue.ResultFailed
			o.Error = "engine boom"
		}
		final = append(final, o)
	}
	if _, err := svc.ApplyBatchSummary(ctx, parent.ParentJobID, final); err != nil {
		t.Fatalf("apply final summary: %v", err)
	}
	code, resp = do(t, s, "GET", "/api/runs/parents/"+parent.ParentJobID, "")
	if code != http.StatusOK {
		t.Fatalf("get parent: %d %s", code, resp)
	}
	view = parentView{}
	if err := json.Unmarshal([]byte(resp), &view); err != nil {
		t.Fatalf("parent view: %v\n%s", err, resp)
	}
	if view.Status != "failed" {
		t.Fatalf("status = %q, want failed（任一子失败都不得被吞）", view.Status)
	}
	if view.Counts != (parentCountsView{Completed: 1, Invalid: 1, Failed: 2, Pending: 0, Settled: 4}) {
		t.Fatalf("final counts = %+v", view.Counts)
	}
	if view.CompletedAt == nil {
		t.Fatal("terminal parent must carry completed_at")
	}
}

// TestGetParent_FreshParentListsThePlannedChildren：提交即入队，所以刚建好的父
// 记录已经能看到 4 个子 run——顺序与计划的网格展开一致，状态全部 pending，
// `run_spec_hash` 来自 job 行的 `request_hash`。
func TestGetParent_FreshParentListsThePlannedChildren(t *testing.T) {
	s, _, _ := newParentServer(t)
	_, resp := do(t, s, "POST", "/api/runs/parents", batchParentBody("batch-1"))
	parent := decodeParentSubmit(t, resp)

	code, resp := do(t, s, "GET", "/api/runs/parents/"+parent.ParentJobID, "")
	if code != http.StatusOK {
		t.Fatalf("get parent: %d %s", code, resp)
	}
	var view parentView
	if err := json.Unmarshal([]byte(resp), &view); err != nil {
		t.Fatal(err)
	}
	if len(view.Children) != 4 {
		t.Fatalf("children = %d, want 4（提交即入队）", len(view.Children))
	}

	want, err := plan.ExpandBatch(plan.BatchRequest{
		BaseRunSpec: json.RawMessage(parentBaseSpec),
		Grid: map[string][]json.RawMessage{
			"lookback":  {json.RawMessage(`10`), json.RawMessage(`20`)},
			"threshold": {json.RawMessage(`0.1`), json.RawMessage(`0.2`)},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	for i, c := range view.Children {
		if c.Status != "pending" || c.ResultStatus != nil {
			t.Fatalf("child %d = %s/%v, want pending/null", i, c.Status, c.ResultStatus)
		}
		wantHash, err := queue.RequestHash(want[i].Request)
		if err != nil {
			t.Fatal(err)
		}
		if c.RunSpecHash != wantHash {
			t.Fatalf("child %d run_spec_hash = %s, want %s（顺序与计划一致）", i, c.RunSpecHash, wantHash)
		}
	}
}

func TestGetParent_UnknownIs404ParentNotFound(t *testing.T) {
	s, _, _ := newParentServer(t)
	doWant(t, s, "GET", "/api/runs/parents/nope", "", http.StatusNotFound, "parent_not_found")
}

func contains(haystack, needle string) bool {
	return len(needle) == 0 || regexp.MustCompile(regexp.QuoteMeta(needle)).MatchString(haystack)
}

func ptrFloat(v float64) *float64 { return &v }
