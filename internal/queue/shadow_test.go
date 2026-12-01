package queue

// I-V25.P4 的判据：影子任务生成 + 证据账本 + 与主任务的隔离。
//
// 四条隔离必须**同时**成立（ADR 0004）：
//   - 结果：影子行不写 `parent_job_id`，不进任何父汇总；
//   - 资源：保留低优先级，主车道还有 pending 时影子不会被领；
//   - 深度：影子不占主车道深度（主任务不会因影子排队被 ErrQueueFull 挡住）；
//   - 留证：`kind=shadow` 记录候选 run / 基线身份 / 口径锁指纹。

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

// shadowSpecPayload 是 core worker 完成上报时带的口径锁档（V-25.P2）。
// 形状 = `tellurion-contracts/shadow.Spec`。
func shadowSpecPayload(hash string) json.RawMessage {
	return json.RawMessage(`{"time_window":"2021-01-04~2023-12-29","universe":"index=000300.SH;pool=600000.SH",` +
		`"cost":"model=linear;slippage=0.0005;fees={commission=0.00025}",` +
		`"matching":"fill_timing=next_open;price_limit=ashare_10pct;t_plus=t+1;lot=100",` +
		`"turnover":{"state":"not_attached"},"hash":"` + hash + `"}`)
}

func seedBaseline(t *testing.T, m *Memory, evidence *MemoryEvidence, key string) string {
	t.Helper()
	ctx := context.Background()
	// 基线 run 必须真的存在：证据表按主体校验（内存实现显式查、PG 是外键）。
	baseline, _, err := m.Enqueue(ctx, &RunRecord{
		IdempotencyKey: key,
		RequestJSON:    json.RawMessage(`{"strategy":"momentum"}`),
	})
	if err != nil {
		t.Fatalf("seed baseline run: %v", err)
	}
	if _, err := evidence.SaveEvidence(ctx, &EvidenceRecord{
		Kind:    EvidenceKindShadowSpec,
		RunID:   baseline.ID,
		Payload: shadowSpecPayload("sha256:shadow-spec"),
	}); err != nil {
		t.Fatalf("seed baseline shadow_spec evidence: %v", err)
	}
	// 基线必须是**已收尾**的 run：影子对照的对象是既有结论，不是一条还在排队的活。
	// 顺带避免基线占住主车道深度（某些用例把上限设成 1）。
	if _, err := m.Claim(ctx, "seed-worker", time.Minute); err != nil {
		t.Fatalf("claim baseline: %v", err)
	}
	if err := m.Complete(ctx, baseline.ID, "seed-worker", string(ResultCompleted), "backtest:"+baseline.ID); err != nil {
		t.Fatalf("complete baseline: %v", err)
	}
	return baseline.ID
}

func shadowFixture(t *testing.T) (*Memory, *MemoryEvidence, *ShadowService, string) {
	t.Helper()
	seq := 0
	m := NewMemory(MemoryOptions{
		Now:              func() time.Time { return time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC) },
		NewID:            func() string { seq++; return fmt.Sprintf("run-%d", seq) },
		MaxShadowPending: 1,
	})
	evidence := NewMemoryEvidence(m)
	baselineID := seedBaseline(t, m, evidence, "baseline-seed")
	return m, evidence, NewShadowService(m, evidence), baselineID
}

func shadowRequest(key, baselineRunID string) ShadowRequest {
	return ShadowRequest{
		IdempotencyKey: key,
		RunSpec:        json.RawMessage(`{"strategy":"momentum","lookback":20,"engine_version":"engine-1"}`),
		Baseline: ShadowBaseline{
			RunID:       baselineRunID,
			RunSpecHash: "sha256:baseline",
		},
	}
}

func TestShadowJob(t *testing.T) {
	ctx := context.Background()

	t.Run("影子行带保留优先级且不挂父", func(t *testing.T) {
		m, evidence, svc, baselineID := shadowFixture(t)
		result, err := svc.Submit(ctx, shadowRequest("shadow-1", baselineID))
		if err != nil {
			t.Fatalf("Submit: %v", err)
		}
		if result.Replayed {
			t.Fatal("first submission must not be a replay")
		}
		if result.Record.Priority != ShadowPriority {
			t.Fatalf("priority = %d, want ShadowPriority %d", result.Record.Priority, ShadowPriority)
		}
		if result.Record.ParentJobID != "" {
			t.Fatalf("parent_job_id = %q, want empty（影子不挂父计划）", result.Record.ParentJobID)
		}
		if result.Record.Status != RunPending {
			t.Fatalf("status = %q, want pending", result.Record.Status)
		}
		if result.Record.IdempotencyKey != "shadow:shadow-1" {
			t.Fatalf("idempotency_key = %q, want the shadow: namespace", result.Record.IdempotencyKey)
		}

		rows, err := evidence.ListEvidence(ctx, result.Record.ID)
		if err != nil {
			t.Fatalf("ListEvidence: %v", err)
		}
		if len(rows) != 1 || rows[0].Kind != EvidenceKindShadow {
			t.Fatalf("evidence = %+v, want one kind=shadow row", rows)
		}
		var payload struct {
			CandidateRunID string `json:"candidate_run_id"`
			BaselineRunID  string `json:"baseline_run_id"`
			BaselineHash   string `json:"baseline_run_spec_hash"`
			ShadowSpecHash string `json:"shadow_spec_hash"`
		}
		if err := json.Unmarshal(rows[0].Payload, &payload); err != nil {
			t.Fatalf("decode payload: %v", err)
		}
		if payload.CandidateRunID != result.Record.ID || payload.BaselineRunID != baselineID ||
			payload.BaselineHash != "sha256:baseline" || payload.ShadowSpecHash != "sha256:shadow-spec" {
			t.Fatalf("payload = %+v, want both identities and the baseline-evidence caliber hash", payload)
		}
		if result.ShadowSpecHash != "sha256:shadow-spec" {
			t.Fatalf("ShadowSpecHash = %q, want the hash carried over from the baseline evidence", result.ShadowSpecHash)
		}
		if result.Evidence == nil || result.Evidence.EvidenceID == "" {
			t.Fatal("Submit must return the persisted evidence")
		}

		// 保留优先级可点查（车道深度/审阅都靠它；不是「范围查询」）。
		priority := ShadowPriority
		shadowRows, err := m.List(ctx, ListFilter{Status: RunPending, Priority: &priority, Limit: 10})
		if err != nil {
			t.Fatalf("List by priority: %v", err)
		}
		if len(shadowRows) != 1 || shadowRows[0].ID != result.Record.ID {
			t.Fatalf("rows = %+v, want exactly the shadow run", shadowRows)
		}
	})

	t.Run("重放同键不重复留证", func(t *testing.T) {
		_, evidence, svc, baselineID := shadowFixture(t)
		first, err := svc.Submit(ctx, shadowRequest("shadow-replay", baselineID))
		if err != nil {
			t.Fatalf("first Submit: %v", err)
		}
		second, err := svc.Submit(ctx, shadowRequest("shadow-replay", baselineID))
		if err != nil {
			t.Fatalf("replay Submit: %v", err)
		}
		if !second.Replayed || second.Record.ID != first.Record.ID {
			t.Fatalf("replay = %+v, want same run marked replayed", second)
		}
		rows, err := evidence.ListEvidence(ctx, first.Record.ID)
		if err != nil {
			t.Fatalf("ListEvidence: %v", err)
		}
		if len(rows) != 1 {
			t.Fatalf("evidence rows = %d, want 1（重放不许重复留痕）", len(rows))
		}
	})

	t.Run("坐标不全拒绝", func(t *testing.T) {
		_, _, svc, baselineID := shadowFixture(t)
		cases := map[string]ShadowRequest{
			"缺幂等键":        {RunSpec: json.RawMessage(`{}`), Baseline: ShadowBaseline{RunID: baselineID, RunSpecHash: "h"}},
			"缺基线":         {IdempotencyKey: "k", RunSpec: json.RawMessage(`{}`)},
			"缺基线指纹":       {IdempotencyKey: "k", RunSpec: json.RawMessage(`{}`), Baseline: ShadowBaseline{RunID: baselineID}},
			"run_spec 非法": {IdempotencyKey: "k", RunSpec: json.RawMessage(`{`), Baseline: ShadowBaseline{RunID: baselineID, RunSpecHash: "h"}},
		}
		for name, req := range cases {
			if _, err := svc.Submit(ctx, req); !errors.Is(err, ErrInvalidInput) {
				t.Fatalf("%s: error = %v, want ErrInvalidInput", name, err)
			}
		}
	})

	// 破坏判据①：基线没有 shadow_spec 证据 ⇒ 收单必须拒绝并点名，不能退回
	// 「调用方自报 hash」或「拿 baseline.run_spec_hash 顶替」——那都是假绿。
	t.Run("基线缺口径锁证据拒绝并点名", func(t *testing.T) {
		m := NewMemory()
		evidence := NewMemoryEvidence(m)
		svc := NewShadowService(m, evidence)
		baseline, _, err := m.Enqueue(ctx, &RunRecord{IdempotencyKey: "baseline-no-spec", RequestJSON: json.RawMessage(`{"a":1}`)})
		if err != nil {
			t.Fatalf("seed baseline: %v", err)
		}
		_, err = svc.Submit(ctx, shadowRequest("shadow-no-spec", baseline.ID))
		if !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("error = %v, want ErrInvalidInput", err)
		}
		msg := err.Error()
		if !strings.Contains(msg, string(EvidenceKindShadowSpec)) || !strings.Contains(msg, baseline.ID) {
			t.Fatalf("error = %q, want it to name the missing kind and the baseline run", msg)
		}
	})

	// 破坏判据②：同名基线的新锁档必须覆盖旧值（取最后一条，而不是碰巧第一条）。
	t.Run("基线的锁档以最后一条为准", func(t *testing.T) {
		m := NewMemory()
		evidence := NewMemoryEvidence(m)
		svc := NewShadowService(m, evidence)
		baselineID := seedBaseline(t, m, evidence, "baseline-rotate")
		if _, err := evidence.SaveEvidence(ctx, &EvidenceRecord{
			Kind:    EvidenceKindShadowSpec,
			RunID:   baselineID,
			Payload: shadowSpecPayload("sha256:second"),
		}); err != nil {
			t.Fatalf("append rotated spec: %v", err)
		}
		result, err := svc.Submit(ctx, shadowRequest("shadow-rotate", baselineID))
		if err != nil {
			t.Fatalf("Submit: %v", err)
		}
		if result.ShadowSpecHash != "sha256:second" {
			t.Fatalf("ShadowSpecHash = %q, want the latest recorded spec", result.ShadowSpecHash)
		}
	})

	t.Run("影子不占主车道深度", func(t *testing.T) {
		m := NewMemory(MemoryOptions{MaxQueueDepth: 1, MaxShadowPending: 5})
		evidence := NewMemoryEvidence(m)
		svc := NewShadowService(m, evidence)
		baselineID := seedBaseline(t, m, evidence, "baseline-depth")

		if _, err := svc.Submit(ctx, shadowRequest("shadow-depth", baselineID)); err != nil {
			t.Fatalf("shadow Submit: %v", err)
		}
		// 主车道深度仍是 0：影子不该把它顶到上限。
		if _, _, err := m.Enqueue(ctx, &RunRecord{IdempotencyKey: "primary-1", RequestJSON: json.RawMessage(`{"a":1}`)}); err != nil {
			t.Fatalf("primary enqueue with a shadow pending: %v", err)
		}
		// 主车道自己的上限照旧生效。
		if _, _, err := m.Enqueue(ctx, &RunRecord{IdempotencyKey: "primary-2", RequestJSON: json.RawMessage(`{"a":2}`)}); !errors.Is(err, ErrQueueFull) {
			t.Fatalf("second primary error = %v, want ErrQueueFull", err)
		}
	})

	t.Run("影子车道满不影响主任务", func(t *testing.T) {
		m := NewMemory(MemoryOptions{MaxShadowPending: 1})
		evidence := NewMemoryEvidence(m)
		svc := NewShadowService(m, evidence)
		baselineID := seedBaseline(t, m, evidence, "baseline-full")
		if _, err := svc.Submit(ctx, shadowRequest("shadow-full-1", baselineID)); err != nil {
			t.Fatalf("first shadow: %v", err)
		}
		if _, err := svc.Submit(ctx, shadowRequest("shadow-full-2", baselineID)); !errors.Is(err, ErrShadowLaneFull) {
			t.Fatalf("second shadow error = %v, want ErrShadowLaneFull", err)
		}
		// 主任务照常提交：影子满只影响影子。
		if _, _, err := m.Enqueue(ctx, &RunRecord{IdempotencyKey: "primary-after-shadow-full", RequestJSON: json.RawMessage(`{"a":1}`)}); err != nil {
			t.Fatalf("primary enqueue after shadow lane full: %v", err)
		}
	})

	t.Run("领取顺序主任务优先", func(t *testing.T) {
		m := NewMemory()
		evidence := NewMemoryEvidence(m)
		svc := NewShadowService(m, evidence)
		baselineID := seedBaseline(t, m, evidence, "baseline-claim")
		if _, err := svc.Submit(ctx, shadowRequest("shadow-claim", baselineID)); err != nil {
			t.Fatalf("shadow Submit: %v", err)
		}
		primary, _, err := m.Enqueue(ctx, &RunRecord{IdempotencyKey: "primary-claim", RequestJSON: json.RawMessage(`{"a":1}`)})
		if err != nil {
			t.Fatalf("primary enqueue: %v", err)
		}
		claimed, err := m.Claim(ctx, "w-1", time.Minute)
		if err != nil {
			t.Fatalf("claim: %v", err)
		}
		if claimed.ID != primary.ID {
			t.Fatalf("claimed %s (priority %d), want the primary run %s", claimed.ID, claimed.Priority, primary.ID)
		}
	})
}
