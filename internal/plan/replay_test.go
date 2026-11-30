package plan_test

// ORCH-V2-P1A-REPLAY-JOB 的规划腿：重放的「入参 → 子 run + 证据坐标」纯函数。
//
// 钉住三件事：
//   - 入参只接受既有 run_spec + 数据集身份（身份缺项一律 ErrInvalidRequest）；
//   - 证据坐标写全三 hash + data_version + 数据集身份 + 调用参数 + seed；
//   - P1a② 的「同一冻结输入」判据可机械比较（ODR-075 D2），改 run_spec 一个
//     字段就必须不再判成同一输入。

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"tellurion-orchestration/internal/plan"
	"tellurion-orchestration/internal/queue"
)

const replaySpec = `{"strategy":"momentum","start_date":"2024-01-02","end_date":"2024-12-31","kernel":"go","seed":42}`

// 六个十六进位串只用来占位：本层不校验 hash 形状（hash 语义归 tellurion）。
const (
	replayDatasetHash = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	replayRiskHash    = "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210"
)

func replayRequest() plan.ReplayRequest {
	return plan.ReplayRequest{
		ParentRunID: "run-parent",
		RunSpec:     json.RawMessage(replaySpec),
		Dataset: plan.ReplayDataset{
			SnapshotHash: replayDatasetHash,
			DataVersion:  "dv-2026-11-30",
			Identity:     json.RawMessage(`{"universe":["600000.SH"],"frequency":"1d"}`),
		},
		RiskRulesHash: replayRiskHash,
		Params:        json.RawMessage(`{"window":20}`),
	}
}

func mustReplayPlan(t *testing.T, req plan.ReplayRequest) *plan.ReplayPlan {
	t.Helper()
	p, err := plan.BuildReplayPlan(req)
	if err != nil {
		t.Fatalf("BuildReplayPlan: %v", err)
	}
	return p
}

func TestBuildReplayPlan_RejectsIncompleteInput(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*plan.ReplayRequest)
		want   string
	}{
		{"missing run_spec", func(r *plan.ReplayRequest) { r.RunSpec = nil }, "run_spec"},
		{"run_spec not object", func(r *plan.ReplayRequest) { r.RunSpec = json.RawMessage(`[1,2]`) }, "run_spec"},
		{"missing parent_run_id", func(r *plan.ReplayRequest) { r.ParentRunID = " " }, "parent_run_id"},
		{"missing dataset hash", func(r *plan.ReplayRequest) { r.Dataset.SnapshotHash = "" }, "dataset.snapshot_hash"},
		{"missing data_version", func(r *plan.ReplayRequest) { r.Dataset.DataVersion = "" }, "dataset.data_version"},
		{"dataset identity not object", func(r *plan.ReplayRequest) {
			r.Dataset.Identity = json.RawMessage(`["600000.SH"]`)
		}, "dataset.identity"},
		{"params not object", func(r *plan.ReplayRequest) { r.Params = json.RawMessage(`42`) }, "params"},
		{"dataset identity not JSON", func(r *plan.ReplayRequest) {
			r.Dataset.Identity = json.RawMessage(`{"a":`)
		}, "dataset.identity"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := replayRequest()
			tc.mutate(&req)
			_, err := plan.BuildReplayPlan(req)
			if !errors.Is(err, plan.ErrInvalidRequest) {
				t.Fatalf("err = %v, want ErrInvalidRequest", err)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %q, want it to name %q", err, tc.want)
			}
		})
	}
}

func TestBuildReplayPlan_KeepsChildSpecUnchanged(t *testing.T) {
	req := replayRequest()
	p := mustReplayPlan(t, req)

	want, err := queue.RequestHash(req.RunSpec)
	if err != nil {
		t.Fatal(err)
	}
	if p.Evidence.RunSpecHash != want {
		t.Fatalf("run_spec_hash = %q, want %q", p.Evidence.RunSpecHash, want)
	}
	// 子 run 请求 = 既有 run_spec，一个字段都不改（重放不是重新调参）。
	var got, wantObj map[string]json.RawMessage
	if err := json.Unmarshal(p.ChildRequest, &got); err != nil {
		t.Fatalf("child request: %v", err)
	}
	if err := json.Unmarshal(req.RunSpec, &wantObj); err != nil {
		t.Fatal(err)
	}
	if len(got) != len(wantObj) {
		t.Fatalf("child spec keys = %d, want %d", len(got), len(wantObj))
	}
	for k, v := range wantObj {
		if string(got[k]) != string(v) {
			t.Fatalf("child spec[%q] = %s, want %s", k, got[k], v)
		}
	}
}

func TestReplayEvidence_PayloadWritesTheThreeHashesAndDataVersion(t *testing.T) {
	p := mustReplayPlan(t, replayRequest())

	// 子 run id 是入队之后的身份：没有它不能落证据（否则证据指向不了任何 run）。
	if _, err := p.Evidence.Payload(); err == nil {
		t.Fatal("Payload without child run id must fail")
	}

	ev := p.Evidence.WithChild("run-child")
	payload, err := ev.Payload()
	if err != nil {
		t.Fatalf("Payload: %v", err)
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(payload, &obj); err != nil {
		t.Fatalf("payload is not a JSON object: %v", err)
	}

	wantStrings := map[string]string{
		"parent_run_id":         "run-parent",
		"child_run_id":          "run-child",
		"run_spec_hash":         p.Evidence.RunSpecHash,
		"dataset_snapshot_hash": replayDatasetHash,
		"risk_rules_hash":       replayRiskHash,
		"data_version":          "dv-2026-11-30",
	}
	for key, want := range wantStrings {
		raw, ok := obj[key]
		if !ok {
			t.Fatalf("payload is missing %q: %s", key, payload)
		}
		var got string
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatalf("payload[%q] is not a string: %s", key, raw)
		}
		if got != want {
			t.Fatalf("payload[%q] = %q, want %q", key, got, want)
		}
	}
	// 数据集身份与调用参数原样保留（不解释、不改写）。
	var dataset map[string]json.RawMessage
	if err := json.Unmarshal(obj["dataset"], &dataset); err != nil {
		t.Fatalf("payload.dataset: %v", err)
	}
	if string(dataset["frequency"]) != `"1d"` {
		t.Fatalf("payload.dataset.frequency = %s", dataset["frequency"])
	}
	var params map[string]json.RawMessage
	if err := json.Unmarshal(obj["params"], &params); err != nil {
		t.Fatalf("payload.params: %v", err)
	}
	if string(params["window"]) != `20` {
		t.Fatalf("payload.params.window = %s", params["window"])
	}
	// seed 是 P1a② 判据的第三维（ODR-075 D2），必须进证据坐标。
	if string(obj["seed"]) != `42` {
		t.Fatalf("payload.seed = %s, want 42", obj["seed"])
	}
}

func TestReplayEvidence_FrozenInputIdentity(t *testing.T) {
	first := mustReplayPlan(t, replayRequest()).FrozenInput()
	second := mustReplayPlan(t, replayRequest()).FrozenInput()
	if !first.Same(second) {
		t.Fatalf("same input must be the same frozen input: %+v vs %+v", first, second)
	}
	if first.Seed == nil || *first.Seed != 42 {
		t.Fatalf("seed = %v, want 42", first.Seed)
	}

	// 破坏验证的判据本体：改 run_spec 一个字段 ⇒ run_spec_hash 变、不再是同一冻结输入。
	changed := replayRequest()
	changed.RunSpec = json.RawMessage(strings.Replace(replaySpec, `"seed":42`, `"seed":7`, 1))
	other := mustReplayPlan(t, changed).FrozenInput()
	if other.RunSpecHash == first.RunSpecHash {
		t.Fatal("changing run_spec must change run_spec_hash")
	}
	if other.Same(first) {
		t.Fatal("changed run_spec must not be judged as the same frozen input")
	}

	// 数据集身份变了同样是另一份冻结输入。
	dsChanged := replayRequest()
	dsChanged.Dataset.SnapshotHash = strings.Repeat("a", 64)
	if mustReplayPlan(t, dsChanged).FrozenInput().Same(first) {
		t.Fatal("changed dataset snapshot must not be judged as the same frozen input")
	}
}

func TestReplayEvidence_AllowsUnregisteredRiskRules(t *testing.T) {
	req := replayRequest()
	req.RiskRulesHash = ""
	ev := mustReplayPlan(t, req).Evidence.WithChild("run-child")
	payload, err := ev.Payload()
	if err != nil {
		t.Fatalf("Payload: %v", err)
	}
	// 空串 = 未登记（与 run_artifacts 同口径），键必须在、值可以是空串。
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(payload, &obj); err != nil {
		t.Fatal(err)
	}
	if string(obj["risk_rules_hash"]) != `""` {
		t.Fatalf("risk_rules_hash = %s, want empty string", obj["risk_rules_hash"])
	}
}

func TestReplayDataset_DefaultsIdentityAndParams(t *testing.T) {
	req := replayRequest()
	req.Dataset.Identity = nil
	req.Params = nil
	ev := mustReplayPlan(t, req).Evidence.WithChild("run-child")
	payload, err := ev.Payload()
	if err != nil {
		t.Fatalf("Payload: %v", err)
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(payload, &obj); err != nil {
		t.Fatal(err)
	}
	// 缺省归一成空对象：读侧不用区分「没写」与「空」。
	if string(obj["dataset"]) != `{}` || string(obj["params"]) != `{}` {
		t.Fatalf("dataset/params = %s / %s, want {}", obj["dataset"], obj["params"])
	}
}

// data 仓（fc4f6dd）把 data_version 定为**内容派生**的文本
// `<freq>:<水位>+n=<行数>#c=<内容指纹>`。本仓只原样存、不解析、不比较——
// 判据是 dataset_snapshot_hash + run_spec_hash + seed（ODR-075 D2 / 新口径），
// data_version 是给人看的可读坐标，不是本仓的判定输入。
func TestReplayEvidence_DataVersionIsOpaque(t *testing.T) {
	const version = "1d:2026-11-29+1250=987654#c=3f2a59d1"
	req := replayRequest()
	req.Dataset.DataVersion = version
	ev := mustReplayPlan(t, req).Evidence.WithChild("run-child")
	payload, err := ev.Payload()
	if err != nil {
		t.Fatalf("Payload: %v", err)
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(payload, &obj); err != nil {
		t.Fatal(err)
	}
	if string(obj["data_version"]) != `"`+version+`"` {
		t.Fatalf("data_version = %s, want it stored verbatim", obj["data_version"])
	}

	// 判定不吃 data_version：同一 dataset hash + run_spec hash + seed 就是同一冻结输入。
	other := replayRequest()
	other.Dataset.DataVersion = "1d:2026-11-29+1250=987655#c=deadbeef"
	if !mustReplayPlan(t, other).FrozenInput().Same(ev.FrozenInput()) {
		t.Fatal("frozen input must be judged by dataset/run_spec/seed, not by data_version")
	}
}

// seed 只接受整数：非数字 / 非整数一律视为「没有 seed」（判据里只剩两维），
// 不发明第二套 RunSpec 错误（取值校验归 core）。
func TestReplayEvidence_NonIntegerSeedIsIgnored(t *testing.T) {
	for name, spec := range map[string]string{
		"string seed":     `{"seed":"abc"}`,
		"fractional seed": `{"seed":1.5}`,
	} {
		t.Run(name, func(t *testing.T) {
			req := replayRequest()
			req.RunSpec = json.RawMessage(spec)
			plan := mustReplayPlan(t, req)
			if plan.Evidence.Seed != nil {
				t.Fatalf("seed = %v, want nil", *plan.Evidence.Seed)
			}
		})
	}
}

// FrozenInput.Same 的三条边界：都没有 seed = 同；一边有一边没有 = 不同；
// 两边都有但不同 = 不同。
func TestFrozenInput_SeedBoundaries(t *testing.T) {
	withSeed := mustReplayPlan(t, replayRequest()).FrozenInput()
	noSeedReq := replayRequest()
	noSeedReq.RunSpec = json.RawMessage(`{"strategy":"momentum"}`)
	noSeed := mustReplayPlan(t, noSeedReq).FrozenInput()
	if withSeed.Same(noSeed) || noSeed.Same(withSeed) {
		t.Fatal("nil seed and 42 must not be the same frozen input")
	}
	otherSeedReq := replayRequest()
	otherSeedReq.RunSpec = json.RawMessage(`{"strategy":"momentum","seed":7}`)
	otherSeed := mustReplayPlan(t, otherSeedReq).FrozenInput()
	if withSeed.Same(otherSeed) {
		t.Fatal("seed 42 and seed 7 must not be the same frozen input")
	}
	// 两边都没有 seed（批式策略）：判同。
	anotherNoSeedReq := replayRequest()
	anotherNoSeedReq.RunSpec = json.RawMessage(`{"strategy":"momentum"}`)
	if !noSeed.Same(mustReplayPlan(t, anotherNoSeedReq).FrozenInput()) {
		t.Fatal("two nil seeds must be the same frozen input")
	}

	// 判据本身也要独立成立：真实输入里 seed 在 run_spec 内，改 seed 必改 hash，
	// 所以「同 hash 但一边有 seed」只能直接构造判据来钉（Same 是导出的纯函数）。
	seven := int64(7)
	if (plan.FrozenInput{RunSpecHash: "h", DatasetSnapshotHash: "d"}).Same(
		plan.FrozenInput{RunSpecHash: "h", DatasetSnapshotHash: "d", Seed: &seven}) {
		t.Fatal("nil seed and 7 must not be the same frozen input")
	}
}

// Payload 的防御面：直接构造带非对象 dataset / params 的证据时必须拒绝，
// 而不是把一段形状不对的文本写进审计表。
func TestReplayEvidence_PayloadRejectsNonObjectCoordinates(t *testing.T) {
	base := plan.ReplayEvidence{
		ParentRunID: "run-parent",
		ChildRunID:  "run-child",
		RunSpecHash: strings.Repeat("a", 64),
		Dataset:     json.RawMessage(`{}`),
		Params:      json.RawMessage(`{}`),
	}
	bad := base
	bad.Dataset = json.RawMessage(`[]`)
	if _, err := bad.Payload(); !errors.Is(err, plan.ErrInvalidRequest) {
		t.Fatalf("dataset err = %v, want ErrInvalidRequest", err)
	}
	bad = base
	bad.Params = json.RawMessage(`7`)
	if _, err := bad.Payload(); !errors.Is(err, plan.ErrInvalidRequest) {
		t.Fatalf("params err = %v, want ErrInvalidRequest", err)
	}
}
