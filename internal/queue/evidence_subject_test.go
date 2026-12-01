package queue

// 证据表合并的判据（ADR 0005 的重开条件销账）：
//   - 技能证据与回测证据落**同一张表**，同一查询分别取回且字段不串；
//   - 旧写法（只给 run_id）仍可读可查，主体自动归一成 run；
//   - 主体缺失 / 类型与 kind 不匹配 ⇒ 拒收。

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

const skillEvidenceParams = `{"fill_timing":"next_open","slippage_rate":0.00030,"commission_rate":0.0001}`

// skillEvidencePayload 造一份合法的技能证据 payload（七项齐全，按需改一项）。
func skillEvidencePayload(t *testing.T, mutate func(map[string]any)) json.RawMessage {
	t.Helper()
	_, hash, err := CanonicalWithHash([]byte(skillEvidenceParams))
	if err != nil {
		t.Fatalf("hash locked params: %v", err)
	}
	body := map[string]any{
		"skill_name":         "grid-search",
		"skill_version":      "1.2.0",
		"locked_params_raw":  skillEvidenceParams,
		"locked_params_hash": hash,
		"submitted_by":       "svc-core",
		"attempts":           0,
		"max_attempts":       3,
		"status":             string(RunCompleted),
		"result_status":      string(ResultCompleted),
		"failure_kind":       "",
		"error_code":         "",
		"core_run_id":        "core-run-1",
	}
	if mutate != nil {
		mutate(body)
	}
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}
	return raw
}

// 同一张表、同一套字段语义：按主体分别取回，字段不串；旧读面不改语义。
func TestEvidenceSubject_SkillAndRunOneQueryEach(t *testing.T) {
	clock := func() time.Time { return time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC) }
	runs := NewMemory(MemoryOptions{Now: clock})
	skills := NewMemorySkills(MemoryOptions{Now: clock})
	evidence := NewMemoryEvidence(runs, MemoryOptions{Now: clock})

	runID := enqueueEvidenceRun(t, runs, "k-merged-run")
	job, _, err := skills.EnqueueSkill(t.Context(), SkillJobInput{
		IdempotencyKey: "k-merged-skill",
		SkillName:      "grid-search",
		SkillVersion:   "1.2.0",
		LockedParams:   []byte(skillEvidenceParams),
		Request:        []byte(`{"strategy_id":"s-1"}`),
		SubmittedBy:    "svc-core",
	})
	if err != nil {
		t.Fatalf("enqueue skill: %v", err)
	}

	// 回测证据用**旧写法**写（只给 run_id）：归一由 PrepareEvidence 兜住。
	runEv, err := evidence.SaveEvidence(t.Context(), &EvidenceRecord{
		Kind: EvidenceKindReplay, RunID: runID, ParentRunID: "run-parent",
		Payload: replayPayload(runID),
	})
	if err != nil {
		t.Fatalf("save run evidence: %v", err)
	}
	if runEv.SubjectKind != SubjectKindRun || runEv.SubjectID != runID {
		t.Fatalf("old-style row must normalize to run/%s, got %q/%q", runID, runEv.SubjectKind, runEv.SubjectID)
	}

	skillEv, err := evidence.SaveEvidence(t.Context(), &EvidenceRecord{
		Kind:        EvidenceKindSkill,
		SubjectKind: SubjectKindSkillJob,
		SubjectID:   job.ID,
		Payload:     skillEvidencePayload(t, nil),
	})
	if err != nil {
		t.Fatalf("save skill evidence: %v", err)
	}
	if skillEv.RunID != "" {
		t.Fatalf("skill evidence must not carry run_id, got %q", skillEv.RunID)
	}

	runRows, err := evidence.ListEvidenceBySubject(t.Context(), SubjectKindRun, runID)
	if err != nil {
		t.Fatalf("list run subject: %v", err)
	}
	if len(runRows) != 1 || runRows[0].EvidenceID != runEv.EvidenceID {
		t.Fatalf("run subject rows = %+v, want only the replay evidence", runRows)
	}
	if runRows[0].Kind != EvidenceKindReplay || runRows[0].RunID != runID {
		t.Fatalf("run evidence fields crossed: %+v", runRows[0])
	}
	var replayPayloadObj map[string]json.RawMessage
	if err := json.Unmarshal(runRows[0].Payload, &replayPayloadObj); err != nil {
		t.Fatalf("run payload: %v", err)
	}
	if _, ok := replayPayloadObj["skill_name"]; ok {
		t.Fatal("run evidence payload leaked skill fields")
	}

	skillRows, err := evidence.ListEvidenceBySubject(t.Context(), SubjectKindSkillJob, job.ID)
	if err != nil {
		t.Fatalf("list skill subject: %v", err)
	}
	if len(skillRows) != 1 || skillRows[0].EvidenceID != skillEv.EvidenceID {
		t.Fatalf("skill subject rows = %+v, want only the skill evidence", skillRows)
	}
	if skillRows[0].Kind != EvidenceKindSkill || skillRows[0].SubjectID != job.ID || skillRows[0].RunID != "" {
		t.Fatalf("skill evidence fields crossed: %+v", skillRows[0])
	}
	var skillObj map[string]json.RawMessage
	if err := json.Unmarshal(skillRows[0].Payload, &skillObj); err != nil {
		t.Fatalf("skill payload: %v", err)
	}
	for _, key := range []string{
		"skill_name", "skill_version", "locked_params_raw", "locked_params_hash",
		"submitted_by", "attempts", "max_attempts", "status", "result_status",
		"error_code", "core_run_id",
	} {
		if _, ok := skillObj[key]; !ok {
			t.Fatalf("skill evidence payload is missing %q (seven-item evidence incomplete)", key)
		}
	}

	// 旧读面语义不变：按 run_id 只回回测证据；技能证据没有 run_id，查不到。
	legacy, err := evidence.ListEvidence(t.Context(), runID)
	if err != nil {
		t.Fatalf("legacy list: %v", err)
	}
	if len(legacy) != 1 || legacy[0].EvidenceID != runEv.EvidenceID {
		t.Fatalf("legacy ListEvidence(run_id) = %+v, want only the replay evidence", legacy)
	}
	if rows, err := evidence.ListEvidence(t.Context(), job.ID); err != nil || len(rows) != 0 {
		t.Fatalf("skill rows must not appear in ListEvidence(run_id): %+v (err %v)", rows, err)
	}
}

// 旧行回归：只给 run_id 的写法仍然可读、可按 run 查，且主体两维被回填。
func TestEvidenceSubject_OldRunRowsStayReadable(t *testing.T) {
	runs := NewMemory(MemoryOptions{Now: time.Now})
	evidence := NewMemoryEvidence(runs)
	runID := enqueueEvidenceRun(t, runs, "k-old-row")

	saved, err := evidence.SaveEvidence(t.Context(), &EvidenceRecord{
		Kind: EvidenceKindReplay, RunID: runID, ParentRunID: "run-parent",
		Payload: replayPayload(runID),
	})
	if err != nil {
		t.Fatalf("save: %v", err)
	}
	if saved.SubjectKind != SubjectKindRun || saved.SubjectID != runID || saved.RunID != runID {
		t.Fatalf("normalized row = %+v, want run/%s on all three fields", saved, runID)
	}
	if rows, err := evidence.ListEvidence(t.Context(), runID); err != nil || len(rows) != 1 {
		t.Fatalf("legacy read = %+v (err %v), want 1 row", rows, err)
	}
	if rows, err := evidence.ListEvidenceBySubject(t.Context(), SubjectKindRun, runID); err != nil || len(rows) != 1 {
		t.Fatalf("subject read = %+v (err %v), want 1 row", rows, err)
	}
}

// 主体缺失 / 类型与 kind 不匹配 ⇒ 拒收，且报文点名缺哪一维。
func TestPrepareEvidence_RejectsBadSubject(t *testing.T) {
	cases := []struct {
		name    string
		record  EvidenceRecord
		wantErr string
	}{
		{
			name:   "skill without any subject",
			record: EvidenceRecord{Kind: EvidenceKindSkill, Payload: skillEvidencePayload(t, nil)},
			// 技能证据没有 run_id 可填：缺主体就只能是无主证据。
			wantErr: "subject_kind",
		},
		{
			name: "subject_kind without subject_id",
			record: EvidenceRecord{
				Kind: EvidenceKindSkill, SubjectKind: SubjectKindSkillJob,
				Payload: skillEvidencePayload(t, nil),
			},
			wantErr: "subject_id",
		},
		{
			name: "subject_id without subject_kind",
			record: EvidenceRecord{
				Kind: EvidenceKindReplay, SubjectID: "run-child",
				Payload: replayPayload("run-child"),
			},
			wantErr: "together",
		},
		{
			name: "run subject_id mismatches run_id",
			record: EvidenceRecord{
				Kind: EvidenceKindReplay, RunID: "run-child", ParentRunID: "run-parent",
				SubjectKind: SubjectKindRun, SubjectID: "another-run",
				Payload: replayPayload("run-child"),
			},
			wantErr: "does not match",
		},
		{
			name: "skill kind carried by a run subject",
			record: EvidenceRecord{
				Kind: EvidenceKindSkill, RunID: "run-child", SubjectKind: SubjectKindRun, SubjectID: "run-child",
				Payload: skillEvidencePayload(t, nil),
			},
			wantErr: "requires subject_kind",
		},
		{
			name: "replay kind carried by a skill subject",
			record: EvidenceRecord{
				Kind: EvidenceKindReplay, SubjectKind: SubjectKindSkillJob, SubjectID: "job-1",
				Payload: replayPayload("job-1"),
			},
			wantErr: "requires kind",
		},
		{
			name: "skill evidence with run_id",
			record: EvidenceRecord{
				Kind: EvidenceKindSkill, RunID: "run-child",
				SubjectKind: SubjectKindSkillJob, SubjectID: "job-1",
				Payload: skillEvidencePayload(t, nil),
			},
			wantErr: "must not carry run_id",
		},
		{
			name: "unknown subject_kind",
			record: EvidenceRecord{
				Kind: EvidenceKindReplay, SubjectKind: "batch", SubjectID: "batch-1",
				Payload: replayPayload("batch-1"),
			},
			wantErr: "unknown subject_kind",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := tc.record
			err := PrepareEvidence(&rec)
			if !errors.Is(err, ErrInvalidInput) {
				t.Fatalf("err = %v, want ErrInvalidInput", err)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err = %q, want it to name %q", err, tc.wantErr)
			}
		})
	}
}

// 技能 payload 的七项：缺项 / 原字节被重新编码 / hash 对不上都要拒。
func TestPrepareEvidence_RejectsIncompleteSkillPayload(t *testing.T) {
	cases := []struct {
		name    string
		mutate  func(map[string]any)
		wantErr string
	}{
		{"missing skill_name", func(m map[string]any) { delete(m, "skill_name") }, "skill_name"},
		{"missing skill_version", func(m map[string]any) { delete(m, "skill_version") }, "skill_version"},
		{"missing submitted_by", func(m map[string]any) { delete(m, "submitted_by") }, "submitted_by"},
		{"missing locked_params_raw", func(m map[string]any) { delete(m, "locked_params_raw") }, "locked_params_raw"},
		{"locked_params_raw as object", func(m map[string]any) {
			m["locked_params_raw"] = map[string]any{"fill_timing": "next_open"}
		}, "must be a string"},
		{"hash does not match raw bytes", func(m map[string]any) {
			m["locked_params_hash"] = strings.Repeat("0", 64)
		}, "locked_params_hash"},
		{"missing attempts", func(m map[string]any) { delete(m, "attempts") }, "attempts"},
		{"negative attempts", func(m map[string]any) { m["attempts"] = -1 }, "attempts"},
		{"missing max_attempts", func(m map[string]any) { delete(m, "max_attempts") }, "max_attempts"},
		{"non-terminal status", func(m map[string]any) { m["status"] = string(RunRunning) }, "status"},
		{"bad result_status", func(m map[string]any) { m["result_status"] = "pending" }, "result_status"},
		{"missing error_code key", func(m map[string]any) { delete(m, "error_code") }, "error_code"},
		{"missing core_run_id", func(m map[string]any) { delete(m, "core_run_id") }, "core_run_id"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := EvidenceRecord{
				Kind:        EvidenceKindSkill,
				SubjectKind: SubjectKindSkillJob,
				SubjectID:   "job-1",
				Payload:     skillEvidencePayload(t, tc.mutate),
			}
			err := PrepareEvidence(&rec)
			if !errors.Is(err, ErrInvalidInput) {
				t.Fatalf("err = %v, want ErrInvalidInput", err)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err = %q, want it to name %q", err, tc.wantErr)
			}
		})
	}
}
