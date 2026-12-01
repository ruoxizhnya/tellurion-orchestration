package pgstore_test

// 真库腿：证据 kind 词表的**存量库升级**（V-25.P2 回归）。
//
// 背景（真库实测）：`run.run_evidence` 的 `run_evidence_kind_vocab` 原来是 6 值，
// 补 `shadow_spec` 的第一版守卫写的是「约束已存在就跳过」——存量库因此永远升不上来，
// 写入 `kind=shadow_spec` 被库侧 CHECK 拒（`TestPGShadowLane` 在真库腿上红）。
//
// 本用例把库主动退回到 6 值词表（=存量库），然后：
//  1. 证明 6 值词表下 `shadow_spec` 写不进去（复现）；
//  2. 跑一次 `Migrate`（与启动同路径）；
//  3. 证明词表换成最终形态、**存量 `reuse` 行不丢**、`shadow_spec` 可写、
//     未知 kind 仍被拒（放宽不能变成「什么都收」）。

import (
	"context"
	"strings"
	"testing"

	"tellurion-orchestration/internal/pgstore"
	"tellurion-orchestration/internal/queue"
)

func TestPGKindVocabularyUpgradesFromLegacy(t *testing.T) {
	store := newStore(t)
	ctx := context.Background()
	pool := store.Pool()

	// 存量行：一个 run + 一条 kind=reuse 证据（6 值词表里合法，升级后必须还在）。
	row, _, err := store.Queue(nil, pgstore.Options{}).Enqueue(ctx, &queue.RunRecord{
		IdempotencyKey: "vocab-legacy-run",
		RequestJSON:    []byte(`{"strategy":"momentum"}`),
	})
	if err != nil {
		t.Fatalf("seed run: %v", err)
	}
	const evidenceID = "vocab-legacy-evidence"
	if _, err := pool.Exec(ctx, `INSERT INTO run.run_evidence
		(evidence_id, kind, run_id, payload_json, payload_canonical, payload_hash)
		VALUES ($1, 'reuse', $2, '{"k":"v"}'::jsonb, '{"k":"v"}', $3)`,
		evidenceID, row.ID, strings.Repeat("a", 64)); err != nil {
		t.Fatalf("seed legacy reuse evidence: %v", err)
	}

	// 退回 6 值词表 = 存量库形态。DROP / ADD 必须分两条执行（同一条 -c 是一个事务）。
	if _, err := pool.Exec(ctx, `ALTER TABLE run.run_evidence DROP CONSTRAINT run_evidence_kind_vocab`); err != nil {
		t.Fatalf("drop vocabulary: %v", err)
	}
	if _, err := pool.Exec(ctx, `ALTER TABLE run.run_evidence ADD CONSTRAINT run_evidence_kind_vocab
		CHECK (kind IN ('replay','correlation','reuse','reuse_conflict','shadow','skill'))`); err != nil {
		t.Fatalf("install legacy vocabulary: %v", err)
	}

	insert := func(id, kind string) error {
		_, err := pool.Exec(ctx, `INSERT INTO run.run_evidence
			(evidence_id, kind, run_id, payload_json, payload_canonical, payload_hash)
			VALUES ($1, $2, $3, '{}'::jsonb, '{}', $4)`, id, kind, row.ID, strings.Repeat("b", 64))
		return err
	}

	// ① 复现：6 值词表写不进 shadow_spec。
	if err := insert("vocab-probe-before", "shadow_spec"); err == nil {
		t.Fatal("legacy vocabulary unexpectedly accepted kind=shadow_spec (reproduction lost)")
	}

	// ② 走启动同一条迁移路径。
	if err := store.Migrate(ctx); err != nil {
		t.Fatalf("Migrate on legacy vocabulary: %v", err)
	}

	// ③ 词表已是最终形态。
	var def string
	if err := pool.QueryRow(ctx, `SELECT pg_get_constraintdef(oid) FROM pg_constraint
		WHERE conname = 'run_evidence_kind_vocab' AND conrelid = 'run.run_evidence'::regclass`).Scan(&def); err != nil {
		t.Fatalf("read vocabulary: %v", err)
	}
	for _, kind := range []string{"shadow_comparison", "shadow_spec", "oos", "skill"} {
		if !strings.Contains(def, "'"+kind+"'") {
			t.Fatalf("vocabulary %q is missing %q after migration", def, kind)
		}
	}

	// ④ 存量行不丢（升级不能拿「清库」换通过）。
	var kept int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM run.run_evidence WHERE evidence_id = $1`, evidenceID).Scan(&kept); err != nil {
		t.Fatalf("count legacy row: %v", err)
	}
	if kept != 1 {
		t.Fatalf("legacy reuse evidence rows = %d, want 1（升级不得清掉存量证据）", kept)
	}

	// ⑤ shadow_spec 可写，未知 kind 仍被拒。
	if err := insert("vocab-probe-after", "shadow_spec"); err != nil {
		t.Fatalf("shadow_spec still rejected after migration: %v", err)
	}
	if err := insert("vocab-probe-bogus", "no_such_kind"); err == nil {
		t.Fatal("widened vocabulary accepted an unknown kind（放宽不等于什么都收）")
	}
}
