package pgstore_test

// `run.strategy_promotions` + `run.promotion_reviews` 的 PG 专属腿（V3 M2 T3）。
//
// 只测「内存实现做不到 / 数据库约束本身」这一层：CHAR(n) 补空格的读侧补偿、
// transition_hash 唯一索引与 review_id 主键的幂等 / 冲突兜底、JSONB 往返。
// 语义本身（幂等 / 分离 / 准入）由 internal/promotion 的内存套件钉住，PG 腿
// 不重复。需要 ORCHESTRATION_TEST_DSN；未设则 skip（台账必须记「未执行」）。

import (
	"context"
	"strings"
	"testing"
	"time"

	cp "github.com/ruoxizhnya/tellurion-contracts/promotion"
	rv "github.com/ruoxizhnya/tellurion-contracts/review"

	"tellurion-orchestration/internal/pgstore"
	"tellurion-orchestration/internal/promotion"
)

func pgstoreStore(t *testing.T) *pgstore.Store {
	t.Helper()
	if harness == nil {
		t.Skip("ORCHESTRATION_TEST_DSN is not set; skipping PostgreSQL legs（CI 无库时的预期状态）")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := harness.Reset(ctx); err != nil {
		t.Fatalf("%v", err)
	}
	return harness.Store()
}

func promotionTransition(t *testing.T, from, to cp.Stage) promotion.TransitionRecord {
	t.Helper()
	tr := cp.Transition{
		DefinitionHash: "1111111111111111111111111111111111111111111111111111111111111111",
		From:           from, To: to, Actor: "alice", Reason: "按判据推进",
		EvidenceID:   "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		EvidenceHash: "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd",
		EvidenceRefs: []string{"analytics://diff/r1", "research://protocol/p/v1@" + strings.Repeat("3", 64)},
		DecidedAt:    "2026-12-07T00:00:00Z",
	}
	hash, err := tr.ContentHash()
	if err != nil {
		t.Fatalf("content hash: %v", err)
	}
	return promotion.TransitionRecord{
		LadderVersion: cp.LadderVersion, TransitionHash: hash, Transition: tr,
	}
}

func promotionReview(t *testing.T, chain rv.Chain, reviewer string, role rv.Role) promotion.ReviewRecord {
	t.Helper()
	att := rv.Attestation{
		Chain: chain, DefinitionHash: "1111111111111111111111111111111111111111111111111111111111111111",
		EvidenceID: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", Reviewer: reviewer, Role: role,
		Decision: rv.DecisionApproved, DecidedAt: "2026-12-07T00:00:00Z",
		ReportRef:  "analytics://" + string(chain) + "/r1",
		ReportHash: "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
	}
	id, err := att.ComputeReviewID()
	if err != nil {
		t.Fatalf("review id: %v", err)
	}
	att.ReviewID = id
	return promotion.ReviewRecord{Attestation: att}
}

func TestPGPromotionLedgerRoundTrip(t *testing.T) {
	store := pgstoreStore(t)
	ctx := context.Background()
	ledger := store.Promotion()

	rec := promotionTransition(t, cp.StageDraft, cp.StageResearchReady)
	saved, err := ledger.AppendTransition(ctx, rec)
	if err != nil {
		t.Fatalf("append transition: %v", err)
	}
	if saved.ID <= 0 || saved.CreatedAt.IsZero() {
		t.Fatalf("PG 必须分配 id / created_at：%+v", saved)
	}
	// transition_hash 撞唯一索引 ⇒ ErrConflict（幂等命中走 FindTransition）。
	if _, err := ledger.AppendTransition(ctx, rec); err == nil {
		t.Fatalf("同 transition_hash 重复落账应冲突")
	}
	got, err := ledger.FindTransition(ctx, rec.Transition.DefinitionHash, rec.TransitionHash)
	if err != nil || got == nil {
		t.Fatalf("find transition: %v %v", got, err)
	}
	if got.TransitionHash != rec.TransitionHash ||
		got.Transition.DefinitionHash != rec.Transition.DefinitionHash ||
		got.Transition.From != rec.Transition.From || got.Transition.To != rec.Transition.To ||
		got.Transition.Actor != rec.Transition.Actor || got.Transition.Reason != rec.Transition.Reason ||
		got.Transition.EvidenceID != rec.Transition.EvidenceID ||
		got.Transition.EvidenceHash != rec.Transition.EvidenceHash ||
		got.Transition.DecidedAt != rec.Transition.DecidedAt ||
		strings.Join(got.Transition.EvidenceRefs, ",") != strings.Join(rec.Transition.EvidenceRefs, ",") {
		t.Fatalf("round trip 漂移：\n got %+v\nwant %+v", got.Transition, rec.Transition)
	}
	rows, err := ledger.ListTransitions(ctx, rec.Transition.DefinitionHash)
	if err != nil || len(rows) != 1 {
		t.Fatalf("list transitions: %v %d", err, len(rows))
	}

	// review：首写 created=true；同载荷幂等 created=false；换载荷冲突。
	rev := promotionReview(t, rv.ChainInvestment, "alice", rv.RoleReviewer)
	created, err := ledger.AppendReview(ctx, rev)
	if err != nil || !created {
		t.Fatalf("append review: %v %v", created, err)
	}
	created, err = ledger.AppendReview(ctx, rev)
	if err != nil || created {
		t.Fatalf("同载荷重投应幂等 created=false：%v %v", created, err)
	}
	drifted := rev
	drifted.ReportHash = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
	if _, err := ledger.AppendReview(ctx, drifted); err == nil {
		t.Fatalf("同 id 不同载荷应冲突")
	}
	// 例外留痕列往返。
	bob := promotionReview(t, rv.ChainTechnical, "bob", rv.RoleReviewer)
	expires := time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)
	bob.ExceptionReason = "单人时段临时兼任"
	bob.ExceptionExpiresAt = &expires
	if created, err := ledger.AppendReview(ctx, bob); err != nil || !created {
		t.Fatalf("bob: %v %v", created, err)
	}
	rows2, err := ledger.ListReviews(ctx, bob.DefinitionHash)
	if err != nil || len(rows2) != 2 {
		t.Fatalf("list reviews: %v %d", err, len(rows2))
	}
	if rows2[1].ExceptionReason == "" || rows2[1].ExceptionExpiresAt == nil ||
		!rows2[1].ExceptionExpiresAt.Equal(expires) {
		t.Fatalf("例外留痕丢失：%+v", rows2[1])
	}
}
