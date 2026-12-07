package pgstore

// `run.strategy_promotions` + `run.promotion_reviews` 的 PostgreSQL 实现
// （V3 M2 T3，2026-12-07）。
//
// 与 promotion.MemoryStore 同口径：只追加、ID 升序分配、出库深拷贝、身份判重
// 在写侧完成（transition_hash 唯一索引 / review_id 主键兜底）。两张表都没有
// UPDATE / DELETE——迁移与复核是审计流水，不是可覆盖的状态位。
//
// JSONB 列（evidence_refs / challenge_refs）只作查询面；身份判据一律是
// transition_hash / review_id（内容派生指纹），不走 JSONB 语义。

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	cp "github.com/ruoxizhnya/tellurion-contracts/promotion"
	rv "github.com/ruoxizhnya/tellurion-contracts/review"

	"tellurion-orchestration/internal/promotion"
)

// Promotion 是 promotion.Store 的 PG 实现。
type Promotion struct{ pool *pgxpool.Pool }

// 编译期断言：方法集少一个就是实现方全红。
var _ promotion.Store = (*Promotion)(nil)

// Promotion 返回 promotion.Store 的 PG 实现。
func (s *Store) Promotion() *Promotion { return &Promotion{pool: s.pool} }

const transitionColumns = `id, definition_hash, ladder_version, from_stage, to_stage,
	actor, reason, evidence_id, evidence_hash, evidence_refs, transition_hash, decided_at, created_at`

const insertTransitionSQL = `
	INSERT INTO run.strategy_promotions
		(definition_hash, ladder_version, from_stage, to_stage, actor, reason,
		 evidence_id, evidence_hash, evidence_refs, transition_hash, decided_at)
	VALUES
		($1, $2, $3, $4, $5, $6, $7, $8, CAST($9::text AS jsonb), $10, $11)
	RETURNING ` + transitionColumns

// AppendTransition 见 promotion.Store 契约。transition_hash 撞唯一索引 ⇒
// ErrConflict（幂等命中由服务层先查 FindTransition；这里是并发兜底）。
func (p *Promotion) AppendTransition(ctx context.Context, rec promotion.TransitionRecord) (promotion.TransitionRecord, error) {
	if err := ctx.Err(); err != nil {
		return promotion.TransitionRecord{}, err
	}
	t := rec.Transition
	refs, err := json.Marshal(t.EvidenceRefs)
	if err != nil {
		return promotion.TransitionRecord{}, fmt.Errorf("pgstore: encode evidence_refs: %w", err)
	}
	if len(t.EvidenceRefs) == 0 {
		refs = []byte("[]")
	}
	decidedAt, err := time.Parse(time.RFC3339, t.DecidedAt)
	if err != nil {
		return promotion.TransitionRecord{}, fmt.Errorf("%w: decided_at %q 不是 RFC3339：%v",
			promotion.ErrInvalidRequest, t.DecidedAt, err)
	}
	row := p.pool.QueryRow(ctx, insertTransitionSQL,
		t.DefinitionHash, rec.LadderVersion, string(t.From), string(t.To), t.Actor, t.Reason,
		t.EvidenceID, t.EvidenceHash, string(refs), rec.TransitionHash, decidedAt)
	saved, err := rowToTransition(row)
	if err != nil {
		if isUniqueViolation(err) {
			return promotion.TransitionRecord{}, fmt.Errorf("%w: transition_hash %s already recorded",
				promotion.ErrConflict, rec.TransitionHash)
		}
		return promotion.TransitionRecord{}, err
	}
	return saved, nil
}

// FindTransition 见 promotion.Store 契约。
func (p *Promotion) FindTransition(ctx context.Context, definitionHash, transitionHash string) (*promotion.TransitionRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	row := p.pool.QueryRow(ctx, `SELECT `+transitionColumns+`
		FROM run.strategy_promotions WHERE definition_hash = $1 AND transition_hash = $2`,
		definitionHash, transitionHash)
	rec, err := rowToTransition(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &rec, nil
}

// ListTransitions 见 promotion.Store 契约。
func (p *Promotion) ListTransitions(ctx context.Context, definitionHash string) ([]promotion.TransitionRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rows, err := p.pool.Query(ctx, `SELECT `+transitionColumns+`
		FROM run.strategy_promotions WHERE definition_hash = $1 ORDER BY id ASC`, definitionHash)
	if err != nil {
		return nil, fmt.Errorf("pgstore: list strategy promotions: %w", err)
	}
	defer rows.Close()
	out := make([]promotion.TransitionRecord, 0, 4)
	for rows.Next() {
		rec, err := rowToTransition(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("pgstore: list strategy promotions: %w", err)
	}
	return out, nil
}

func rowToTransition(row pgx.Row) (promotion.TransitionRecord, error) {
	var (
		rec              promotion.TransitionRecord
		definitionHash   string
		ladderVersion    string
		fromStage, toStg string
		actor            string
		reason           string
		evidenceID       string
		evidenceHash     string
		refsRaw          string
		decidedAt        time.Time
		createdAt        sql.NullTime
	)
	err := row.Scan(&rec.ID, &definitionHash, &ladderVersion, &fromStage, &toStg, &actor, &reason,
		&evidenceID, &evidenceHash, &refsRaw, &rec.TransitionHash, &decidedAt, &createdAt)
	if err != nil {
		return promotion.TransitionRecord{}, fmt.Errorf("pgstore: scan strategy promotion: %w", err)
	}
	rec.LadderVersion = ladderVersion
	rec.Transition.DefinitionHash = strings.TrimRight(definitionHash, " ")
	rec.Transition.From = cp.Stage(fromStage)
	rec.Transition.To = cp.Stage(toStg)
	rec.Transition.Actor = actor
	rec.Transition.Reason = reason
	rec.Transition.EvidenceID = strings.TrimRight(evidenceID, " ")
	rec.Transition.EvidenceHash = strings.TrimRight(evidenceHash, " ")
	if err := json.Unmarshal([]byte(refsRaw), &rec.Transition.EvidenceRefs); err != nil {
		return promotion.TransitionRecord{}, fmt.Errorf("pgstore: decode evidence_refs: %w", err)
	}
	rec.Transition.DecidedAt = decidedAt.UTC().Format(time.RFC3339)
	if createdAt.Valid {
		rec.CreatedAt = createdAt.Time.UTC()
	}
	return rec, nil
}

const reviewColumns = `id, review_id, chain, definition_hash, evidence_id, reviewer, role,
	decision, reason, report_ref, report_hash, challenge_refs, exception_reason,
	exception_expires_at, decided_at, created_at`

const insertReviewSQL = `
	INSERT INTO run.promotion_reviews
		(review_id, chain, definition_hash, evidence_id, reviewer, role, decision,
		 reason, report_ref, report_hash, challenge_refs, exception_reason,
		 exception_expires_at, decided_at)
	VALUES
		($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, CAST($11::text AS jsonb), $12, $13, $14)
	RETURNING ` + reviewColumns

// AppendReview 见 promotion.Store 契约：同 review_id 同载荷 ⇒ created=false，
// 不同载荷 ⇒ ErrConflict（内容派生身份不许换内容重用）。
func (p *Promotion) AppendReview(ctx context.Context, rec promotion.ReviewRecord) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	a := rec.Attestation
	refs, err := json.Marshal(a.ChallengeRefs)
	if err != nil {
		return false, fmt.Errorf("pgstore: encode challenge_refs: %w", err)
	}
	if len(a.ChallengeRefs) == 0 {
		refs = []byte("[]")
	}
	decidedAt, err := time.Parse(time.RFC3339, a.DecidedAt)
	if err != nil {
		return false, fmt.Errorf("%w: decided_at %q 不是 RFC3339：%v",
			promotion.ErrInvalidRequest, a.DecidedAt, err)
	}
	var expires any
	if rec.ExceptionExpiresAt != nil {
		expires = rec.ExceptionExpiresAt.UTC()
	}
	row := p.pool.QueryRow(ctx, insertReviewSQL,
		a.ReviewID, string(a.Chain), a.DefinitionHash, a.EvidenceID, a.Reviewer,
		string(a.Role), string(a.Decision), nullableText(a.Reason), nullableText(a.ReportRef),
		nullableText(a.ReportHash), string(refs), nullableText(rec.ExceptionReason),
		expires, decidedAt)
	saved, err := rowToReview(row)
	if err != nil {
		if !isUniqueViolation(err) {
			return false, err
		}
		// 主键撞上：按载荷判幂等还是冲突（与内存实现同一份判据）。
		existing, findErr := p.FindReview(ctx, a.ReviewID)
		if findErr != nil {
			return false, findErr
		}
		if existing != nil && existing.SamePayload(rec) {
			return false, nil
		}
		return false, fmt.Errorf("%w: review_id %s already recorded with a different payload",
			promotion.ErrConflict, a.ReviewID)
	}
	_ = saved
	return true, nil
}

// FindReview 见 promotion.Store 契约。
func (p *Promotion) FindReview(ctx context.Context, reviewID string) (*promotion.ReviewRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	row := p.pool.QueryRow(ctx, `SELECT `+reviewColumns+`
		FROM run.promotion_reviews WHERE review_id = $1`, reviewID)
	rec, err := rowToReview(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &rec, nil
}

// ListReviews 见 promotion.Store 契约。
func (p *Promotion) ListReviews(ctx context.Context, definitionHash string) ([]promotion.ReviewRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rows, err := p.pool.Query(ctx, `SELECT `+reviewColumns+`
		FROM run.promotion_reviews WHERE definition_hash = $1 ORDER BY id ASC`, definitionHash)
	if err != nil {
		return nil, fmt.Errorf("pgstore: list promotion reviews: %w", err)
	}
	defer rows.Close()
	out := make([]promotion.ReviewRecord, 0, 4)
	for rows.Next() {
		rec, err := rowToReview(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("pgstore: list promotion reviews: %w", err)
	}
	return out, nil
}

func rowToReview(row pgx.Row) (promotion.ReviewRecord, error) {
	var (
		rec                   promotion.ReviewRecord
		chain, role, decision string
		definitionHash        string
		evidenceID            string
		reviewer              string
		reviewID              string
		reason, reportRef     sql.NullString
		reportHash            sql.NullString
		refsRaw               string
		exceptionReason       sql.NullString
		exceptionExpiresAt    sql.NullTime
		decidedAt             time.Time
		createdAt             sql.NullTime
	)
	err := row.Scan(&rec.ID, &reviewID, &chain, &definitionHash, &evidenceID, &reviewer, &role,
		&decision, &reason, &reportRef, &reportHash, &refsRaw, &exceptionReason,
		&exceptionExpiresAt, &decidedAt, &createdAt)
	if err != nil {
		return promotion.ReviewRecord{}, fmt.Errorf("pgstore: scan promotion review: %w", err)
	}
	rec.ReviewID = strings.TrimRight(reviewID, " ")
	rec.Chain = rv.Chain(chain)
	rec.DefinitionHash = strings.TrimRight(definitionHash, " ")
	rec.EvidenceID = strings.TrimRight(evidenceID, " ")
	rec.Reviewer = reviewer
	rec.Role = rv.Role(role)
	rec.Decision = rv.Decision(decision)
	rec.Reason = reason.String
	rec.ReportRef = reportRef.String
	rec.ReportHash = strings.TrimRight(reportHash.String, " ")
	if err := json.Unmarshal([]byte(refsRaw), &rec.ChallengeRefs); err != nil {
		return promotion.ReviewRecord{}, fmt.Errorf("pgstore: decode challenge_refs: %w", err)
	}
	rec.ExceptionReason = exceptionReason.String
	if exceptionExpiresAt.Valid {
		t := exceptionExpiresAt.Time.UTC()
		rec.ExceptionExpiresAt = &t
	}
	rec.DecidedAt = decidedAt.UTC().Format(time.RFC3339)
	if createdAt.Valid {
		rec.CreatedAt = createdAt.Time.UTC()
	}
	return rec, nil
}
