package pgstore

// `run.forward_paper_specs` + `run.forward_paper_runs` 的 PostgreSQL 实现
// （V3 M2 T7，2026-12-07）。
//
// 与 forwardpaper.MemoryStore 同口径：spec 冲突在写侧按约束名判定
// （paper_id 主键 / spec_hash 唯一索引兜底）、run 行 `ON CONFLICT DO NOTHING`
// 幂等 upsert（同日读回既有行，不覆盖）、SetState 用 `WHERE state = from` 的
// CAS（竞争失败回 ErrInvalidTransition）。多进程下两个 Start / 两个 RunDay
// 的原子性由库的约束承担——这正是内存实现做不到的一层。

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	cfp "github.com/ruoxizhnya/tellurion-contracts/forwardpaper"

	"tellurion-orchestration/internal/forwardpaper"
)

// ForwardPaper 是 forwardpaper.Store 的 PG 实现。
type ForwardPaper struct{ pool *pgxpool.Pool }

// 编译期断言：方法集少一个就是实现方全红。
var _ forwardpaper.Store = (*ForwardPaper)(nil)

// ForwardPaper 返回 forwardpaper.Store 的 PG 实现。
func (s *Store) ForwardPaper() *ForwardPaper { return &ForwardPaper{pool: s.pool} }

const fpSpecColumns = `paper_id, definition_hash, protocol_ref, account_id, universe_ref,
	start_date, end_date, calendar_ref, cost_model_ref, risk_policy_ref, baseline_ref,
	stop_conditions, registered_by, registered_at, spec_hash, state, state_reason`

const fpRunColumns = `paper_id, trading_day, state, run_id, decision_id, filled,
	error_code, error_message, metrics, created_at`

const fpInsertSpecSQL = `
	INSERT INTO run.forward_paper_specs
		(paper_id, definition_hash, protocol_ref, account_id, universe_ref,
		 start_date, end_date, calendar_ref, cost_model_ref, risk_policy_ref,
		 baseline_ref, stop_conditions, registered_by, registered_at, spec_hash)
	VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, CAST($12::text AS jsonb), $13, $14, $15)
	RETURNING ` + fpSpecColumns

// SaveSpec 见 forwardpaper.Store 契约。唯一约束撞上时按约束名分流：
// `forward_paper_specs_pkey` ⇒ 按 spec_hash 判幂等 / paper_id 冲突；
// `forward_paper_specs_spec_hash_key` ⇒ spec_hash 冲突（同指纹不同 id）。
func (p *ForwardPaper) SaveSpec(ctx context.Context, spec forwardpaper.Spec) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	startDate, err := time.Parse("2006-01-02", spec.StartDate)
	if err != nil {
		return false, fmt.Errorf("%w: start_date %q 不是 YYYY-MM-DD：%v", forwardpaper.ErrInvalidRequest, spec.StartDate, err)
	}
	endDate, err := time.Parse("2006-01-02", spec.EndDate)
	if err != nil {
		return false, fmt.Errorf("%w: end_date %q 不是 YYYY-MM-DD：%v", forwardpaper.ErrInvalidRequest, spec.EndDate, err)
	}
	registeredAt, err := time.Parse(time.RFC3339, spec.RegisteredAt)
	if err != nil {
		return false, fmt.Errorf("%w: registered_at %q 不是 RFC3339：%v", forwardpaper.ErrInvalidRequest, spec.RegisteredAt, err)
	}
	conds, err := json.Marshal(spec.StopConditions)
	if err != nil {
		return false, fmt.Errorf("pgstore: encode stop_conditions: %w", err)
	}
	row := p.pool.QueryRow(ctx, fpInsertSpecSQL,
		spec.PaperID, spec.DefinitionHash, spec.ProtocolRef, spec.AccountID, spec.UniverseRef,
		startDate, endDate, spec.CalendarRef, spec.CostModelRef, spec.RiskPolicyRef,
		spec.BaselineRef, string(conds), spec.RegisteredBy, registeredAt, spec.SpecHash)
	if _, err := rowToFPSpec(row); err != nil {
		var pe *pgconn.PgError
		if !errors.As(err, &pe) || pe.Code != "23505" {
			return false, err
		}
		// 唯一约束撞上：按约束名分流，判幂等还是冲突（与内存实现同一份判据）。
		if pe.ConstraintName == "forward_paper_specs_spec_hash_key" {
			return false, fmt.Errorf("%w: spec_hash %s 已被另一 paper_id 注册（同一份预注册指纹只能有一个身份）",
				forwardpaper.ErrSpecHashConflict, spec.SpecHash)
		}
		existing, getErr := p.GetSpec(ctx, spec.PaperID)
		if getErr != nil {
			return false, getErr
		}
		if existing.Spec.SpecHash == spec.SpecHash {
			return false, nil
		}
		return false, fmt.Errorf("%w: paper_id %s 已注册为另一份 spec（既有 %s ≠ 本次 %s）；spec 一经 registered 不可改，改 = 新 paper_id",
			forwardpaper.ErrPaperIDConflict, spec.PaperID, existing.Spec.SpecHash, spec.SpecHash)
	}
	return true, nil
}

// GetSpec 见 forwardpaper.Store 契约。
func (p *ForwardPaper) GetSpec(ctx context.Context, paperID string) (forwardpaper.SpecRow, error) {
	if err := ctx.Err(); err != nil {
		return forwardpaper.SpecRow{}, err
	}
	row := p.pool.QueryRow(ctx, `SELECT `+fpSpecColumns+`
		FROM run.forward_paper_specs WHERE paper_id = $1`, paperID)
	rowOut, err := rowToFPSpec(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return forwardpaper.SpecRow{}, fmt.Errorf("%w: %s", forwardpaper.ErrPaperNotFound, paperID)
	}
	if err != nil {
		return forwardpaper.SpecRow{}, err
	}
	return rowOut, nil
}

// ListSpecsByDefinition 见 forwardpaper.Store 契约（registered_at 降序，晋级门禁
// 取第一行作为「最新 spec」；Go 侧再做 tie-break，SQL 序只是驱动序）。
func (p *ForwardPaper) ListSpecsByDefinition(ctx context.Context, definitionHash string) ([]forwardpaper.SpecRow, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rows, err := p.pool.Query(ctx, `SELECT `+fpSpecColumns+`
		FROM run.forward_paper_specs WHERE definition_hash = $1
		ORDER BY registered_at DESC, paper_id DESC`, definitionHash)
	if err != nil {
		return nil, fmt.Errorf("pgstore: list forward paper specs: %w", err)
	}
	defer rows.Close()
	out := make([]forwardpaper.SpecRow, 0, 2)
	for rows.Next() {
		rec, err := rowToFPSpec(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("pgstore: list forward paper specs: %w", err)
	}
	return out, nil
}

// SetState 见 forwardpaper.Store 契约（CAS：`WHERE state = from`，0 行受影响 =
// 竞争失败或行不存在，读一次区分两者）。
func (p *ForwardPaper) SetState(ctx context.Context, paperID string, from, to forwardpaper.State, reason string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	tag, err := p.pool.Exec(ctx, `UPDATE run.forward_paper_specs
		SET state = $3, state_reason = $4
		WHERE paper_id = $1 AND state = $2`, paperID, string(from), string(to), nullableText(reason))
	if err != nil {
		return fmt.Errorf("pgstore: set forward paper state: %w", err)
	}
	if tag.RowsAffected() == 1 {
		return nil
	}
	current, getErr := p.GetSpec(ctx, paperID)
	if getErr != nil {
		return getErr
	}
	return fmt.Errorf("%w: paper %s 当前态是 %s，请求的 from=%s",
		forwardpaper.ErrInvalidTransition, paperID, current.State, from)
}

const fpInsertRunSQL = `
	INSERT INTO run.forward_paper_runs
		(paper_id, trading_day, state, run_id, decision_id, filled,
		 error_code, error_message, metrics)
	VALUES ($1, $2, $3, $4, $5, $6, $7, $8, CAST($9::text AS jsonb))
	ON CONFLICT (paper_id, trading_day) DO NOTHING
	RETURNING ` + fpRunColumns

// SaveRun 见 forwardpaper.Store 契约（同日幂等：撞主键 ⇒ 读回既有行，不覆盖）。
func (p *ForwardPaper) SaveRun(ctx context.Context, rec forwardpaper.RunRecord) (forwardpaper.RunRecord, bool, error) {
	if err := ctx.Err(); err != nil {
		return forwardpaper.RunRecord{}, false, err
	}
	day, err := time.Parse("2006-01-02", rec.TradingDay)
	if err != nil {
		return forwardpaper.RunRecord{}, false, fmt.Errorf("%w: trading_day %q 不是 YYYY-MM-DD：%v",
			forwardpaper.ErrInvalidRequest, rec.TradingDay, err)
	}
	metrics, err := json.Marshal(rec.Metrics)
	if err != nil {
		return forwardpaper.RunRecord{}, false, fmt.Errorf("pgstore: encode metrics: %w", err)
	}
	if rec.Metrics == nil {
		metrics = []byte("null")
	}
	row := p.pool.QueryRow(ctx, fpInsertRunSQL,
		rec.PaperID, day, string(rec.State), nullableText(rec.RunID), nullableText(rec.DecisionID),
		rec.Filled, nullableText(rec.ErrorCode), nullableText(rec.ErrorMessage), string(metrics))
	saved, err := rowToFPRun(row)
	if err == nil {
		return saved, true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return forwardpaper.RunRecord{}, false, err
	}
	// ON CONFLICT DO NOTHING ⇒ 已有行：幂等读回（外键不存在的情况由 23503 兜，
	// 控制面先查 spec，这里不重复处理）。
	return p.getRun(ctx, rec.PaperID, rec.TradingDay)
}

// ListRuns 见 forwardpaper.Store 契约（trading_day 升序）。
func (p *ForwardPaper) ListRuns(ctx context.Context, paperID string) ([]forwardpaper.RunRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rows, err := p.pool.Query(ctx, `SELECT `+fpRunColumns+`
		FROM run.forward_paper_runs WHERE paper_id = $1 ORDER BY trading_day ASC`, paperID)
	if err != nil {
		return nil, fmt.Errorf("pgstore: list forward paper runs: %w", err)
	}
	defer rows.Close()
	out := make([]forwardpaper.RunRecord, 0, 8)
	for rows.Next() {
		rec, err := rowToFPRun(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("pgstore: list forward paper runs: %w", err)
	}
	return out, nil
}

// getRun 按 (paper_id, trading_day) 读一行；没有 ⇒ ErrPaperNotFound（paper 不存在
// 才会走到这里，日期维度的缺失由调用方语义保证）。
func (p *ForwardPaper) getRun(ctx context.Context, paperID, tradingDay string) (forwardpaper.RunRecord, bool, error) {
	day, err := time.Parse("2006-01-02", tradingDay)
	if err != nil {
		return forwardpaper.RunRecord{}, false, fmt.Errorf("%w: trading_day %q 不是 YYYY-MM-DD：%v",
			forwardpaper.ErrInvalidRequest, tradingDay, err)
	}
	row := p.pool.QueryRow(ctx, `SELECT `+fpRunColumns+`
		FROM run.forward_paper_runs WHERE paper_id = $1 AND trading_day = $2`, paperID, day)
	rec, err := rowToFPRun(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return forwardpaper.RunRecord{}, false, fmt.Errorf("%w: %s（%s 的行不存在且写入被拒）",
			forwardpaper.ErrPaperNotFound, paperID, tradingDay)
	}
	if err != nil {
		return forwardpaper.RunRecord{}, false, err
	}
	return rec, false, nil
}

// rowToFPSpec 把一行扫成 SpecRow（CHAR(64) 读侧 TrimSpace，与 promotion 同先例）。
func rowToFPSpec(row pgx.Row) (forwardpaper.SpecRow, error) {
	var (
		rec                                      forwardpaper.SpecRow
		paperID                                  string
		definitionHash, protocolRef, accountID   string
		universeRef, calendarRef, costModelRef   string
		riskPolicyRef, baselineRef, registeredBy string
		specHash                                 string
		startDate, endDate, registeredAt         time.Time
		condsRaw                                 string
		state                                    string
		stateReason                              *string
	)
	err := row.Scan(&paperID, &definitionHash, &protocolRef, &accountID, &universeRef,
		&startDate, &endDate, &calendarRef, &costModelRef, &riskPolicyRef,
		&baselineRef, &condsRaw, &registeredBy, &registeredAt, &specHash, &state, &stateReason)
	if err != nil {
		return forwardpaper.SpecRow{}, err
	}
	var conds []cfp.StopCondition
	if err := json.Unmarshal([]byte(condsRaw), &conds); err != nil {
		return forwardpaper.SpecRow{}, fmt.Errorf("pgstore: decode stop_conditions: %w", err)
	}
	rec.Spec = forwardpaper.Spec{
		PaperID:        paperID,
		DefinitionHash: strings.TrimRight(definitionHash, " "),
		ProtocolRef:    protocolRef,
		AccountID:      accountID,
		UniverseRef:    universeRef,
		StartDate:      startDate.UTC().Format("2006-01-02"),
		EndDate:        endDate.UTC().Format("2006-01-02"),
		CalendarRef:    calendarRef,
		CostModelRef:   costModelRef,
		RiskPolicyRef:  riskPolicyRef,
		BaselineRef:    baselineRef,
		StopConditions: conds,
		RegisteredBy:   registeredBy,
		RegisteredAt:   registeredAt.UTC().Truncate(time.Second).Format(time.RFC3339),
		SpecHash:       strings.TrimRight(specHash, " "),
	}
	rec.State = forwardpaper.State(state)
	if stateReason != nil {
		rec.Reason = *stateReason
	}
	return rec, nil
}

// rowToFPRun 把一行扫成 RunRecord。
func rowToFPRun(row pgx.Row) (forwardpaper.RunRecord, error) {
	var (
		rec                     forwardpaper.RunRecord
		paperID                 string
		tradingDay              time.Time
		state                   string
		runID, decisionID       *string
		filled                  int
		errorCode, errorMessage *string
		metricsRaw              *string
		createdAt               time.Time
	)
	err := row.Scan(&paperID, &tradingDay, &state, &runID, &decisionID, &filled,
		&errorCode, &errorMessage, &metricsRaw, &createdAt)
	if err != nil {
		return forwardpaper.RunRecord{}, err
	}
	rec.PaperID = paperID
	rec.TradingDay = tradingDay.UTC().Format("2006-01-02")
	rec.State = forwardpaper.State(state)
	if runID != nil {
		rec.RunID = *runID
	}
	if decisionID != nil {
		rec.DecisionID = *decisionID
	}
	rec.Filled = filled
	if errorCode != nil {
		rec.ErrorCode = *errorCode
	}
	if errorMessage != nil {
		rec.ErrorMessage = *errorMessage
	}
	if metricsRaw != nil && *metricsRaw != "null" {
		if err := json.Unmarshal([]byte(*metricsRaw), &rec.Metrics); err != nil {
			return forwardpaper.RunRecord{}, fmt.Errorf("pgstore: decode metrics: %w", err)
		}
	}
	_ = createdAt
	return rec, nil
}
