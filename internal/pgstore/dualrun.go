package pgstore

// `run.dual_run_specs` + `run.dual_run_days` + `run.authority_switches` 的
// PostgreSQL 实现（V3 M3a T2，2026-12-08）。
//
// 与 dualrun.MemoryStore 同口径：spec 冲突在写侧按约束名判定（`dual_run_id` 主键 /
// `spec_hash` 唯一索引兜底）、日行 `ON CONFLICT DO NOTHING` 幂等（同日读回既有行，
// 不覆盖）、SetState 用 `WHERE state = from` 的 CAS（竞争失败回
// ErrInvalidTransition）、切换记录只插入（没有任何 UPDATE / DELETE 语句）。
// 多进程下两个 Start / 两个同日上报的原子性由库的约束承担——这正是内存实现做不到
// 的一层。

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

	"tellurion-orchestration/internal/dualrun"
)

// DualRun 是 dualrun.Store 的 PG 实现。
type DualRun struct{ pool *pgxpool.Pool }

// 编译期断言：方法集少一个就是实现方全红。
var _ dualrun.Store = (*DualRun)(nil)

// DualRun 返回 dualrun.Store 的 PG 实现。
func (s *Store) DualRun() *DualRun { return &DualRun{pool: s.pool} }

const dualRunSpecColumns = `dual_run_id, spec_json, spec_hash, registered_by,
	registered_at, state, state_reason`

const dualRunDayColumns = `dual_run_id, trading_day, candidate_json, authority_json,
	diff_json, day_hash`

const dualRunSwitchColumns = `switch_id, from_definition_hash, to_definition_hash,
	from_freeze_id, dual_run_id, diff_ref, diff_hash, candidate_evidence_id,
	approver, decided_at, rollback_to, reason, switch_hash`

const insertDualRunSpecSQL = `
	INSERT INTO run.dual_run_specs
		(dual_run_id, spec_json, spec_hash, registered_by, registered_at)
	VALUES ($1, CAST($2::text AS jsonb), $3, $4, $5)
	RETURNING ` + dualRunSpecColumns

// SaveSpec 见 dualrun.Store 契约。唯一约束撞上时按约束名分流：
// `dual_run_specs_pkey` ⇒ 按 spec_hash 判幂等 / 同 id 换载荷冲突；
// `dual_run_specs_spec_hash_key` ⇒ 同指纹换 id 冲突。
func (d *DualRun) SaveSpec(ctx context.Context, spec dualrun.Spec) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	registeredAt, err := time.Parse(time.RFC3339, spec.RegisteredAt)
	if err != nil {
		return false, fmt.Errorf("%w: registered_at %q 不是 RFC3339：%v",
			dualrun.ErrInvalidRequest, spec.RegisteredAt, err)
	}
	raw, err := json.Marshal(spec)
	if err != nil {
		return false, fmt.Errorf("pgstore: encode dual run spec: %w", err)
	}
	row := d.pool.QueryRow(ctx, insertDualRunSpecSQL,
		spec.DualRunID, string(raw), spec.SpecHash, spec.RegisteredBy, registeredAt)
	if _, err := rowToDualRunSpec(row); err != nil {
		var pe *pgconn.PgError
		if !errors.As(err, &pe) || pe.Code != "23505" {
			return false, err
		}
		if pe.ConstraintName == "dual_run_specs_spec_hash_key" {
			return false, fmt.Errorf("%w: spec_hash %s 已被另一 dual_run_id 注册（同一份预注册指纹只能有一个身份）",
				dualrun.ErrSpecConflict, spec.SpecHash)
		}
		existing, getErr := d.GetSpec(ctx, spec.DualRunID)
		if getErr != nil {
			return false, getErr
		}
		if existing.Spec.SpecHash == spec.SpecHash {
			return false, nil
		}
		return false, fmt.Errorf("%w: dual_run_id %s 已注册为另一份 spec（既有 %s ≠ 本次 %s）；spec 一经 registered 不可改，改 = 新 dual_run_id",
			dualrun.ErrSpecConflict, spec.DualRunID, existing.Spec.SpecHash, spec.SpecHash)
	}
	return true, nil
}

// GetSpec 见 dualrun.Store 契约。
func (d *DualRun) GetSpec(ctx context.Context, dualRunID string) (dualrun.SpecRow, error) {
	if err := ctx.Err(); err != nil {
		return dualrun.SpecRow{}, err
	}
	row := d.pool.QueryRow(ctx, `SELECT `+dualRunSpecColumns+`
		FROM run.dual_run_specs WHERE dual_run_id = $1`, dualRunID)
	out, err := rowToDualRunSpec(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return dualrun.SpecRow{}, fmt.Errorf("%w: %s", dualrun.ErrSpecNotFound, dualRunID)
	}
	if err != nil {
		return dualrun.SpecRow{}, err
	}
	return out, nil
}

// SetState 见 dualrun.Store 契约（CAS：`WHERE state = from`，0 行受影响 = 竞争失败
// 或行不存在，读一次区分两者）。
func (d *DualRun) SetState(ctx context.Context, dualRunID string, from, to dualrun.State, reason string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	tag, err := d.pool.Exec(ctx, `UPDATE run.dual_run_specs
		SET state = $3, state_reason = $4
		WHERE dual_run_id = $1 AND state = $2`, dualRunID, string(from), string(to), nullableText(reason))
	if err != nil {
		return fmt.Errorf("pgstore: set dual run state: %w", err)
	}
	if tag.RowsAffected() == 1 {
		return nil
	}
	current, getErr := d.GetSpec(ctx, dualRunID)
	if getErr != nil {
		return getErr
	}
	return fmt.Errorf("%w: dual run %s 当前态是 %s，请求的 from=%s",
		dualrun.ErrInvalidTransition, dualRunID, current.State, from)
}

const insertDualRunDaySQL = `
	INSERT INTO run.dual_run_days
		(dual_run_id, trading_day, candidate_json, authority_json, diff_json, day_hash)
	VALUES ($1, $2, CAST($3::text AS jsonb), CAST($4::text AS jsonb), CAST($5::text AS jsonb), $6)
	ON CONFLICT (dual_run_id, trading_day) DO NOTHING
	RETURNING ` + dualRunDayColumns

// SaveDay 见 dualrun.Store 契约（同日幂等：撞主键 ⇒ 读回既有行，不覆盖）。
func (d *DualRun) SaveDay(ctx context.Context, rec dualrun.DailyRecord, hash string) (dualrun.DayRow, bool, error) {
	if err := ctx.Err(); err != nil {
		return dualrun.DayRow{}, false, err
	}
	day, err := time.Parse("2006-01-02", rec.TradingDay)
	if err != nil {
		return dualrun.DayRow{}, false, fmt.Errorf("%w: trading_day %q 不是 YYYY-MM-DD：%v",
			dualrun.ErrInvalidRequest, rec.TradingDay, err)
	}
	candidate, err := json.Marshal(rec.Candidate)
	if err != nil {
		return dualrun.DayRow{}, false, fmt.Errorf("pgstore: encode candidate chain day: %w", err)
	}
	authority, err := json.Marshal(rec.Authority)
	if err != nil {
		return dualrun.DayRow{}, false, fmt.Errorf("pgstore: encode authority chain day: %w", err)
	}
	diff, err := json.Marshal(rec.Diff)
	if err != nil {
		return dualrun.DayRow{}, false, fmt.Errorf("pgstore: encode diff conclusion: %w", err)
	}
	row := d.pool.QueryRow(ctx, insertDualRunDaySQL,
		rec.DualRunID, day, string(candidate), string(authority), string(diff), hash)
	saved, err := rowToDualRunDay(row)
	if err == nil {
		return saved, true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		if isForeignKeyViolation(err) {
			return dualrun.DayRow{}, false, fmt.Errorf("%w: %s", dualrun.ErrSpecNotFound, rec.DualRunID)
		}
		return dualrun.DayRow{}, false, err
	}
	// ON CONFLICT DO NOTHING ⇒ 已有行：幂等读回（控制面先查 spec，这里不重复处理）。
	return d.getDay(ctx, rec.DualRunID, rec.TradingDay)
}

// ListDays 见 dualrun.Store 契约（trading_day 升序）。
func (d *DualRun) ListDays(ctx context.Context, dualRunID string) ([]dualrun.DayRow, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rows, err := d.pool.Query(ctx, `SELECT `+dualRunDayColumns+`
		FROM run.dual_run_days WHERE dual_run_id = $1 ORDER BY trading_day ASC`, dualRunID)
	if err != nil {
		return nil, fmt.Errorf("pgstore: list dual run days: %w", err)
	}
	defer rows.Close()
	out := make([]dualrun.DayRow, 0, 8)
	for rows.Next() {
		rec, err := rowToDualRunDay(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("pgstore: list dual run days: %w", err)
	}
	return out, nil
}

const insertDualRunSwitchSQL = `
	INSERT INTO run.authority_switches
		(switch_id, from_definition_hash, to_definition_hash, from_freeze_id, dual_run_id,
		 diff_ref, diff_hash, candidate_evidence_id, approver, decided_at,
		 rollback_to, reason, switch_hash)
	VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
	RETURNING ` + dualRunSwitchColumns

// SaveSwitch 见 dualrun.Store 契约（append-only；同 id 同指纹幂等，不同指纹冲突）。
func (d *DualRun) SaveSwitch(ctx context.Context, sw dualrun.AuthoritySwitch) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	decidedAt, err := time.Parse(time.RFC3339, sw.DecidedAt)
	if err != nil {
		return false, fmt.Errorf("%w: decided_at %q 不是 RFC3339：%v",
			dualrun.ErrInvalidRequest, sw.DecidedAt, err)
	}
	row := d.pool.QueryRow(ctx, insertDualRunSwitchSQL,
		sw.SwitchID, sw.FromDefinitionHash, sw.ToDefinitionHash, sw.FromFreezeID, sw.DualRunID,
		sw.DiffRef, sw.DiffHash, sw.CandidateEvidenceID, sw.Approver, decidedAt,
		sw.RollbackTo, sw.Reason, sw.SwitchHash)
	if _, err := rowToDualRunSwitch(row); err != nil {
		var pe *pgconn.PgError
		if !errors.As(err, &pe) {
			return false, err
		}
		if pe.Code == "23503" {
			return false, fmt.Errorf("%w: %s", dualrun.ErrSpecNotFound, sw.DualRunID)
		}
		if pe.Code != "23505" {
			return false, err
		}
		existing, getErr := d.getSwitch(ctx, sw.SwitchID)
		if getErr != nil {
			return false, getErr
		}
		if existing.SwitchHash == sw.SwitchHash {
			return false, nil
		}
		return false, fmt.Errorf("%w: switch_id %s 已记录为另一份裁决（既有 %s ≠ 本次 %s）",
			dualrun.ErrSwitchConflict, sw.SwitchID, existing.SwitchHash, sw.SwitchHash)
	}
	return true, nil
}

// ListSwitches 见 dualrun.Store 契约（追加顺序：created_at 升序，同刻按 switch_id）。
func (d *DualRun) ListSwitches(ctx context.Context, dualRunID string) ([]dualrun.AuthoritySwitch, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rows, err := d.pool.Query(ctx, `SELECT `+dualRunSwitchColumns+`
		FROM run.authority_switches WHERE dual_run_id = $1
		ORDER BY created_at ASC, switch_id ASC`, dualRunID)
	if err != nil {
		return nil, fmt.Errorf("pgstore: list authority switches: %w", err)
	}
	defer rows.Close()
	out := make([]dualrun.AuthoritySwitch, 0, 2)
	for rows.Next() {
		sw, err := rowToDualRunSwitch(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, sw)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("pgstore: list authority switches: %w", err)
	}
	return out, nil
}

// getDay 按 (dual_run_id, trading_day) 读一行。
func (d *DualRun) getDay(ctx context.Context, dualRunID, tradingDay string) (dualrun.DayRow, bool, error) {
	day, err := time.Parse("2006-01-02", tradingDay)
	if err != nil {
		return dualrun.DayRow{}, false, fmt.Errorf("%w: trading_day %q 不是 YYYY-MM-DD：%v",
			dualrun.ErrInvalidRequest, tradingDay, err)
	}
	row := d.pool.QueryRow(ctx, `SELECT `+dualRunDayColumns+`
		FROM run.dual_run_days WHERE dual_run_id = $1 AND trading_day = $2`, dualRunID, day)
	rec, err := rowToDualRunDay(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return dualrun.DayRow{}, false, fmt.Errorf("%w: %s（%s 的日账行不存在且写入被拒）",
			dualrun.ErrSpecNotFound, dualRunID, tradingDay)
	}
	if err != nil {
		return dualrun.DayRow{}, false, err
	}
	return rec, false, nil
}

// getSwitch 按 switch_id 读一行。
func (d *DualRun) getSwitch(ctx context.Context, switchID string) (dualrun.AuthoritySwitch, error) {
	row := d.pool.QueryRow(ctx, `SELECT `+dualRunSwitchColumns+`
		FROM run.authority_switches WHERE switch_id = $1`, switchID)
	sw, err := rowToDualRunSwitch(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return dualrun.AuthoritySwitch{}, fmt.Errorf("%w: switch %s", dualrun.ErrSpecNotFound, switchID)
	}
	if err != nil {
		return dualrun.AuthoritySwitch{}, err
	}
	return sw, nil
}

// rowToDualRunSpec 把一行扫成 SpecRow（CHAR 列读侧 TrimRight，与 promotion /
// forwardpaper 同先例）。
func rowToDualRunSpec(row pgx.Row) (dualrun.SpecRow, error) {
	var (
		rec          dualrun.SpecRow
		dualRunID    string
		specRaw      string
		specHash     string
		registeredBy string
		registeredAt time.Time
		state        string
		stateReason  *string
	)
	if err := row.Scan(&dualRunID, &specRaw, &specHash, &registeredBy, &registeredAt, &state, &stateReason); err != nil {
		return dualrun.SpecRow{}, err
	}
	if err := json.Unmarshal([]byte(specRaw), &rec.Spec); err != nil {
		return dualrun.SpecRow{}, fmt.Errorf("pgstore: decode dual run spec: %w", err)
	}
	// 列是身份列、JSONB 是载荷：两处必须逐字段同值，否则读面与索引会各说一套。
	// 只比索引列（id / hash / 注册人 / 时刻），不复算指纹（读路径不复算，见 DDL 注释）。
	if got := strings.TrimRight(dualRunID, " "); rec.Spec.DualRunID != got {
		return dualrun.SpecRow{}, fmt.Errorf("pgstore: dual_run_id 列 %q 与 spec_json 里 %q 不一致", got, rec.Spec.DualRunID)
	}
	if got := strings.TrimRight(specHash, " "); rec.Spec.SpecHash != got {
		return dualrun.SpecRow{}, fmt.Errorf("pgstore: spec_hash 列 %q 与 spec_json 里 %q 不一致", got, rec.Spec.SpecHash)
	}
	rec.Spec.RegisteredBy = registeredBy
	rec.Spec.RegisteredAt = registeredAt.UTC().Format(time.RFC3339)
	rec.State = dualrun.State(state)
	if stateReason != nil {
		rec.Reason = *stateReason
	}
	return rec, nil
}

// rowToDualRunDay 把一行扫成 DayRow（三条载荷各自解码回 contracts 形状；读面不复算
// day_hash——JSONB 规范化数字文本会让复算失真，指纹以列为准）。
func rowToDualRunDay(row pgx.Row) (dualrun.DayRow, error) {
	var (
		rec                                 dualrun.DayRow
		dualRunID                           string
		tradingDay                          time.Time
		candidateRaw, authorityRaw, diffRaw string
		dayHash                             string
	)
	err := row.Scan(&dualRunID, &tradingDay, &candidateRaw, &authorityRaw, &diffRaw, &dayHash)
	if err != nil {
		return dualrun.DayRow{}, err
	}
	rec.Record.DualRunID = strings.TrimRight(dualRunID, " ")
	rec.Record.TradingDay = tradingDay.UTC().Format("2006-01-02")
	if err := json.Unmarshal([]byte(candidateRaw), &rec.Record.Candidate); err != nil {
		return dualrun.DayRow{}, fmt.Errorf("pgstore: decode candidate chain day: %w", err)
	}
	if err := json.Unmarshal([]byte(authorityRaw), &rec.Record.Authority); err != nil {
		return dualrun.DayRow{}, fmt.Errorf("pgstore: decode authority chain day: %w", err)
	}
	if err := json.Unmarshal([]byte(diffRaw), &rec.Record.Diff); err != nil {
		return dualrun.DayRow{}, fmt.Errorf("pgstore: decode diff conclusion: %w", err)
	}
	rec.Hash = strings.TrimRight(dayHash, " ")
	return rec, nil
}

// rowToDualRunSwitch 把一行扫成 AuthoritySwitch。
func rowToDualRunSwitch(row pgx.Row) (dualrun.AuthoritySwitch, error) {
	var (
		sw                                            dualrun.AuthoritySwitch
		switchID, fromDef, toDef, freezeID, dualRunID string
		diffHash, evidenceID, rollbackTo, switchHash  string
		decidedAt                                     time.Time
	)
	if err := row.Scan(
		&switchID, &fromDef, &toDef, &freezeID, &dualRunID,
		&sw.DiffRef, &diffHash, &evidenceID, &sw.Approver, &decidedAt,
		&rollbackTo, &sw.Reason, &switchHash,
	); err != nil {
		return dualrun.AuthoritySwitch{}, err
	}
	sw.SwitchID = strings.TrimRight(switchID, " ")
	sw.FromDefinitionHash = strings.TrimRight(fromDef, " ")
	sw.ToDefinitionHash = strings.TrimRight(toDef, " ")
	sw.FromFreezeID = strings.TrimRight(freezeID, " ")
	sw.DualRunID = strings.TrimRight(dualRunID, " ")
	sw.DiffHash = strings.TrimRight(diffHash, " ")
	sw.CandidateEvidenceID = strings.TrimRight(evidenceID, " ")
	sw.DecidedAt = decidedAt.UTC().Truncate(time.Second).Format(time.RFC3339)
	sw.RollbackTo = strings.TrimRight(rollbackTo, " ")
	sw.SwitchHash = strings.TrimRight(switchHash, " ")
	return sw, nil
}
