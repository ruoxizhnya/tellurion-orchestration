// Package pgstore 的 M0-01 腿：`run.research_*` 主账的 PostgreSQL 实现。
//
// 与 `research.MemoryStore` 逐条同形（只插不改、attempt 只追加、幂等键唯一），
// 差异只在多进程原子性：唯一索引 + 事务里先查后插。
//
// 读侧 `content_hash` 是 CHAR(64)（定长补空格），一律 TrimSpace 后比较 —— 与既有
// `plan_hash` 的读法同一条先例。

package pgstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	ctr "github.com/ruoxizhnya/tellurion-contracts/research"

	"tellurion-orchestration/internal/research"
)

// Research 是 research.Store 的 PG 实现。
type Research struct {
	store *Store
}

// Research 返回协议主账的 PG 实现。
func (s *Store) Research() *Research { return &Research{store: s} }

// 编译期断言：方法集少一个就是实现方全红。
var (
	_ research.Store            = (*Research)(nil)
	_ research.CoordinateLookup = (*Research)(nil)
)

// SaveSpec 见 research.Store 的契约注释。
func (r *Research) SaveSpec(ctx context.Context, rec research.StoredSpec) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	created := false
	err := inTx(ctx, r.store.pool, func(tx pgx.Tx) error {
		var existingHash string
		scanErr := tx.QueryRow(ctx, `
			SELECT content_hash FROM run.research_specs
			WHERE research_id = $1 AND version = $2`, rec.ResearchID, rec.Version).Scan(&existingHash)
		switch {
		case scanErr == nil:
			if strings.TrimSpace(existingHash) == rec.ContentHash {
				return nil
			}
			return fmt.Errorf("%w: %s %s registered with %s, got %s",
				research.ErrConflict, rec.ResearchID, rec.Version,
				strings.TrimSpace(existingHash), rec.ContentHash)
		case errors.Is(scanErr, pgx.ErrNoRows):
		default:
			return fmt.Errorf("pgstore: research spec lookup: %w", scanErr)
		}
		var otherIdentity string
		scanErr = tx.QueryRow(ctx, `
			SELECT research_id || '/' || version FROM run.research_specs
			WHERE content_hash = $1`, rec.ContentHash).Scan(&otherIdentity)
		if scanErr == nil {
			return fmt.Errorf("%w: content_hash %s already belongs to %s",
				research.ErrConflict, rec.ContentHash, otherIdentity)
		}
		if !errors.Is(scanErr, pgx.ErrNoRows) {
			return fmt.Errorf("pgstore: research spec hash lookup: %w", scanErr)
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO run.research_specs (research_id, version, content_hash, canonical, owner, created_at)
			VALUES ($1, $2, $3, $4, $5, $6)`,
			rec.ResearchID, rec.Version, rec.ContentHash, rec.Canonical, rec.Spec.Owner, rec.CreatedAt); err != nil {
			return fmt.Errorf("pgstore: insert research spec: %w", err)
		}
		created = true
		return nil
	})
	return created, err
}

// GetSpec 见 research.Store 的契约注释。
func (r *Research) GetSpec(ctx context.Context, researchID, version string) (*research.StoredSpec, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var (
		rec              research.StoredSpec
		canonical, owner string
		createdAt        time.Time
	)
	row := r.store.pool.QueryRow(ctx, `
		SELECT research_id, version, content_hash, canonical, owner, created_at
		FROM run.research_specs WHERE research_id = $1 AND version = $2`, researchID, version)
	if err := row.Scan(&rec.ResearchID, &rec.Version, &rec.ContentHash, &canonical, &owner, &createdAt); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("%w: research spec %s/%s", research.ErrNotFound, researchID, version)
		}
		return nil, fmt.Errorf("pgstore: get research spec: %w", err)
	}
	rec.ContentHash = strings.TrimSpace(rec.ContentHash)
	rec.Canonical = canonical
	rec.CreatedAt = createdAt.UTC()
	// canonical 是同一 wire 形状的字节（不是第二种表示）：直接解码回结构体，
	// 再补回不进 hash 的派生字段（content_hash 与服务端时间戳）。
	if err := json.Unmarshal([]byte(canonical), &rec.Spec); err != nil {
		return nil, fmt.Errorf("pgstore: decode research spec canonical: %w", err)
	}
	rec.Spec.ResearchID = rec.ResearchID
	rec.Spec.Version = rec.Version
	rec.Spec.ContentHash = rec.ContentHash
	rec.Spec.Owner = owner
	return &rec, nil
}

// SaveProtocol 见 research.Store 的契约注释。
func (r *Research) SaveProtocol(ctx context.Context, rec research.StoredProtocol) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	created := false
	err := inTx(ctx, r.store.pool, func(tx pgx.Tx) error {
		var existingHash string
		scanErr := tx.QueryRow(ctx, `
			SELECT content_hash FROM run.research_protocols
			WHERE protocol_id = $1 AND version = $2`, rec.ProtocolID, rec.Version).Scan(&existingHash)
		switch {
		case scanErr == nil:
			if strings.TrimSpace(existingHash) == rec.ContentHash {
				return nil
			}
			return fmt.Errorf("%w: %s %s registered with %s, got %s",
				research.ErrConflict, rec.ProtocolID, rec.Version,
				strings.TrimSpace(existingHash), rec.ContentHash)
		case errors.Is(scanErr, pgx.ErrNoRows):
		default:
			return fmt.Errorf("pgstore: research protocol lookup: %w", scanErr)
		}
		var otherIdentity string
		scanErr = tx.QueryRow(ctx, `
			SELECT protocol_id || '/' || version FROM run.research_protocols
			WHERE content_hash = $1`, rec.ContentHash).Scan(&otherIdentity)
		if scanErr == nil {
			return fmt.Errorf("%w: content_hash %s already belongs to %s",
				research.ErrConflict, rec.ContentHash, otherIdentity)
		}
		if !errors.Is(scanErr, pgx.ErrNoRows) {
			return fmt.Errorf("pgstore: research protocol hash lookup: %w", scanErr)
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO run.research_protocols
				(protocol_id, version, content_hash, canonical, registration_mode,
				 evidence_eligibility, frozen_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7)`,
			rec.ProtocolID, rec.Version, rec.ContentHash, rec.Canonical,
			rec.Protocol.RegistrationMode, rec.Protocol.EvidenceEligibility, rec.FrozenAt); err != nil {
			return fmt.Errorf("pgstore: insert research protocol: %w", err)
		}
		created = true
		return nil
	})
	return created, err
}

// GetProtocol 见 research.Store 的契约注释。
func (r *Research) GetProtocol(ctx context.Context, protocolID, version string) (*research.StoredProtocol, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var (
		rec        research.StoredProtocol
		canonical  string
		mode, elig string
		frozenAt   time.Time
	)
	row := r.store.pool.QueryRow(ctx, `
		SELECT protocol_id, version, content_hash, canonical, registration_mode,
		       evidence_eligibility, frozen_at
		FROM run.research_protocols WHERE protocol_id = $1 AND version = $2`, protocolID, version)
	if err := row.Scan(&rec.ProtocolID, &rec.Version, &rec.ContentHash, &canonical, &mode,
		&elig, &frozenAt); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("%w: research protocol %s/%s", research.ErrNotFound, protocolID, version)
		}
		return nil, fmt.Errorf("pgstore: get research protocol: %w", err)
	}
	rec.ContentHash = strings.TrimSpace(rec.ContentHash)
	rec.Canonical = canonical
	rec.FrozenAt = frozenAt.UTC()
	// 同 GetSpec：canonical 是本仓自己的 wire 形状，可直接解码；再补回派生字段。
	if err := json.Unmarshal([]byte(canonical), &rec.Protocol); err != nil {
		return nil, fmt.Errorf("pgstore: decode research protocol canonical: %w", err)
	}
	rec.Protocol.ProtocolID = rec.ProtocolID
	rec.Protocol.Version = rec.Version
	rec.Protocol.ContentHash = rec.ContentHash
	rec.Protocol.RegistrationMode = ctr.RegistrationMode(mode)
	rec.Protocol.EvidenceEligibility = ctr.EvidenceEligibility(elig)
	rec.Protocol.FrozenAt = formatStampOf(rec.FrozenAt)
	return &rec, nil
}

func scanTrial(row pgx.Row) (research.Trial, error) {
	var (
		t               research.Trial
		parentJobID     sql.NullString
		runID, agentID  sql.NullString
		definitionHash  sql.NullString
		reason, idemKey sql.NullString
		createdAt       time.Time
	)
	err := row.Scan(&t.ProtocolHash, &t.ProtocolID, &t.ProtocolVersion, &t.TrialID, &t.Attempt,
		&parentJobID, &runID, &agentID, &definitionHash, &t.Status, &reason, &idemKey, &createdAt)
	if err != nil {
		return t, err
	}
	t.ProtocolHash = strings.TrimSpace(t.ProtocolHash)
	t.ParentJobID = parentJobID.String
	t.RunID = runID.String
	t.AgentRunID = agentID.String
	t.DefinitionHash = strings.TrimSpace(definitionHash.String)
	t.Reason = reason.String
	t.IdempotencyKey = idemKey.String
	t.CreatedAt = createdAt.UTC()
	return t, nil
}

const trialColumns = `protocol_hash, protocol_id, protocol_version, trial_id, attempt,
	parent_job_id, run_id, agent_run_id, definition_hash, status, reason, idempotency_key, created_at`

// AppendTrial 见 research.Store 的契约注释。
func (r *Research) AppendTrial(ctx context.Context, t research.Trial) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if strings.TrimSpace(t.TrialID) == "" || t.Attempt <= 0 {
		return false, fmt.Errorf("%w: trial_id and positive attempt are required", research.ErrInvalidInput)
	}
	created := false
	err := inTx(ctx, r.store.pool, func(tx pgx.Tx) error {
		if key := strings.TrimSpace(t.IdempotencyKey); key != "" {
			var (
				storedTrial   string
				storedAttempt int
				storedParent  sql.NullString
				storedRun     sql.NullString
				storedHash    sql.NullString
				storedStatus  string
				storedReason  sql.NullString
			)
			scanErr := tx.QueryRow(ctx, `
				SELECT trial_id, attempt, parent_job_id, run_id, definition_hash, status, reason
				FROM run.research_trials
				WHERE idempotency_key = $1`, key).
				Scan(&storedTrial, &storedAttempt, &storedParent, &storedRun, &storedHash, &storedStatus, &storedReason)
			switch {
			case scanErr == nil:
				if storedTrial != t.TrialID || storedAttempt != t.Attempt {
					return fmt.Errorf("%w: idempotency key %q already used by %s#%d",
						research.ErrConflict, key, storedTrial, storedAttempt)
				}
				// 同键同 attempt 但载荷不同 ⇒ 冲突（幂等不等于允许覆盖）。
				if storedParent.String != t.ParentJobID || storedRun.String != t.RunID ||
					strings.TrimSpace(storedHash.String) != strings.TrimSpace(t.DefinitionHash) ||
					storedStatus != t.Status || storedReason.String != t.Reason {
					return fmt.Errorf("%w: idempotency key %q replayed with a different payload", research.ErrConflict, key)
				}
				return nil
			case errors.Is(scanErr, pgx.ErrNoRows):
			default:
				return fmt.Errorf("pgstore: research trial key lookup: %w", scanErr)
			}
		}
		// T6：同一 (protocol_hash, trial_id) 已有非 NULL definition_hash 时，新 attempt
		// 必须相等；不同定义 = 换了实验。legacy NULL 不约束（也不被回填）。
		if bound := strings.TrimSpace(t.DefinitionHash); bound != "" {
			var stored string
			scanErr := tx.QueryRow(ctx, `
				SELECT definition_hash FROM run.research_trials
				WHERE protocol_hash = $1 AND trial_id = $2 AND definition_hash IS NOT NULL
				LIMIT 1`, t.ProtocolHash, t.TrialID).Scan(&stored)
			switch {
			case scanErr == nil:
				if strings.TrimSpace(stored) != bound {
					return fmt.Errorf("%w: trial %s is bound to %s, attempt carries %s",
						research.ErrStrategyDefinitionMismatch, t.TrialID, strings.TrimSpace(stored), bound)
				}
			case errors.Is(scanErr, pgx.ErrNoRows):
			default:
				return fmt.Errorf("pgstore: research trial definition lookup: %w", scanErr)
			}
		}
		var (
			storedParent sql.NullString
			storedRun    sql.NullString
			storedHash   sql.NullString
			storedReason sql.NullString
			storedStatus string
		)
		scanErr := tx.QueryRow(ctx, `
			SELECT parent_job_id, run_id, definition_hash, status, reason FROM run.research_trials
			WHERE protocol_hash = $1 AND trial_id = $2 AND attempt = $3`,
			t.ProtocolHash, t.TrialID, t.Attempt).Scan(&storedParent, &storedRun, &storedHash, &storedStatus, &storedReason)
		switch {
		case scanErr == nil:
			if storedParent.String != t.ParentJobID || storedRun.String != t.RunID ||
				strings.TrimSpace(storedHash.String) != strings.TrimSpace(t.DefinitionHash) ||
				storedStatus != t.Status || storedReason.String != t.Reason {
				return fmt.Errorf("%w: attempt %s#%d already recorded with different payload",
					research.ErrConflict, t.TrialID, t.Attempt)
			}
			return nil
		case errors.Is(scanErr, pgx.ErrNoRows):
		default:
			return fmt.Errorf("pgstore: research trial lookup: %w", scanErr)
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO run.research_trials
				(protocol_hash, protocol_id, protocol_version, trial_id, attempt,
				 parent_job_id, run_id, agent_run_id, definition_hash, status, reason, idempotency_key, created_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)`,
			t.ProtocolHash, t.ProtocolID, t.ProtocolVersion, t.TrialID, t.Attempt,
			nullableText(t.ParentJobID), nullableText(t.RunID), nullableText(t.AgentRunID),
			nullableText(t.DefinitionHash),
			t.Status, nullableText(t.Reason), nullableText(t.IdempotencyKey), t.CreatedAt); err != nil {
			return fmt.Errorf("pgstore: insert research trial: %w", err)
		}
		created = true
		return nil
	})
	return created, err
}

// FindByReplayKey 见 research.Store 的契约注释。
func (r *Research) FindByReplayKey(ctx context.Context, key string) (*research.Trial, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	row := r.store.pool.QueryRow(ctx, `SELECT `+trialColumns+` FROM run.research_trials WHERE idempotency_key = $1`, key)
	t, err := scanTrial(row)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("pgstore: find research trial by key: %w", err)
	}
	return &t, nil
}

// ListTrials 见 research.Store 的契约注释。
func (r *Research) ListTrials(ctx context.Context, protocolHash string) ([]research.Trial, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rows, err := r.store.pool.Query(ctx, `
		SELECT `+trialColumns+` FROM run.research_trials
		WHERE protocol_hash = $1
		ORDER BY created_at ASC, trial_id ASC, attempt ASC`, protocolHash)
	if err != nil {
		return nil, fmt.Errorf("pgstore: list research trials: %w", err)
	}
	return collectTrials(rows)
}

// GetTrial 见 research.Store 的契约注释。
func (r *Research) GetTrial(ctx context.Context, trialID string) ([]research.Trial, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rows, err := r.store.pool.Query(ctx, `
		SELECT `+trialColumns+` FROM run.research_trials
		WHERE trial_id = $1 ORDER BY attempt ASC`, trialID)
	if err != nil {
		return nil, fmt.Errorf("pgstore: get research trial: %w", err)
	}
	out, err := collectTrials(rows)
	if err != nil {
		return nil, err
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%w: trial %s", research.ErrNotFound, trialID)
	}
	return out, nil
}

func collectTrials(rows pgx.Rows) ([]research.Trial, error) {
	defer rows.Close()
	out := make([]research.Trial, 0, 4)
	for rows.Next() {
		t, err := scanTrial(rows)
		if err != nil {
			return nil, fmt.Errorf("pgstore: scan research trial: %w", err)
		}
		out = append(out, t)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("pgstore: read research trials: %w", err)
	}
	return out, nil
}

// CountAttempts 见 research.Store 的契约注释（attempt 总行数 = 预算口径）。
func (r *Research) CountAttempts(ctx context.Context, protocolHash string) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	var n int
	if err := r.store.pool.QueryRow(ctx, `
		SELECT count(*) FROM run.research_trials WHERE protocol_hash = $1`,
		protocolHash).Scan(&n); err != nil {
		return 0, fmt.Errorf("pgstore: count research attempts: %w", err)
	}
	return n, nil
}

// formatStampOf 把服务端时间格式化成协议要求的 RFC3339 UTC 秒级 `Z`。
func formatStampOf(t time.Time) string {
	return t.UTC().Truncate(time.Second).Format("2006-01-02T15:04:05Z")
}

// TrialsByCoordinates 见 research.CoordinateLookup（可选能力，不在 Store 接口上）。
//
// 旧读面用它判断「这条 run / 父作业是不是研究注册产生的」。两条坐标轴各一次
// `ANY` 匹配；空切片按「没有坐标」处理（`= ANY('{}')` 恒假），不做全表扫。
func (r *Research) TrialsByCoordinates(ctx context.Context, runIDs, parentJobIDs []string) ([]research.Trial, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if runIDs == nil {
		runIDs = []string{}
	}
	if parentJobIDs == nil {
		parentJobIDs = []string{}
	}
	rows, err := r.store.pool.Query(ctx, `
		SELECT `+trialColumns+` FROM run.research_trials
		WHERE (run_id IS NOT NULL AND run_id = ANY($1))
		   OR (parent_job_id IS NOT NULL AND parent_job_id = ANY($2))
		ORDER BY created_at ASC, trial_id ASC, attempt ASC`, runIDs, parentJobIDs)
	if err != nil {
		return nil, fmt.Errorf("pgstore: find research trials by coordinates: %w", err)
	}
	return collectTrials(rows)
}
