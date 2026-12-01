package pgstore

// `run.run_evidence` 的 PostgreSQL 实现（ORCH-V2-P1A / P1C）。
//
// 与 queue.MemoryEvidence 同口径：只追加、出库深拷贝、未知 run → ErrJobNotFound
// （这里由外键兜底，内存实现显式查一次）。
//
// 两个「不做」：
//   - 不做 ON CONFLICT：证据是审计流水，同参数重放两次就是两条证据，压成一条等于
//     把第二次调度从台账里抹掉；
//   - 不回读 `payload_json`：身份只认 `payload_canonical`（TEXT 字节锚点），与
//     `backtest_jobs.request_canonical` 同一条纪律（JSONB 会规范化数字文本）。

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"tellurion-orchestration/internal/queue"
)

// evidenceColumns 是读写 EvidenceRecord 的列清单（顺序 = rowToEvidence 的 Scan 顺序）。
const evidenceColumns = `evidence_id, kind, run_id, parent_run_id, subject_kind, subject_id,
	payload_canonical, payload_hash, response_text, response_hash, created_at`

const saveEvidenceSQL = `
	INSERT INTO run.run_evidence
		(evidence_id, kind, run_id, parent_run_id, subject_kind, subject_id,
		 payload_json, payload_canonical, payload_hash, response_text, response_hash, created_at)
	VALUES
		($1, $2, $3, $4, $5, $6, CAST($7::text AS jsonb), $7, $8, $9, $10, $11)
	RETURNING ` + evidenceColumns

// Evidence 是 queue.EvidenceStore 的 PG 实现。
type Evidence struct{ pool *pgxpool.Pool }

// 编译期断言：方法集少一个就是实现方全红。
var _ queue.EvidenceStore = (*Evidence)(nil)

// Evidence 返回 EvidenceStore 的 PG 实现。
func (s *Store) Evidence() *Evidence { return &Evidence{pool: s.pool} }

func rowToEvidence(row pgx.Row) (*queue.EvidenceRecord, error) {
	var (
		rec                          queue.EvidenceRecord
		kind                         string
		runID, parentRunID, response sql.NullString
		subjectKind, subjectID       sql.NullString
		payload                      string
		responseHash                 sql.NullString
		createdAt                    sql.NullTime
	)
	err := row.Scan(&rec.EvidenceID, &kind, &runID, &parentRunID, &subjectKind, &subjectID,
		&payload, &rec.PayloadHash, &response, &responseHash, &createdAt)
	if err != nil {
		return nil, fmt.Errorf("pgstore: scan run evidence: %w", err)
	}
	rec.Kind = queue.EvidenceKind(kind)
	rec.RunID = runID.String
	rec.ParentRunID = parentRunID.String
	rec.SubjectKind = subjectKind.String
	rec.SubjectID = subjectID.String
	rec.Payload = []byte(payload)
	rec.ResponseHash = responseHash.String
	if response.Valid {
		rec.Response = []byte(response.String)
	}
	if createdAt.Valid {
		rec.CreatedAt = createdAt.Time.UTC()
	}
	return &rec, nil
}

// SaveEvidence 见 queue.EvidenceStore 的契约注释。
func (e *Evidence) SaveEvidence(ctx context.Context, rec *queue.EvidenceRecord) (*queue.EvidenceRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if rec == nil {
		return nil, fmt.Errorf("%w: nil evidence record", queue.ErrInvalidInput)
	}
	in := rec.Clone()
	if in.EvidenceID == "" {
		in.EvidenceID = queue.NewRunID()
	}
	createdAt := in.CreatedAt
	if createdAt.IsZero() {
		createdAt = timeNow()
	} else {
		createdAt = createdAt.UTC()
	}
	if err := queue.PrepareEvidence(&in); err != nil {
		return nil, err
	}

	row := e.pool.QueryRow(ctx, saveEvidenceSQL,
		in.EvidenceID, string(in.Kind), nullableText(in.RunID), nullableText(in.ParentRunID),
		nullableText(in.SubjectKind), nullableText(in.SubjectID),
		string(in.Payload), in.PayloadHash,
		nullableText(string(in.Response)), nullableText(in.ResponseHash), createdAt)
	saved, err := rowToEvidence(row)
	if err != nil {
		if isForeignKeyViolation(err) {
			// 与内存实现同一条报错：证据不能指向不存在的 run。
			return nil, fmt.Errorf("%w: %s", queue.ErrJobNotFound, in.RunID)
		}
		if isUniqueViolation(err) {
			return nil, fmt.Errorf("%w: duplicate evidence id %q", queue.ErrInvalidInput, in.EvidenceID)
		}
		return nil, err
	}
	return saved, nil
}

// ListEvidence 见 queue.EvidenceStore 的契约注释。
func (e *Evidence) ListEvidence(ctx context.Context, runID string) ([]*queue.EvidenceRecord, error) {
	return e.listEvidence(ctx, `run_id = $1`, runID)
}

// ListEvidenceBySubject 见 queue.EvidenceStore 的契约注释。
//
// 与 ListEvidence 走同一张表：主体是 run 时两处结果一致（回填后
// `subject_id == run_id`），主体是 skill_job 时只有这里查得到。
func (e *Evidence) ListEvidenceBySubject(ctx context.Context, subjectKind, subjectID string) ([]*queue.EvidenceRecord, error) {
	return e.listEvidence(ctx, `subject_kind = $1 AND subject_id = $2`, subjectKind, subjectID)
}

func (e *Evidence) listEvidence(ctx context.Context, where string, args ...any) ([]*queue.EvidenceRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rows, err := e.pool.Query(ctx, `SELECT `+evidenceColumns+`
		FROM run.run_evidence WHERE `+where+`
		ORDER BY created_at ASC, evidence_id ASC`, args...)
	if err != nil {
		return nil, fmt.Errorf("pgstore: list run evidence: %w", err)
	}
	defer rows.Close()
	out := make([]*queue.EvidenceRecord, 0, 4)
	for rows.Next() {
		rec, err := rowToEvidence(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("pgstore: list run evidence: %w", err)
	}
	return out, nil
}

// attemptColumns 是读写 EvidenceAttempt 的列清单（顺序 = rowToAttempt 的 Scan 顺序）。
const attemptColumns = `attempt_id, kind, run_id, status, error_code, upstream_status,
	upstream_code, payload_canonical, payload_hash, created_at`

const saveAttemptSQL = `
	INSERT INTO run.evidence_attempts
		(attempt_id, kind, run_id, status, error_code, upstream_status, upstream_code,
		 payload_json, payload_canonical, payload_hash, created_at)
	VALUES
		($1, $2, $3, $4, $5, $6, $7, CAST($8::text AS jsonb), $8, $9, $10)
	RETURNING ` + attemptColumns

func rowToAttempt(row pgx.Row) (*queue.EvidenceAttempt, error) {
	var (
		rec                       queue.EvidenceAttempt
		kind, status              string
		upstreamStatus            sql.NullInt32
		upstreamCode, payloadHash sql.NullString
		payload                   string
		createdAt                 sql.NullTime
	)
	err := row.Scan(&rec.AttemptID, &kind, &rec.RunID, &status, &rec.ErrorCode,
		&upstreamStatus, &upstreamCode, &payload, &payloadHash, &createdAt)
	if err != nil {
		return nil, fmt.Errorf("pgstore: scan run evidence attempt: %w", err)
	}
	rec.Kind = queue.EvidenceKind(kind)
	rec.Status = queue.EvidenceAttemptStatus(status)
	rec.UpstreamStatus = int(upstreamStatus.Int32)
	rec.UpstreamCode = upstreamCode.String
	rec.Payload = []byte(payload)
	rec.PayloadHash = payloadHash.String
	if createdAt.Valid {
		rec.CreatedAt = createdAt.Time.UTC()
	}
	return &rec, nil
}

// SaveAttempt 见 queue.EvidenceStore 的契约注释（只追加的失败尝试）。
func (e *Evidence) SaveAttempt(ctx context.Context, rec *queue.EvidenceAttempt) (*queue.EvidenceAttempt, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if rec == nil {
		return nil, fmt.Errorf("%w: nil evidence attempt", queue.ErrInvalidInput)
	}
	in := rec.Clone()
	if in.AttemptID == "" {
		in.AttemptID = queue.NewRunID()
	}
	createdAt := in.CreatedAt
	if createdAt.IsZero() {
		createdAt = timeNow()
	} else {
		createdAt = createdAt.UTC()
	}
	if err := queue.PrepareEvidenceAttempt(&in); err != nil {
		return nil, err
	}

	row := e.pool.QueryRow(ctx, saveAttemptSQL,
		in.AttemptID, string(in.Kind), in.RunID, string(in.Status), in.ErrorCode,
		nullableInt(in.UpstreamStatus), nullableText(in.UpstreamCode),
		string(in.Payload), in.PayloadHash, createdAt)
	saved, err := rowToAttempt(row)
	if err != nil {
		if isForeignKeyViolation(err) {
			return nil, fmt.Errorf("%w: %s", queue.ErrJobNotFound, in.RunID)
		}
		if isUniqueViolation(err) {
			return nil, fmt.Errorf("%w: duplicate evidence attempt id %q", queue.ErrInvalidInput, in.AttemptID)
		}
		return nil, err
	}
	return saved, nil
}

// ListAttempts 见 queue.EvidenceStore 的契约注释。
func (e *Evidence) ListAttempts(ctx context.Context, runID string) ([]*queue.EvidenceAttempt, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rows, err := e.pool.Query(ctx, `SELECT `+attemptColumns+`
		FROM run.evidence_attempts WHERE run_id = $1
		ORDER BY created_at ASC, attempt_id ASC`, runID)
	if err != nil {
		return nil, fmt.Errorf("pgstore: list run evidence attempts: %w", err)
	}
	defer rows.Close()
	out := make([]*queue.EvidenceAttempt, 0, 4)
	for rows.Next() {
		rec, err := rowToAttempt(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("pgstore: list run evidence attempts: %w", err)
	}
	return out, nil
}
