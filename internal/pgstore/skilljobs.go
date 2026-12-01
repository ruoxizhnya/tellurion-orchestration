package pgstore

// `run.skill_jobs` 的 PostgreSQL 实现（技能宿主执行，I-V40.P3）。
//
// 与 `queue.MemorySkills` 逐条同形：领取顺序（created_at → id）、租约判据
// （`lease_until <= now` 含等于）、attempts 语义（未超预算回 pending，超预算
// failed + `attempts_exhausted`）。两个实现行为不同就等于同一条行在两个仓
// 里能被领两次。
//
// `locked_params_raw` 以 TEXT 存放并原样回读：它是下发给 core 的字节，不经过
// JSONB 的规范化（见 docs/adr/0005-skill-host-execution.md）。

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"tellurion-orchestration/internal/queue"
)

// skillEnqueueLockKey 是技能提交路径的 advisory lock 键（"RUNS"）。
// 与 job 队列 / 父记录的键分开：三张表的并发提交互不阻塞。
const skillEnqueueLockKey = int64(0x5255_4E53)

// skillCols 是读写 SkillJob 的列名表。**两条 SQL 形状都从它派生**（裸列给 SELECT，
// 带 `j.` 前缀给 UPDATE ... FROM —— 那里的裸 `id` 是歧义的：外层表 j 与子查询 c
// 都有 id 列）。一张表两处写必然漂移，所以只写一份。
var skillCols = []string{
	"id", "idempotency_key", "skill_name", "skill_version", "locked_params_raw",
	"locked_params_hash", "request_canonical", "request_hash", "submitted_by", "status",
	"result_status", "failure_kind", "attempts", "max_attempts", "worker_id", "lease_until",
	"core_run_id", "error_code", "error_message", "created_at", "started_at", "completed_at",
	"trigger_kind", "priority",
}

// skillColumnsOf 生成 SELECT/RETURNING 列表；alias 非空时逐列加前缀。
// 顺序就是 rowToSkillJob 的 Scan 顺序。
func skillColumnsOf(alias string) string {
	if alias != "" && !strings.HasSuffix(alias, ".") {
		alias += "."
	}
	parts := make([]string, 0, len(skillCols))
	for _, c := range skillCols {
		parts = append(parts, alias+c)
	}
	return strings.Join(parts, ", ")
}

var (
	skillColumns        = skillColumnsOf("")
	skillColumnsAliased = skillColumnsOf("j")
)

// SkillJobs 是 queue.SkillJobStore 的 PG 实现。
//
// maxAtt 与 `Queue` 同源（装配项 `DefaultMaxAttempts`）：同一份部署配置下，
// 技能宿主与回测队列的重试预算必须一致，否则「为什么这条重试了三次那条一次都没」
// 只能去代码里找。
type SkillJobs struct {
	pool   *pgxpool.Pool
	maxAtt int
}

// 编译期断言：方法集少一个就是实现方全红。
var _ queue.SkillJobStore = (*SkillJobs)(nil)

// SkillJobs 返回 SkillJobStore 的 PG 实现。
func (s *Store) SkillJobs(opts Options) *SkillJobs {
	return &SkillJobs{pool: s.pool, maxAtt: queue.ResolveMaxAttempts(opts.DefaultMaxAttempts, 0)}
}

func rowToSkillJob(row pgx.Row) (*queue.SkillJob, error) {
	var (
		rec                                           queue.SkillJob
		idempotencyKey, lockedRaw, request, submitted sql.NullString
		resultStatus, failureKind, workerID           sql.NullString
		coreRunID, errorCode, errorMessage            sql.NullString
		leaseUntil, startedAt, completedAt            sql.NullTime
	)
	err := row.Scan(&rec.ID, &idempotencyKey, &rec.SkillName, &rec.SkillVersion, &lockedRaw,
		&rec.LockedParamsHash, &request, &rec.RequestHash, &submitted, &rec.Status, &resultStatus,
		&failureKind, &rec.Attempts, &rec.MaxAttempts, &workerID, &leaseUntil, &coreRunID,
		&errorCode, &errorMessage, &rec.CreatedAt, &startedAt, &completedAt, &rec.TriggerKind, &rec.Priority)
	if err != nil {
		return nil, err
	}
	rec.IdempotencyKey = idempotencyKey.String
	rec.LockedParams = []byte(lockedRaw.String)
	rec.RequestJSON = []byte(request.String)
	rec.SubmittedBy = submitted.String
	rec.ResultStatus = queue.ResultStatus(resultStatus.String)
	rec.FailureKind = failureKind.String
	rec.WorkerID = workerID.String
	rec.CoreRunID = coreRunID.String
	rec.ErrorCode = errorCode.String
	rec.ErrorMessage = errorMessage.String
	if leaseUntil.Valid {
		rec.LeaseUntil = leaseUntil.Time.UTC()
	}
	rec.CreatedAt = rec.CreatedAt.UTC()
	if startedAt.Valid {
		rec.StartedAt = startedAt.Time.UTC()
	}
	if completedAt.Valid {
		rec.CompletedAt = completedAt.Time.UTC()
	}
	return &rec, nil
}

// EnqueueSkill 见 queue.SkillJobStore 的契约注释。
//
// 「按幂等键查 → 插入」在 pg_advisory_xact_lock 里做：内存实现靠一把锁天然原子，
// PG 上两条语句之间没有锁，两个并发提交会各自查不到再各自插入（唯一索引会兜住
// 第二条，但报出来的是 23505 而不是 ErrIdempotencyConflict）。
func (s *SkillJobs) EnqueueSkill(ctx context.Context, in queue.SkillJobInput) (*queue.SkillJob, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if err := in.Validate(); err != nil {
		return nil, false, err
	}
	in = in.Normalize()
	canonical, requestHash, err := queue.CanonicalWithHash(in.Request)
	if err != nil {
		return nil, false, err
	}
	_, lockedHash, err := queue.CanonicalWithHash(in.LockedParams)
	if err != nil {
		return nil, false, err
	}
	key := strings.TrimSpace(in.IdempotencyKey)
	name := strings.TrimSpace(in.SkillName)
	version := strings.TrimSpace(in.SkillVersion)
	maxAttempts := queue.ResolveMaxAttempts(s.maxAtt, in.MaxAttempts)
	createdAt := timeNow()
	id := queue.NewRunID()

	var replayID string
	replay := false
	err = inTx(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, skillEnqueueLockKey); err != nil {
			return fmt.Errorf("pgstore: skill enqueue lock: %w", err)
		}
		var storedRequestHash, storedLockedHash, storedName, storedVersion, storedTrigger string
		var storedPriority int
		scanErr := tx.QueryRow(ctx, `
			SELECT id, request_hash, locked_params_hash, skill_name, skill_version,
			       trigger_kind, priority
			FROM run.skill_jobs WHERE idempotency_key = $1`, key).
			Scan(&replayID, &storedRequestHash, &storedLockedHash, &storedName, &storedVersion,
				&storedTrigger, &storedPriority)
		switch {
		case scanErr == nil:
			if strings.TrimSpace(storedRequestHash) != requestHash ||
				strings.TrimSpace(storedLockedHash) != lockedHash ||
				storedName != name || storedVersion != version ||
				storedTrigger != in.TriggerKind || storedPriority != in.Priority {
				return fmt.Errorf("%w: key %q reused with a different skill run", queue.ErrIdempotencyConflict, key)
			}
			replay = true
			return nil
		case errors.Is(scanErr, pgx.ErrNoRows):
			// 继续插入。
		default:
			return fmt.Errorf("pgstore: skill idempotency lookup: %w", scanErr)
		}

		// $7 两处都显式 ::text：不写的话 PG 按 jsonb 列定型，request_canonical 存进去的
		// 是 jsonb 的文本表示（多一个空格），hash 锚点当场失效（同 backtest_jobs）。
		_, err := tx.Exec(ctx, `
			INSERT INTO run.skill_jobs
				(id, idempotency_key, skill_name, skill_version, locked_params_raw, locked_params_hash,
				 request_json, request_canonical, request_hash, submitted_by, status,
				 attempts, max_attempts, created_at, trigger_kind, priority)
			VALUES
				($1, $2, $3, $4, $5, $6, CAST($7::text AS jsonb), $7::text, $8, $9, 'pending',
				 0, $10, $11, $12, $13)`,
			id, key, name, version, string(in.LockedParams), lockedHash,
			string(canonical), requestHash, strings.TrimSpace(in.SubmittedBy), maxAttempts, createdAt,
			in.TriggerKind, in.Priority)
		if isUniqueViolation(err) {
			return fmt.Errorf("%w: duplicate skill job id %q", queue.ErrInvalidInput, id)
		}
		if err != nil {
			return fmt.Errorf("pgstore: insert skill job: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, false, err
	}
	if replay {
		job, err := s.GetSkill(ctx, replayID)
		return job, false, err
	}
	job, err := s.GetSkill(ctx, id)
	if err != nil {
		return nil, true, err
	}
	return job, true, nil
}

// claimSkillSQL 原子领取一条 pending 行（顺序 priority DESC → created_at ASC → id ASC，
// 与内存实现同形）：调度触发的保留低优先级永远排在显式提交之后。
var claimSkillSQL = `
	UPDATE run.skill_jobs AS j
		SET status = 'running', worker_id = $1, lease_until = $2,
		    started_at = COALESCE(j.started_at, $3)
		FROM (
			SELECT id FROM run.skill_jobs
			WHERE status = 'pending'
			ORDER BY priority DESC, created_at ASC, id ASC
			LIMIT 1
			FOR UPDATE SKIP LOCKED
		) AS c
		WHERE j.id = c.id
		RETURNING ` + skillColumnsAliased

// ClaimSkill 见 queue.SkillJobStore 的契约注释。无活 → (nil, nil)。
func (s *SkillJobs) ClaimSkill(ctx context.Context, workerID string, lease time.Duration) (*queue.SkillJob, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(workerID) == "" || lease <= 0 {
		return nil, fmt.Errorf("%w: worker_id and positive lease are required", queue.ErrInvalidInput)
	}
	at := timeNow()
	row := s.pool.QueryRow(ctx, claimSkillSQL, workerID, at.Add(lease), at)
	job, err := rowToSkillJob(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("pgstore: claim skill job: %w", err)
	}
	return job, nil
}

// lockSkill 在事务里锁住一行并返回它（FOR UPDATE，不带 SKIP LOCKED：
// 终态写入必须串行，两个 owner 各写一份终态正是租约 fencing 要挡住的事）。
func lockSkill(ctx context.Context, tx pgx.Tx, id string) (*queue.SkillJob, error) {
	row := tx.QueryRow(ctx, `SELECT `+skillColumns+` FROM run.skill_jobs WHERE id = $1 FOR UPDATE`, id)
	job, err := rowToSkillJob(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("%w: %s", queue.ErrJobNotFound, id)
	}
	if err != nil {
		return nil, fmt.Errorf("pgstore: lock skill job: %w", err)
	}
	return job, nil
}

// checkSkillOwner 是「这条行现在能被这个 owner 改」的判据（与内存实现同口径）。
func checkSkillOwner(job *queue.SkillJob, workerID string, at time.Time) error {
	if job.Terminal() || job.Status != queue.RunRunning {
		return fmt.Errorf("%w: %s is %s", queue.ErrInvalidTransition, job.ID, job.Status)
	}
	if job.WorkerID != workerID || (!job.LeaseUntil.IsZero() && !at.Before(job.LeaseUntil)) {
		return fmt.Errorf("%w: %s is not held by %s", queue.ErrLeaseLost, job.ID, workerID)
	}
	return nil
}

// CompleteSkill 见 queue.SkillJobStore 的契约注释。
func (s *SkillJobs) CompleteSkill(ctx context.Context, id, workerID string, outcome queue.SkillOutcome) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := outcome.Validate(); err != nil {
		return err
	}
	return inTx(ctx, s.pool, func(tx pgx.Tx) error {
		job, err := lockSkill(ctx, tx, id)
		if err != nil {
			return err
		}
		if job.Status == queue.RunCompleted {
			if job.ResultStatus == outcome.ResultStatus && job.CoreRunID == strings.TrimSpace(outcome.CoreRunID) {
				return nil
			}
			return fmt.Errorf("%w: %s already completed with a different payload", queue.ErrInvalidTransition, id)
		}
		at := timeNow()
		if err := checkSkillOwner(job, workerID, at); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `
			UPDATE run.skill_jobs
			SET status = 'completed', result_status = $2, core_run_id = $3,
			    failure_kind = NULL, error_code = NULL, error_message = NULL,
			    completed_at = $4, lease_until = NULL
			WHERE id = $1`, id, string(outcome.ResultStatus), strings.TrimSpace(outcome.CoreRunID), at)
		return err
	})
}

// RetrySkill 见 queue.SkillJobStore 的契约注释。
func (s *SkillJobs) RetrySkill(ctx context.Context, id, workerID, code, message string) (*queue.SkillJob, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(code) == "" {
		return nil, fmt.Errorf("%w: error_code is required for a failed attempt", queue.ErrInvalidInput)
	}
	var updated *queue.SkillJob
	err := inTx(ctx, s.pool, func(tx pgx.Tx) error {
		job, err := lockSkill(ctx, tx, id)
		if err != nil {
			return err
		}
		at := timeNow()
		if err := checkSkillOwner(job, workerID, at); err != nil {
			return err
		}
		attempts := job.Attempts + 1
		row := tx.QueryRow(ctx, `
			UPDATE run.skill_jobs
			SET attempts = $2,
			    status = CASE WHEN $2 >= max_attempts THEN 'failed' ELSE 'pending' END,
			    failure_kind = CASE WHEN $2 >= max_attempts THEN $3 ELSE failure_kind END,
			    error_code = $4, error_message = $5,
			    lease_until = NULL,
			    completed_at = CASE WHEN $2 >= max_attempts THEN $6 ELSE completed_at END
			WHERE id = $1
			RETURNING `+skillColumns,
			id, attempts, queue.SkillFailureAttemptsExhausted, code, nullableText(message), at)
		updated, err = rowToSkillJob(row)
		return err
	})
	if err != nil {
		return nil, err
	}
	return updated, nil
}

// FailSkill 见 queue.SkillJobStore 的契约注释。
func (s *SkillJobs) FailSkill(ctx context.Context, id, workerID, code, message string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if strings.TrimSpace(code) == "" {
		return fmt.Errorf("%w: error_code is required for a failed job", queue.ErrInvalidInput)
	}
	return inTx(ctx, s.pool, func(tx pgx.Tx) error {
		job, err := lockSkill(ctx, tx, id)
		if err != nil {
			return err
		}
		at := timeNow()
		if err := checkSkillOwner(job, workerID, at); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `
			UPDATE run.skill_jobs
			SET status = 'failed', failure_kind = $2, error_code = $3, error_message = $4,
			    completed_at = $5, lease_until = NULL
			WHERE id = $1`, id, queue.SkillFailureNonRetryable, code, nullableText(message), at)
		return err
	})
}

// GetSkill 见 queue.SkillJobStore 的契约注释。未知 id → ErrJobNotFound。
func (s *SkillJobs) GetSkill(ctx context.Context, id string) (*queue.SkillJob, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	row := s.pool.QueryRow(ctx, `SELECT `+skillColumns+` FROM run.skill_jobs WHERE id = $1`, id)
	job, err := rowToSkillJob(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("%w: %s", queue.ErrJobNotFound, id)
	}
	if err != nil {
		return nil, fmt.Errorf("pgstore: get skill job: %w", err)
	}
	return job, nil
}

// reapSkillsSQL 与 reapSQL 同形：租约已到期（含等于）的 running 行 attempts+1；
// 超预算 → failed + attempts_exhausted。
const reapSkillsSQL = `
	WITH c AS (
		SELECT id, attempts, max_attempts FROM run.skill_jobs
		WHERE status = 'running' AND lease_until IS NOT NULL AND lease_until <= $1
		FOR UPDATE SKIP LOCKED
	)
	UPDATE run.skill_jobs AS j
		SET attempts = c.attempts + 1,
		    lease_until = NULL,
		    status = CASE WHEN c.attempts + 1 >= c.max_attempts THEN 'failed' ELSE 'pending' END,
		    failure_kind = CASE WHEN c.attempts + 1 >= c.max_attempts THEN $2 ELSE j.failure_kind END,
		    completed_at = CASE WHEN c.attempts + 1 >= c.max_attempts THEN $1 ELSE j.completed_at END
		FROM c
		WHERE j.id = c.id`

// ReapExpiredSkills 见 queue.SkillJobStore 的契约注释。
func (s *SkillJobs) ReapExpiredSkills(ctx context.Context, now time.Time) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	at := now
	if at.IsZero() {
		at = timeNow()
	}
	tag, err := s.pool.Exec(ctx, reapSkillsSQL, at.UTC(), queue.SkillFailureAttemptsExhausted)
	if err != nil {
		return 0, fmt.Errorf("pgstore: reap skill jobs: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

// QueueDepth 见 queue.SkillJobStore 的契约注释（pending 按触发车道分开算）。
func (s *SkillJobs) QueueDepth(ctx context.Context) (queue.SkillQueueDepth, error) {
	if err := ctx.Err(); err != nil {
		return queue.SkillQueueDepth{}, err
	}
	rows, err := s.pool.Query(ctx, `
		SELECT trigger_kind, count(*)
		FROM run.skill_jobs
		WHERE status = 'pending'
		GROUP BY trigger_kind`)
	if err != nil {
		return queue.SkillQueueDepth{}, fmt.Errorf("pgstore: skill queue depth: %w", err)
	}
	defer rows.Close()
	var out queue.SkillQueueDepth
	for rows.Next() {
		var kind string
		var n int
		if err := rows.Scan(&kind, &n); err != nil {
			return queue.SkillQueueDepth{}, fmt.Errorf("pgstore: skill queue depth: %w", err)
		}
		if kind == queue.SkillTriggerSchedule {
			out.Scheduled += n
		} else {
			out.Explicit += n
		}
	}
	if err := rows.Err(); err != nil {
		return queue.SkillQueueDepth{}, fmt.Errorf("pgstore: skill queue depth: %w", err)
	}
	return out, nil
}
