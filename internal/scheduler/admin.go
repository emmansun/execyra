package scheduler

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/emmansun/execyra/internal/events"
	"github.com/emmansun/execyra/internal/store"
	"github.com/emmansun/execyra/internal/task"
)

const (
	// MaxAdminListLimit is the upper bound of the management list endpoints.
	MaxAdminListLimit = 200
	// DefaultAdminListLimit is the default page size of GET /v1/tasks.
	DefaultAdminListLimit = 50
	// DefaultAdminEventListLimit is the default page size of
	// GET /v1/tasks/{id}/events.
	DefaultAdminEventListLimit = 100

	maxInstructionBytes         = 65536
	maxIdempotentCreateAttempts = 4
)

// AdminService implements the management-plane service logic behind /v1/*
// (design D11/D16, tasks 6.3/6.4/6.5). Responses never include the Task
// instruction body.
type AdminService struct {
	DB                   store.Beginner
	Retry                TxRetryOptions
	IdempotencyRetention time.Duration
}

// TaskSnapshot is the management-plane Task view. Nullable fields are always
// serialized (as null) so clients can distinguish absent state from an empty
// value. The instruction body is intentionally absent.
type TaskSnapshot struct {
	ID                uuid.UUID              `json:"id"`
	Status            task.Status            `json:"status"`
	Version           int64                  `json:"version"`
	Provider          string                 `json:"provider"`
	RepoURL           string                 `json:"repo_url"`
	Ref               string                 `json:"ref"`
	Priority          int32                  `json:"priority"`
	MaxAttempts       int32                  `json:"max_attempts"`
	InstructionSHA256 string                 `json:"instruction_sha256"`
	NextRunAt         time.Time              `json:"next_run_at"`
	CurrentAttempt    *AttemptSnapshot       `json:"current_attempt"`
	LatestAttempt     *LatestAttemptSnapshot `json:"latest_attempt"`
	Lease             *LeaseSnapshot         `json:"lease"`
	CancelRequestedAt *time.Time             `json:"cancel_requested_at"`
	ErrorCode         *string                `json:"error_code"`
	CreatedAt         time.Time              `json:"created_at"`
	UpdatedAt         time.Time              `json:"updated_at"`
}

// AttemptSnapshot describes the Task's current attempt (non-null only while
// the Task is leased, running or cancelling).
type AttemptSnapshot struct {
	ID                     uuid.UUID          `json:"id"`
	AttemptNo              int32              `json:"attempt_no"`
	Status                 task.AttemptStatus `json:"status"`
	Epoch                  int64              `json:"epoch"`
	DaemonID               string             `json:"daemon_id"`
	StartedAt              *time.Time         `json:"started_at"`
	FinishedAt             *time.Time         `json:"finished_at"`
	ErrorCode              *string            `json:"error_code"`
	TerminationResult      *string            `json:"termination_result"`
	TerminationConfirmed   bool               `json:"termination_confirmed"`
	ExecutionCleanupStatus task.CleanupStatus `json:"execution_cleanup_status"`
}

// LatestAttemptSnapshot describes the highest attempt_no of a Task,
// independent of whether the Task is active or terminal.
type LatestAttemptSnapshot struct {
	AttemptNo              int32              `json:"attempt_no"`
	Status                 task.AttemptStatus `json:"status"`
	ErrorCode              *string            `json:"error_code"`
	TerminationResult      *string            `json:"termination_result"`
	TerminationConfirmed   bool               `json:"termination_confirmed"`
	ExecutionCleanupStatus task.CleanupStatus `json:"execution_cleanup_status"`
	FinishedAt             *time.Time         `json:"finished_at"`
}

// LeaseSnapshot is the active Lease view of an active Task.
type LeaseSnapshot struct {
	Epoch         int64     `json:"epoch"`
	ExpiresAt     time.Time `json:"expires_at"`
	HeartbeatAt   time.Time `json:"heartbeat_at"`
	OwnerDaemonID string    `json:"owner_daemon_id"`
}

// TaskEvent is one audit event returned by GET /v1/tasks/{id}/events.
type TaskEvent struct {
	TaskSeq   int64           `json:"task_seq"`
	AttemptID *uuid.UUID      `json:"attempt_id"`
	Kind      string          `json:"kind"`
	Payload   json.RawMessage `json:"payload"`
	CreatedAt time.Time       `json:"created_at"`
}

// DaemonView is the management-plane Daemon listing entry.
type DaemonView struct {
	ID                   string          `json:"id"`
	Version              string          `json:"version"`
	Capabilities         json.RawMessage `json:"capabilities"`
	Status               string          `json:"status"`
	CurrentIncarnationID *uuid.UUID      `json:"current_incarnation_id"`
	RegisteredAt         *time.Time      `json:"registered_at"`
	LastSeenAt           *time.Time      `json:"last_seen_at"`
}

// DaemonViewFromStore converts a persisted Daemon row into its API view.
func DaemonViewFromStore(d store.Daemon) DaemonView {
	caps := json.RawMessage(`{}`)
	if len(d.Capabilities) > 0 {
		caps = json.RawMessage(append([]byte(nil), d.Capabilities...))
	}
	var incarnationID *uuid.UUID
	if d.CurrentIncarnationID.Valid {
		id := d.CurrentIncarnationID.UUID
		incarnationID = &id
	}
	return DaemonView{
		ID:                   d.ID,
		Version:              d.Version,
		Capabilities:         caps,
		Status:               d.Status,
		CurrentIncarnationID: incarnationID,
		RegisteredAt:         timestamptzPtr(d.RegisteredAt),
		LastSeenAt:           timestamptzPtr(d.LastSeenAt),
	}
}

// CreateTaskRequest is the validated management-plane task creation input.
type CreateTaskRequest struct {
	Principal      string
	IdempotencyKey string
	Provider       string
	RepoURL        string
	Ref            string
	Instruction    string
	Priority       int32
	MaxAttempts    int32
}

// createTaskFingerprint is the canonical idempotency fingerprint input.
// Fields are declared in lexicographic JSON key order.
type createTaskFingerprint struct {
	Instruction string `json:"instruction"`
	MaxAttempts int32  `json:"max_attempts"`
	Priority    int32  `json:"priority"`
	Provider    string `json:"provider"`
	Ref         string `json:"ref"`
	RepoURL     string `json:"repo_url"`
}

// TaskCursor is the decoded keyset pagination cursor for GET /v1/tasks.
type TaskCursor struct {
	CreatedAt time.Time
	ID        uuid.UUID
}

// EncodeTaskCursor encodes the (created_at, id) cursor as URL-safe base64.
func EncodeTaskCursor(createdAt time.Time, id uuid.UUID) string {
	raw := createdAt.UTC().Format(time.RFC3339Nano) + "|" + id.String()
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

// DecodeTaskCursor parses a cursor produced by EncodeTaskCursor. Malformed
// cursors are 422 INVALID_REQUEST.
func DecodeTaskCursor(raw string) (TaskCursor, error) {
	invalid := NewError(422, CodeInvalidRequest, "cursor is invalid", nil)
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return TaskCursor{}, invalid
	}
	decoded, err := base64.RawURLEncoding.DecodeString(trimmed)
	if err != nil {
		return TaskCursor{}, invalid
	}
	tsRaw, idRaw, ok := strings.Cut(string(decoded), "|")
	if !ok {
		return TaskCursor{}, invalid
	}
	createdAt, err := time.Parse(time.RFC3339Nano, tsRaw)
	if err != nil {
		return TaskCursor{}, invalid
	}
	id, err := uuid.Parse(idRaw)
	if err != nil || id == uuid.Nil {
		return TaskCursor{}, invalid
	}
	return TaskCursor{CreatedAt: createdAt.UTC(), ID: id}, nil
}

// ListTasksQuery holds the validated filters of GET /v1/tasks.
type ListTasksQuery struct {
	Status       *task.Status
	Provider     string
	CreatedAfter *time.Time
	Cursor       *TaskCursor
	Limit        int
}

// TaskListResult is the GET /v1/tasks response body.
type TaskListResult struct {
	Tasks      []TaskSnapshot `json:"tasks"`
	NextCursor *string        `json:"next_cursor"`
}

// CreateTask creates a queued Task (201) or replays an existing idempotent
// creation (200). The idempotency record and task.created event commit in the
// same transaction; a concurrent duplicate on (principal, key) rolls back and
// re-enters the lookup path instead of being retried blindly.
func (s *AdminService) CreateTask(ctx context.Context, req CreateTaskRequest) (*TaskSnapshot, int, error) {
	if s.DB == nil {
		return nil, 0, InternalError(errors.New("admin service is not configured"))
	}
	if s.IdempotencyRetention <= 0 {
		return nil, 0, InternalError(errors.New("admin service idempotency retention must be > 0"))
	}
	principal := strings.TrimSpace(req.Principal)
	if principal == "" {
		return nil, 0, InternalError(errors.New("admin service principal is required"))
	}
	if err := validateCreateTaskInput(req); err != nil {
		return nil, 0, err
	}
	hash, err := createTaskRequestHash(req)
	if err != nil {
		return nil, 0, InternalError(err)
	}
	key := strings.TrimSpace(req.IdempotencyKey)

	var lastDuplicate error
	for attempt := 0; attempt < maxIdempotentCreateAttempts; attempt++ {
		var (
			snap   *TaskSnapshot
			status int
		)
		txErr := RunTxWithRetry(ctx, s.DB, s.Retry, func(tx pgx.Tx) error {
			q := store.New(tx)
			decisionTime, err := sampleDecisionTime(ctx, q)
			if err != nil {
				return err
			}
			if key != "" {
				existing, err := q.GetIdempotencyKey(ctx, store.GetIdempotencyKeyParams{
					Principal: principal,
					Key:       key,
				})
				switch {
				case err == nil:
					active := !existing.ExpiresAt.Valid || existing.ExpiresAt.Time.After(decisionTime)
					if active {
						if subtle.ConstantTimeCompare(existing.RequestHash, hash) != 1 {
							return NewError(409, CodeIdempotencyConflict,
								"Idempotency-Key was already used with a different request payload", nil)
						}
						existingTask, err := q.GetTaskByID(ctx, existing.TaskID)
						if err != nil {
							if errors.Is(err, pgx.ErrNoRows) {
								return InternalError(fmt.Errorf("idempotency key references missing task %s", existing.TaskID))
							}
							return fmt.Errorf("load idempotent task %s: %w", existing.TaskID, err)
						}
						snap, err = buildTaskSnapshotFromRow(ctx, q, existingTask)
						if err != nil {
							return err
						}
						status = 200
						return nil
					}
					if _, err := q.DeleteExpiredIdempotencyKey(ctx, store.DeleteExpiredIdempotencyKeyParams{
						Principal: principal,
						Key:       key,
						NowTime:   pgtype.Timestamptz{Time: decisionTime, Valid: true},
					}); err != nil {
						return fmt.Errorf("delete expired idempotency key: %w", err)
					}
				case errors.Is(err, pgx.ErrNoRows):
					// new key, proceed to create
				default:
					return fmt.Errorf("load idempotency key: %w", err)
				}
			}

			taskID, err := uuid.NewV7()
			if err != nil {
				return fmt.Errorf("generate task id: %w", err)
			}
			sum := sha256.Sum256([]byte(req.Instruction))
			created, err := q.CreateTask(ctx, store.CreateTaskParams{
				ID:                taskID,
				Provider:          req.Provider,
				RepoUrl:           req.RepoURL,
				Ref:               req.Ref,
				Instruction:       req.Instruction,
				InstructionSha256: sum[:],
				Status:            string(task.StatusQueued),
				Priority:          req.Priority,
				MaxAttempts:       req.MaxAttempts,
				NextRunAt:         pgtype.Timestamptz{Time: decisionTime, Valid: true},
			})
			if err != nil {
				return fmt.Errorf("create task: %w", err)
			}
			if _, err := events.Append(ctx, tx, events.AppendParams{
				TaskID: taskID,
				Kind:   events.KindTaskCreated,
				Payload: events.TaskCreatedPayload{
					BasePayload: events.NewBasePayload(taskID, decisionTime),
					ToStatus:    string(task.StatusQueued),
					MaxAttempts: req.MaxAttempts,
				},
			}); err != nil {
				return fmt.Errorf("append task.created event: %w", err)
			}
			if key != "" {
				if err := q.InsertIdempotencyKey(ctx, store.InsertIdempotencyKeyParams{
					Principal:   principal,
					Key:         key,
					RequestHash: hash,
					TaskID:      taskID,
					ExpiresAt:   pgtype.Timestamptz{Time: decisionTime.Add(s.IdempotencyRetention), Valid: true},
				}); err != nil {
					return fmt.Errorf("insert idempotency key: %w", err)
				}
			}
			snap, err = buildTaskSnapshotFromRow(ctx, q, created)
			if err != nil {
				return err
			}
			status = 201
			return nil
		})
		if txErr == nil {
			return snap, status, nil
		}
		if key != "" && ClassifyTxError(txErr) == TxErrorIdempotencyDuplicate {
			lastDuplicate = txErr
			continue
		}
		return nil, 0, txErr
	}
	return nil, 0, InternalError(fmt.Errorf("idempotent task creation exceeded retry budget: %w", lastDuplicate))
}

func validateCreateTaskInput(req CreateTaskRequest) error {
	if strings.TrimSpace(req.Provider) == "" {
		return NewError(422, CodeInvalidRequest, "provider is required", nil)
	}
	if strings.TrimSpace(req.RepoURL) == "" {
		return NewError(422, CodeInvalidRequest, "repo_url is required", nil)
	}
	if strings.TrimSpace(req.Ref) == "" {
		return NewError(422, CodeInvalidRequest, "ref is required", nil)
	}
	if strings.TrimSpace(req.Instruction) == "" {
		return NewError(422, CodeInvalidRequest, "instruction is required", nil)
	}
	if len(req.Instruction) > maxInstructionBytes {
		return NewError(422, CodeInvalidRequest, "instruction must be at most 65536 bytes", nil)
	}
	if strings.IndexByte(req.Instruction, 0) >= 0 {
		return NewError(422, CodeInvalidRequest, "instruction must not contain NUL bytes", nil)
	}
	if req.Priority < -100 || req.Priority > 100 {
		return NewError(422, CodeInvalidRequest, "priority must be between -100 and 100", nil)
	}
	if req.MaxAttempts < 1 || req.MaxAttempts > 10 {
		return NewError(422, CodeInvalidRequest, "max_attempts must be between 1 and 10", nil)
	}
	return nil
}

func createTaskRequestHash(req CreateTaskRequest) ([]byte, error) {
	encoded, err := json.Marshal(createTaskFingerprint{
		Instruction: req.Instruction,
		MaxAttempts: req.MaxAttempts,
		Priority:    req.Priority,
		Provider:    req.Provider,
		Ref:         req.Ref,
		RepoURL:     req.RepoURL,
	})
	if err != nil {
		return nil, fmt.Errorf("marshal create task fingerprint: %w", err)
	}
	sum := sha256.Sum256(encoded)
	return sum[:], nil
}

// readTx executes fn in a READ ONLY REPEATABLE READ snapshot so a Task
// snapshot (task, current attempt, lease and latest attempt) is internally
// consistent.
func (s *AdminService) readTx(ctx context.Context, fn func(*store.Queries) error) error {
	if s.DB == nil {
		return InternalError(errors.New("admin service is not configured"))
	}
	tx, err := s.DB.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return fmt.Errorf("begin admin read snapshot: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := fn(store.New(tx)); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit admin read snapshot: %w", err)
	}
	return nil
}

// GetTaskSnapshot returns the management-plane snapshot of taskID.
func (s *AdminService) GetTaskSnapshot(ctx context.Context, taskID uuid.UUID) (*TaskSnapshot, error) {
	var snap *TaskSnapshot
	err := s.readTx(ctx, func(q *store.Queries) error {
		row, err := q.GetTaskByID(ctx, taskID)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return NewError(404, CodeTaskNotFound, "task not found", nil)
			}
			return fmt.Errorf("load task %s: %w", taskID, err)
		}
		snap, err = buildTaskSnapshotFromRow(ctx, q, row)
		return err
	})
	if err != nil {
		return nil, err
	}
	return snap, nil
}

// ListTasks returns one keyset-paginated page of Task snapshots ordered by
// (created_at DESC, id DESC).
func (s *AdminService) ListTasks(ctx context.Context, query ListTasksQuery) (*TaskListResult, error) {
	if query.Limit < 1 || query.Limit > MaxAdminListLimit {
		return nil, NewError(422, CodeInvalidRequest, "limit must be between 1 and 200", nil)
	}
	params := store.ListTasksFilteredParams{LimitCount: int32(query.Limit + 1)}
	if query.Status != nil {
		if !query.Status.Valid() {
			return nil, NewError(422, CodeInvalidRequest, "status is not a valid task status", nil)
		}
		params.Status = pgtype.Text{String: string(*query.Status), Valid: true}
	}
	if provider := strings.TrimSpace(query.Provider); provider != "" {
		params.Provider = pgtype.Text{String: provider, Valid: true}
	}
	if query.CreatedAfter != nil {
		params.CreatedAfter = pgtype.Timestamptz{Time: query.CreatedAfter.UTC(), Valid: true}
	}
	if query.Cursor != nil {
		params.CursorCreatedAt = pgtype.Timestamptz{Time: query.Cursor.CreatedAt.UTC(), Valid: true}
		params.CursorID = uuid.NullUUID{UUID: query.Cursor.ID, Valid: true}
	}

	result := &TaskListResult{Tasks: []TaskSnapshot{}}
	err := s.readTx(ctx, func(q *store.Queries) error {
		rows, err := q.ListTasksFiltered(ctx, params)
		if err != nil {
			return fmt.Errorf("list tasks: %w", err)
		}
		hasMore := len(rows) > query.Limit
		if hasMore {
			rows = rows[:query.Limit]
		}
		for _, row := range rows {
			snap, err := buildTaskSnapshotFromRow(ctx, q, row)
			if err != nil {
				return err
			}
			result.Tasks = append(result.Tasks, *snap)
		}
		if hasMore && len(rows) > 0 {
			last := rows[len(rows)-1]
			if !last.CreatedAt.Valid {
				return InternalError(fmt.Errorf("task %s is missing created_at", last.ID))
			}
			cursor := EncodeTaskCursor(last.CreatedAt.Time, last.ID)
			result.NextCursor = &cursor
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

// ListTaskEvents returns events of taskID with task_seq > afterSeq in
// ascending task_seq order.
func (s *AdminService) ListTaskEvents(ctx context.Context, taskID uuid.UUID, afterSeq int64, limit int) ([]TaskEvent, error) {
	if afterSeq < 0 {
		return nil, NewError(422, CodeInvalidRequest, "after_seq must be a non-negative integer", nil)
	}
	if limit < 1 || limit > MaxAdminListLimit {
		return nil, NewError(422, CodeInvalidRequest, "limit must be between 1 and 200", nil)
	}
	out := []TaskEvent{}
	err := s.readTx(ctx, func(q *store.Queries) error {
		if _, err := q.GetTaskByID(ctx, taskID); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return NewError(404, CodeTaskNotFound, "task not found", nil)
			}
			return fmt.Errorf("load task %s: %w", taskID, err)
		}
		rows, err := q.ListEventsByTaskAfter(ctx, store.ListEventsByTaskAfterParams{
			TaskID:  taskID,
			TaskSeq: afterSeq,
			Limit:   int32(limit),
		})
		if err != nil {
			return fmt.Errorf("list events for task %s: %w", taskID, err)
		}
		for _, row := range rows {
			var attemptID *uuid.UUID
			if row.AttemptID.Valid {
				id := row.AttemptID.UUID
				attemptID = &id
			}
			out = append(out, TaskEvent{
				TaskSeq:   row.TaskSeq,
				AttemptID: attemptID,
				Kind:      row.Kind,
				Payload:   json.RawMessage(append([]byte(nil), row.Payload...)),
				CreatedAt: row.CreatedAt.Time.UTC(),
			})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// ListDaemons returns all registered daemons ordered by last_seen_at DESC.
func (s *AdminService) ListDaemons(ctx context.Context) ([]DaemonView, error) {
	out := []DaemonView{}
	err := s.readTx(ctx, func(q *store.Queries) error {
		rows, err := q.ListDaemons(ctx)
		if err != nil {
			return fmt.Errorf("list daemons: %w", err)
		}
		for _, row := range rows {
			out = append(out, DaemonViewFromStore(row))
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// CancelTask applies the cancellation matrix (task.PlanCancel) under the Task
// row lock. queued/retry_wait cancel directly (200); leased/running record
// cancel_requested_at and become cancelling (202); cancelling is an idempotent
// 202 no-op; terminal tasks return 200 unchanged.
func (s *AdminService) CancelTask(ctx context.Context, taskID uuid.UUID) (*TaskSnapshot, int, error) {
	if s.DB == nil {
		return nil, 0, InternalError(errors.New("admin service is not configured"))
	}
	var (
		snap   *TaskSnapshot
		status int
	)
	err := RunTxWithRetry(ctx, s.DB, s.Retry, func(tx pgx.Tx) error {
		q := store.New(tx)
		row, err := q.LockTaskByID(ctx, taskID)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return NewError(404, CodeTaskNotFound, "task not found", nil)
			}
			return fmt.Errorf("lock task %s: %w", taskID, err)
		}
		current, err := task.ParseStatus(row.Status)
		if err != nil {
			return InternalError(fmt.Errorf("task %s: %w", taskID, err))
		}
		decisionTime, err := sampleDecisionTime(ctx, q)
		if err != nil {
			return err
		}
		plan, err := task.PlanCancel(current, decisionTime)
		if err != nil {
			return InternalError(fmt.Errorf("task %s: %w", taskID, err))
		}

		updated := row
		switch plan.Mode {
		case task.CancelModeDirect:
			transitioned, err := store.TransitionTask(ctx, tx, store.TransitionTaskParams{
				TaskID:          taskID,
				ExpectedStatus:  current,
				ExpectedVersion: row.Version,
				NewStatus:       task.StatusCancelled,
				AttemptID:       uuid.Nil,
			})
			if err != nil {
				return fmt.Errorf("transition task %s %s->cancelled: %w", taskID, current, err)
			}
			if _, err := events.Append(ctx, tx, events.AppendParams{
				TaskID: taskID,
				Kind:   events.KindTaskCancelled,
				Payload: events.TaskCancelledPayload{
					BasePayload: events.NewBasePayload(taskID, decisionTime),
					FromStatus:  string(current),
					ToStatus:    string(task.StatusCancelled),
				},
			}); err != nil {
				return fmt.Errorf("append task.cancelled event: %w", err)
			}
			updated = transitioned

		case task.CancelModeRequest:
			transitioned, err := store.MarkTaskCancelling(ctx, tx, store.MarkTaskCancellingParams{
				TaskID:          taskID,
				ExpectedStatus:  current,
				ExpectedVersion: row.Version,
				DecisionTime:    decisionTime,
			})
			if err != nil {
				return fmt.Errorf("mark task %s cancelling: %w", taskID, err)
			}
			if !row.CurrentAttemptID.Valid {
				return InternalError(fmt.Errorf("active task %s is missing current_attempt_id", taskID))
			}
			attempt, err := q.LockAttemptByID(ctx, row.CurrentAttemptID.UUID)
			if err != nil {
				if errors.Is(err, pgx.ErrNoRows) {
					return InternalError(fmt.Errorf("task %s references missing attempt %s", taskID, row.CurrentAttemptID.UUID))
				}
				return fmt.Errorf("lock attempt %s: %w", row.CurrentAttemptID.UUID, err)
			}
			if attempt.TaskID != taskID {
				return InternalError(fmt.Errorf("attempt %s does not belong to task %s", attempt.ID, taskID))
			}
			attemptStatus, err := task.ParseAttemptStatus(attempt.Status)
			if err != nil {
				return InternalError(fmt.Errorf("attempt %s: %w", attempt.ID, err))
			}
			if attemptStatus != task.AttemptLeased && attemptStatus != task.AttemptRunning {
				return InternalError(fmt.Errorf("attempt %s has status %q, want leased or running", attempt.ID, attempt.Status))
			}
			attemptIDCopy := attempt.ID
			if _, err := events.Append(ctx, tx, events.AppendParams{
				TaskID:    taskID,
				AttemptID: &attemptIDCopy,
				Kind:      events.KindTaskCancelRequested,
				Payload: events.TaskCancelRequestedPayload{
					BasePayload:   events.NewBasePayload(taskID, decisionTime),
					AttemptID:     attempt.ID.String(),
					AttemptNo:     attempt.AttemptNo,
					DaemonID:      attempt.DaemonID,
					FromStatus:    string(current),
					ToStatus:      string(task.StatusCancelling),
					AttemptStatus: attempt.Status,
				},
			}); err != nil {
				return fmt.Errorf("append task.cancel_requested event: %w", err)
			}
			updated = transitioned

		case task.CancelModeNoop, task.CancelModeTerminal:
			// No writes: already cancelling or terminal.

		default:
			return InternalError(fmt.Errorf("task %s: unknown cancel mode %q", taskID, plan.Mode))
		}

		snap, err = buildTaskSnapshotFromRow(ctx, q, updated)
		if err != nil {
			return err
		}
		status = plan.HTTPStatus
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	return snap, status, nil
}

// buildTaskSnapshotFromRow assembles the read-only Task snapshot inside q's
// transaction. Active tasks expose current_attempt and lease; every task with
// history exposes latest_attempt (highest attempt_no).
func buildTaskSnapshotFromRow(ctx context.Context, q *store.Queries, row store.Task) (*TaskSnapshot, error) {
	status, err := task.ParseStatus(row.Status)
	if err != nil {
		return nil, InternalError(fmt.Errorf("task %s: %w", row.ID, err))
	}
	if err := task.ValidateCurrentAttemptInvariant(status, row.CurrentAttemptID); err != nil {
		return nil, InternalError(fmt.Errorf("task %s: %w", row.ID, err))
	}
	if !row.NextRunAt.Valid || !row.CreatedAt.Valid || !row.UpdatedAt.Valid {
		return nil, InternalError(fmt.Errorf("task %s is missing required timestamps", row.ID))
	}
	snap := &TaskSnapshot{
		ID:                row.ID,
		Status:            status,
		Version:           row.Version,
		Provider:          row.Provider,
		RepoURL:           row.RepoUrl,
		Ref:               row.Ref,
		Priority:          row.Priority,
		MaxAttempts:       row.MaxAttempts,
		InstructionSHA256: hex.EncodeToString(row.InstructionSha256),
		NextRunAt:         row.NextRunAt.Time.UTC(),
		CancelRequestedAt: timestamptzPtr(row.CancelRequestedAt),
		ErrorCode:         textPtr(row.ErrorCode),
		CreatedAt:         row.CreatedAt.Time.UTC(),
		UpdatedAt:         row.UpdatedAt.Time.UTC(),
	}
	if status.Active() {
		attempt, err := q.GetAttemptByID(ctx, row.CurrentAttemptID.UUID)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return nil, InternalError(fmt.Errorf("task %s references missing current attempt %s", row.ID, row.CurrentAttemptID.UUID))
			}
			return nil, fmt.Errorf("load current attempt %s for task %s: %w", row.CurrentAttemptID.UUID, row.ID, err)
		}
		current, err := attemptSnapshotFromRow(attempt)
		if err != nil {
			return nil, err
		}
		snap.CurrentAttempt = current

		lease, err := q.GetLeaseByTaskID(ctx, row.ID)
		if err != nil {
			if !errors.Is(err, pgx.ErrNoRows) {
				return nil, fmt.Errorf("load lease for task %s: %w", row.ID, err)
			}
		} else {
			if !lease.ExpiresAt.Valid || !lease.HeartbeatAt.Valid {
				return nil, InternalError(fmt.Errorf("lease for task %s is missing timestamps", row.ID))
			}
			snap.Lease = &LeaseSnapshot{
				Epoch:         lease.Epoch,
				ExpiresAt:     lease.ExpiresAt.Time.UTC(),
				HeartbeatAt:   lease.HeartbeatAt.Time.UTC(),
				OwnerDaemonID: lease.OwnerDaemonID,
			}
		}
	}
	latest, err := q.GetLatestAttemptByTaskID(ctx, row.ID)
	if err != nil {
		if !errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("load latest attempt for task %s: %w", row.ID, err)
		}
	} else {
		view, err := latestAttemptSnapshotFromRow(latest)
		if err != nil {
			return nil, err
		}
		snap.LatestAttempt = view
	}
	return snap, nil
}

func attemptSnapshotFromRow(row store.Attempt) (*AttemptSnapshot, error) {
	status, err := task.ParseAttemptStatus(row.Status)
	if err != nil {
		return nil, InternalError(fmt.Errorf("attempt %s: %w", row.ID, err))
	}
	return &AttemptSnapshot{
		ID:                     row.ID,
		AttemptNo:              row.AttemptNo,
		Status:                 status,
		Epoch:                  row.FenceEpoch,
		DaemonID:               row.DaemonID,
		StartedAt:              timestamptzPtr(row.StartedAt),
		FinishedAt:             timestamptzPtr(row.FinishedAt),
		ErrorCode:              textPtr(row.ErrorCode),
		TerminationResult:      textPtr(row.TerminationResult),
		TerminationConfirmed:   row.TerminationConfirmed,
		ExecutionCleanupStatus: task.CleanupStatus(row.ExecutionCleanupStatus),
	}, nil
}

func latestAttemptSnapshotFromRow(row store.Attempt) (*LatestAttemptSnapshot, error) {
	status, err := task.ParseAttemptStatus(row.Status)
	if err != nil {
		return nil, InternalError(fmt.Errorf("attempt %s: %w", row.ID, err))
	}
	return &LatestAttemptSnapshot{
		AttemptNo:              row.AttemptNo,
		Status:                 status,
		ErrorCode:              textPtr(row.ErrorCode),
		TerminationResult:      textPtr(row.TerminationResult),
		TerminationConfirmed:   row.TerminationConfirmed,
		ExecutionCleanupStatus: task.CleanupStatus(row.ExecutionCleanupStatus),
		FinishedAt:             timestamptzPtr(row.FinishedAt),
	}, nil
}

func timestamptzPtr(v pgtype.Timestamptz) *time.Time {
	if !v.Valid {
		return nil
	}
	t := v.Time.UTC()
	return &t
}

func textPtr(v pgtype.Text) *string {
	if !v.Valid {
		return nil
	}
	s := v.String
	return &s
}
