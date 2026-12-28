package scheduler

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/emmansun/execyra/internal/events"
	"github.com/emmansun/execyra/internal/store"
	"github.com/emmansun/execyra/internal/task"
)

// ClaimRequest is the validated input for the Claim service (design D3). All
// fields are part of the public claim request except DaemonIDAssertion, which
// is the optional daemon_id supplied in the request body and must match the
// authenticated DaemonID.
type ClaimRequest struct {
	// DaemonID is derived from the authenticated daemon credential; callers
	// MUST NOT take it from the request body.
	DaemonID string
	// DaemonIDAssertion is the optional daemon_id from the request body. When
	// non-empty and different from DaemonID the request fails with 403
	// DAEMON_IDENTITY_MISMATCH.
	DaemonIDAssertion string

	RequestID      string
	IncarnationID  uuid.UUID
	Capabilities   json.RawMessage
	Version        string
	Providers      []string
	AvailableSlots int
}

// ClaimedLease is the Lease granted (or replayed) by Claim.
type ClaimedLease struct {
	TaskID            uuid.UUID
	AttemptID         uuid.UUID
	AttemptNo         int32
	Epoch             int64
	ExpiresAt         time.Time
	Token             string
	Provider          string
	RepoURL           string
	Ref               string
	InstructionSHA256 []byte
	CancelRequested   bool
	TaskStatus        task.Status
}

// ClaimOutcome is the result of Claim: either Status 200 with a Lease or
// Status 204 (no task, no slots, quota exceeded, no matching provider).
type ClaimOutcome struct {
	Status int
	Lease  *ClaimedLease
}

// ClaimService implements the atomic Claim transaction and the idempotent
// replay matrix (design D3/D4/D7, tasks 4.3/4.4/4.6).
type ClaimService struct {
	DB       store.Beginner
	Tokens   *LeaseTokenManager
	LeaseTTL time.Duration
	Retry    TxRetryOptions
}

var (
	errClaimNoContent  = errors.New("scheduler: claim yields 204")
	errReplayRequested = errors.New("scheduler: claim request recorded; replay in snapshot")
)

// claimFingerprint is the canonical request fingerprint (design D3). Fields
// are declared in lexicographic JSON key order; request_id is excluded.
type claimFingerprint struct {
	AvailableSlots int             `json:"available_slots"`
	Capabilities   json.RawMessage `json:"capabilities"`
	IncarnationID  string          `json:"incarnation_id"`
	Providers      []string        `json:"providers"`
	Version        string          `json:"version"`
}

// normalizedClaim is a validated ClaimRequest with canonical fingerprint input.
type normalizedClaim struct {
	DaemonID       string
	RequestID      string
	IncarnationID  uuid.UUID
	Version        string
	Providers      []string
	AvailableSlots int
	Hash           []byte
}

func normalizeClaimRequest(req ClaimRequest) (normalizedClaim, error) {
	if req.DaemonIDAssertion != "" && req.DaemonIDAssertion != req.DaemonID {
		return normalizedClaim{}, NewError(403, CodeDaemonIdentityMismatch,
			"daemon_id in request does not match authenticated daemon", nil)
	}
	if strings.TrimSpace(req.DaemonID) == "" {
		return normalizedClaim{}, NewError(422, CodeInvalidRequest, "daemon_id is required", nil)
	}
	if strings.TrimSpace(req.RequestID) == "" {
		return normalizedClaim{}, NewError(422, CodeInvalidRequest, "request_id is required", nil)
	}
	if req.IncarnationID == uuid.Nil {
		return normalizedClaim{}, NewError(422, CodeInvalidRequest, "incarnation_id is required", nil)
	}
	if req.RequestID != strings.TrimSpace(req.RequestID) {
		return normalizedClaim{}, NewError(422, CodeInvalidRequest, "request_id must not have surrounding whitespace", nil)
	}
	if req.AvailableSlots < 0 {
		return normalizedClaim{}, NewError(422, CodeInvalidRequest, "available_slots must be >= 0", nil)
	}
	providers := make([]string, 0, len(req.Providers))
	seen := make(map[string]bool, len(req.Providers))
	for _, p := range req.Providers {
		name := strings.TrimSpace(p)
		if name == "" {
			return normalizedClaim{}, NewError(422, CodeInvalidRequest, "providers must not contain empty entries", nil)
		}
		if seen[name] {
			continue
		}
		seen[name] = true
		providers = append(providers, name)
	}
	sort.Strings(providers)

	caps, err := CanonicalCapabilities(req.Capabilities)
	if err != nil {
		return normalizedClaim{}, NewError(422, CodeInvalidRequest, "capabilities must be a JSON object: "+err.Error(), nil)
	}
	fp := claimFingerprint{
		AvailableSlots: req.AvailableSlots,
		Capabilities:   caps,
		IncarnationID:  req.IncarnationID.String(),
		Providers:      providers,
		Version:        req.Version,
	}
	encoded, err := json.Marshal(fp)
	if err != nil {
		return normalizedClaim{}, fmt.Errorf("marshal claim fingerprint: %w", err)
	}
	sum := sha256.Sum256(encoded)
	return normalizedClaim{
		DaemonID:       req.DaemonID,
		RequestID:      req.RequestID,
		IncarnationID:  req.IncarnationID,
		Version:        req.Version,
		Providers:      providers,
		AvailableSlots: req.AvailableSlots,
		Hash:           sum[:],
	}, nil
}

// Claim executes the atomic Claim transaction or returns a replayed/short-
// circuited outcome. Advisory locking on (daemon_id, request_id) precedes all
// table row locks; on a recorded request the replay matrix is evaluated
// read-only without locking Task/Attempt/Quota rows.
func (s *ClaimService) Claim(ctx context.Context, req ClaimRequest) (*ClaimOutcome, error) {
	if s.DB == nil || s.Tokens == nil {
		return nil, InternalError(errors.New("claim service is not configured"))
	}
	if s.LeaseTTL <= 0 {
		return nil, InternalError(errors.New("claim service lease TTL must be > 0"))
	}
	norm, err := normalizeClaimRequest(req)
	if err != nil {
		return nil, err
	}

	var outcome *ClaimOutcome
	err = RunTxWithRetry(ctx, s.DB, s.Retry, func(tx pgx.Tx) error {
		q := store.New(tx)
		lockKey := norm.DaemonID + ":" + norm.RequestID
		if err := q.AcquireClaimAdvisoryLock(ctx, lockKey); err != nil {
			return fmt.Errorf("acquire claim advisory lock: %w", err)
		}
		_, err := q.GetClaimRequest(ctx, store.GetClaimRequestParams{
			DaemonID:  norm.DaemonID,
			RequestID: norm.RequestID,
		})
		switch {
		case err == nil:
			// Roll back the lock-holding transaction and evaluate the replay
			// matrix in a dedicated READ ONLY REPEATABLE READ snapshot so
			// every input (claim request, daemon, attempt, task, lease and
			// clock) comes from one consistent view (design D3).
			return errReplayRequested
		case errors.Is(err, pgx.ErrNoRows):
			// proceed to a new claim
		default:
			return fmt.Errorf("load claim request: %w", err)
		}

		// Daemon identity and status are validated read-only before any 204
		// short-circuit, so a superseded incarnation or a quarantined/draining
		// daemon receives its 409 identity error even with zero slots or no
		// claimable task (design D3/D12). The authoritative check still runs
		// under the Daemon row lock in claimNew.
		if _, err := loadVerifiedDaemon(ctx, q, norm.DaemonID, norm.IncarnationID); err != nil {
			return err
		}

		if norm.AvailableSlots == 0 || len(norm.Providers) == 0 {
			outcome = &ClaimOutcome{Status: 204}
			return errClaimNoContent
		}
		fresh, claimErr := s.claimNew(ctx, tx, q, norm)
		if claimErr != nil {
			if errors.Is(claimErr, errNoClaimableTask) || errors.Is(claimErr, store.ErrQuotaExceeded) {
				outcome = &ClaimOutcome{Status: 204}
				return errClaimNoContent
			}
			return claimErr
		}
		outcome = fresh
		return nil
	})
	if errors.Is(err, errClaimNoContent) {
		return outcome, nil
	}
	if errors.Is(err, errReplayRequested) {
		return s.replayInSnapshot(ctx, norm)
	}
	if err != nil {
		// A 23505 on the claim_requests primary key (e.g. a writer that
		// bypassed the advisory lock) is resolved by entering the replay path
		// after the failed transaction rolled back (design D3).
		if ClassifyTxError(err) == TxErrorClaimRequestDuplicate {
			return s.replayInSnapshot(ctx, norm)
		}
		return nil, err
	}
	return outcome, nil
}

var errNoClaimableTask = errors.New("scheduler: no claimable task")

// claimNew performs the normal Claim transaction after the caller has
// acquired the advisory lock and confirmed (daemon_id, request_id) is new.
// Existing-row locks follow design D17: Task -> Attempt -> Quota (ascending)
// -> Daemon. The Lease row is newly inserted for a queued task and is written
// after the Daemon verification and the single decision_time sample.
func (s *ClaimService) claimNew(ctx context.Context, tx pgx.Tx, q *store.Queries, req normalizedClaim) (*ClaimOutcome, error) {
	locked, err := q.LockNextClaimableTask(ctx, req.Providers)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, errNoClaimableTask
		}
		return nil, fmt.Errorf("lock next claimable task: %w", err)
	}
	taskID := locked.ID

	epoch, err := q.IncrementTaskFencingEpoch(ctx, taskID)
	if err != nil {
		return nil, fmt.Errorf("increment fencing epoch for task %s: %w", taskID, err)
	}

	maxAttemptNo, err := q.GetMaxAttemptNoForTask(ctx, taskID)
	if err != nil {
		return nil, fmt.Errorf("read max attempt_no for task %s: %w", taskID, err)
	}
	attemptNo := int32(maxAttemptNo) + 1
	attemptID, err := uuid.NewV7()
	if err != nil {
		return nil, fmt.Errorf("generate attempt id: %w", err)
	}
	token, keyVersion, err := s.Tokens.DeriveCurrent(taskID, attemptID, req.DaemonID, epoch)
	if err != nil {
		return nil, fmt.Errorf("derive lease token: %w", err)
	}
	tokenHash := LeaseTokenHash(token)

	if _, err := q.CreateAttempt(ctx, store.CreateAttemptParams{
		ID:              attemptID,
		TaskID:          taskID,
		AttemptNo:       attemptNo,
		DaemonID:        req.DaemonID,
		IncarnationID:   req.IncarnationID,
		LeaseTokenHash:  tokenHash,
		LeaseKeyVersion: int32(keyVersion),
		FenceEpoch:      epoch,
		Status:          string(task.AttemptLeased),
	}); err != nil {
		return nil, fmt.Errorf("create attempt for task %s: %w", taskID, err)
	}

	// Quota reservation locks managed rows in ascending scope_key order and
	// writes reservations/in_use. ErrQuotaExceeded propagates so the caller
	// rolls back the whole transaction and returns 204.
	if _, err := store.ReserveQuotas(ctx, tx, attemptID, locked.Provider); err != nil {
		return nil, err
	}

	daemon, err := q.LockDaemonByID(ctx, req.DaemonID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, NewError(409, CodeDaemonNotRegistered, "daemon is not registered", nil)
		}
		return nil, fmt.Errorf("lock daemon %q: %w", req.DaemonID, err)
	}
	if err := verifyDaemonIdentity(daemon, req.IncarnationID); err != nil {
		return nil, err
	}

	// decision_time is sampled once after every relevant row lock (Task,
	// Attempt, Quota, Daemon) has been acquired (design D10), then reused for
	// the lease TTL, heartbeat, daemon last_seen_at and audit event. The lease
	// row is inserted as a new row after this sample; a queued task must not
	// already have a lease, so a duplicate key is an implementation defect
	// signalled by the 23505 classification (design D17).
	nowRow, err := q.GetDatabaseClock(ctx)
	if err != nil {
		return nil, fmt.Errorf("read database clock: %w", err)
	}
	if !nowRow.Valid {
		return nil, errors.New("read database clock: invalid timestamp")
	}
	decisionTime := nowRow.Time
	expiresAt := decisionTime.Add(s.LeaseTTL)

	if _, err := q.InsertLease(ctx, store.InsertLeaseParams{
		TaskID:        taskID,
		AttemptID:     attemptID,
		OwnerDaemonID: req.DaemonID,
		Epoch:         epoch,
		TokenHash:     tokenHash,
		KeyVersion:    int32(keyVersion),
		ExpiresAt:     pgtype.Timestamptz{Time: expiresAt, Valid: true},
		HeartbeatAt:   pgtype.Timestamptz{Time: decisionTime, Valid: true},
	}); err != nil {
		return nil, fmt.Errorf("insert lease for task %s: %w", taskID, err)
	}

	if _, err := store.TransitionTask(ctx, tx, store.TransitionTaskParams{
		TaskID:          taskID,
		ExpectedStatus:  task.StatusQueued,
		ExpectedVersion: locked.Version,
		NewStatus:       task.StatusLeased,
		AttemptID:       attemptID,
	}); err != nil {
		return nil, fmt.Errorf("transition task %s queued->leased: %w", taskID, err)
	}

	if err := q.InsertClaimRequest(ctx, store.InsertClaimRequestParams{
		DaemonID:      req.DaemonID,
		RequestID:     req.RequestID,
		RequestHash:   req.Hash,
		IncarnationID: req.IncarnationID,
		TaskID:        taskID,
		AttemptID:     attemptID,
		FencingEpoch:  epoch,
	}); err != nil {
		return nil, fmt.Errorf("insert claim request: %w", err)
	}

	if err := q.UpdateDaemonLastSeen(ctx, store.UpdateDaemonLastSeenParams{
		LastSeenAt: pgtype.Timestamptz{Time: decisionTime, Valid: true},
		ID:         req.DaemonID,
	}); err != nil {
		return nil, fmt.Errorf("update daemon last_seen_at: %w", err)
	}

	attemptIDCopy := attemptID
	if _, err := events.Append(ctx, tx, events.AppendParams{
		TaskID:    taskID,
		AttemptID: &attemptIDCopy,
		Kind:      events.KindTaskLeased,
		Payload: events.TaskLeasedPayload{
			BasePayload:   events.NewBasePayload(taskID, decisionTime),
			AttemptID:     attemptID.String(),
			AttemptNo:     attemptNo,
			DaemonID:      req.DaemonID,
			RequestID:     req.RequestID,
			FromStatus:    string(task.StatusQueued),
			ToStatus:      string(task.StatusLeased),
			AttemptStatus: string(task.AttemptLeased),
		},
	}); err != nil {
		return nil, fmt.Errorf("append task.leased event: %w", err)
	}

	return &ClaimOutcome{
		Status: 200,
		Lease: &ClaimedLease{
			TaskID:            taskID,
			AttemptID:         attemptID,
			AttemptNo:         attemptNo,
			Epoch:             epoch,
			ExpiresAt:         expiresAt,
			Token:             token,
			Provider:          locked.Provider,
			RepoURL:           locked.RepoUrl,
			Ref:               locked.Ref,
			InstructionSHA256: locked.InstructionSha256,
			CancelRequested:   false,
			TaskStatus:        task.StatusLeased,
		},
	}, nil
}

// replayInSnapshot evaluates the replay matrix in its own READ ONLY
// REPEATABLE READ transaction so the claim request, daemon, attempt, task,
// lease and database clock all come from one consistent snapshot (design D3).
// It is used both for the pre-check hit (after rolling back the advisory-lock
// transaction) and after a residual 23505 on the claim_requests primary key.
func (s *ClaimService) replayInSnapshot(ctx context.Context, req normalizedClaim) (*ClaimOutcome, error) {
	tx, err := s.DB.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return nil, fmt.Errorf("begin claim replay snapshot: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := store.New(tx)
	existing, err := q.GetClaimRequest(ctx, store.GetClaimRequestParams{
		DaemonID:  req.DaemonID,
		RequestID: req.RequestID,
	})
	if err != nil {
		return nil, fmt.Errorf("load claim request for replay: %w", err)
	}
	outcome, err := s.replayClaim(ctx, q, existing, req)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit claim replay snapshot: %w", err)
	}
	return outcome, nil
}

// replayClaim evaluates the read-only replay matrix (design D3/D4, task 4.4).
func (s *ClaimService) replayClaim(ctx context.Context, q *store.Queries, existing store.ClaimRequest, req normalizedClaim) (*ClaimOutcome, error) {
	// Daemon identity and status are validated before the replay matrix: a
	// superseded incarnation gets STALE_INCARNATION rather than a lease or a
	// fingerprint conflict, and quarantined/draining daemons are rejected even
	// when replaying a recorded request (design D3/D12). The snapshot
	// transaction is read-only, so no row lock is taken.
	daemon, err := loadVerifiedDaemon(ctx, q, req.DaemonID, req.IncarnationID)
	if err != nil {
		return nil, err
	}
	if subtle.ConstantTimeCompare(existing.RequestHash, req.Hash) != 1 {
		return nil, NewError(409, CodeClaimRequestConflict,
			"request_id was already used with different claim parameters", nil)
	}
	attempt, err := q.GetAttemptByID(ctx, existing.AttemptID)
	if err != nil {
		return nil, fmt.Errorf("load attempt %s for replay: %w", existing.AttemptID, err)
	}
	taskRow, err := q.GetTaskByID(ctx, existing.TaskID)
	if err != nil {
		return nil, fmt.Errorf("load task %s for replay: %w", existing.TaskID, err)
	}
	attemptStatus := task.AttemptStatus(attempt.Status)
	if !attemptStatus.Valid() {
		return nil, InternalError(fmt.Errorf("claim attempt %s has invalid status %q", attempt.ID, attempt.Status))
	}
	if attemptStatus.Terminal() {
		return nil, NewError(409, CodeClaimSettled,
			"claim attempt is already settled", settledDetails(taskRow, attempt))
	}
	if attemptStatus != task.AttemptLeased && attemptStatus != task.AttemptRunning {
		return nil, InternalError(fmt.Errorf("claim attempt %s has unexpected status %q", attempt.ID, attempt.Status))
	}

	expired := func() error {
		return NewError(409, CodeClaimExpired,
			"claim lease is no longer active", expiredDetails(taskRow, attempt, existing))
	}

	nowRow, err := q.GetDatabaseClock(ctx)
	if err != nil {
		return nil, fmt.Errorf("read database clock for replay: %w", err)
	}
	if !nowRow.Valid {
		return nil, errors.New("read database clock for replay: invalid timestamp")
	}
	now := nowRow.Time

	lease, leaseErr := q.GetLeaseByAttemptID(ctx, attempt.ID)
	if leaseErr != nil && !errors.Is(leaseErr, pgx.ErrNoRows) {
		return nil, fmt.Errorf("load lease for attempt %s: %w", attempt.ID, leaseErr)
	}
	if leaseErr != nil {
		// Attempt is still marked active but its lease row is gone (e.g.
		// reclaimed or reassigned): expire the replay, never reissue.
		return nil, expired()
	}

	taskStatus := task.Status(taskRow.Status)
	if !taskStatus.Valid() {
		return nil, InternalError(fmt.Errorf("task %s has invalid status %q", taskRow.ID, taskRow.Status))
	}

	leaseActive := lease.TaskID == taskRow.ID &&
		attempt.TaskID == taskRow.ID &&
		lease.AttemptID == attempt.ID &&
		lease.OwnerDaemonID == req.DaemonID &&
		lease.Epoch == existing.FencingEpoch &&
		lease.Epoch == attempt.FenceEpoch &&
		lease.Epoch == taskRow.FencingEpoch &&
		taskRow.CurrentAttemptID.Valid && taskRow.CurrentAttemptID.UUID == attempt.ID &&
		lease.ExpiresAt.Valid && lease.ExpiresAt.Time.After(now) &&
		daemon.CurrentIncarnationID.Valid && daemon.CurrentIncarnationID.UUID == attempt.IncarnationID &&
		attempt.IncarnationID == existing.IncarnationID &&
		(taskStatus == task.StatusLeased || taskStatus == task.StatusRunning || taskStatus == task.StatusCancelling)
	if !leaseActive {
		return nil, expired()
	}

	// Any change to the active task status / cancel intent must be evaluated
	// against the recorded task row; a cancelling task (or cancel_requested_at
	// set) returns the same lease fields with cancel_requested=true and does
	// not grant start authorization.
	cancelRequested := taskStatus == task.StatusCancelling || taskRow.CancelRequestedAt.Valid
	reportedStatus := taskStatus
	if cancelRequested {
		reportedStatus = task.StatusCancelling
	}

	// Only an active replay needs the token recomputed using the lease's
	// recorded key_version; a removed key yields CLAIM_REPLAY_UNAVAILABLE.
	if !s.Tokens.HasKeyVersion(int(lease.KeyVersion)) {
		return nil, NewError(409, CodeClaimReplayUnavailable,
			"lease key version is no longer configured", expiredDetails(taskRow, attempt, existing))
	}
	token, err := s.Tokens.Derive(int(lease.KeyVersion), taskRow.ID, attempt.ID, req.DaemonID, lease.Epoch)
	if err != nil {
		return nil, InternalError(fmt.Errorf("rederive lease token: %w", err))
	}
	if !LeaseTokenHashMatches(lease.TokenHash, token) {
		return nil, InternalError(errors.New("rederived lease token does not match stored hash"))
	}
	if !leaseTokenHashMatchesAttempt(attempt.LeaseTokenHash, token) ||
		int32(lease.KeyVersion) != attempt.LeaseKeyVersion {
		return nil, InternalError(errors.New("lease and attempt token metadata disagree"))
	}
	return &ClaimOutcome{
		Status: 200,
		Lease: &ClaimedLease{
			TaskID:            taskRow.ID,
			AttemptID:         attempt.ID,
			AttemptNo:         attempt.AttemptNo,
			Epoch:             lease.Epoch,
			ExpiresAt:         lease.ExpiresAt.Time,
			Token:             token,
			Provider:          taskRow.Provider,
			RepoURL:           taskRow.RepoUrl,
			Ref:               taskRow.Ref,
			InstructionSHA256: taskRow.InstructionSha256,
			CancelRequested:   cancelRequested,
			TaskStatus:        reportedStatus,
		},
	}, nil
}

func leaseTokenHashMatchesAttempt(stored []byte, token string) bool {
	if len(stored) == 0 {
		return false
	}
	return subtle.ConstantTimeCompare(stored, LeaseTokenHash(token)) == 1
}

func settledDetails(taskRow store.Task, attempt store.Attempt) map[string]any {
	details := map[string]any{
		"task_id":        taskRow.ID.String(),
		"attempt_id":     attempt.ID.String(),
		"attempt_status": attempt.Status,
		"task_status":    taskRow.Status,
	}
	if taskRow.ErrorCode.Valid {
		details["error_code"] = taskRow.ErrorCode.String
	} else if attempt.ErrorCode.Valid {
		details["error_code"] = attempt.ErrorCode.String
	}
	return details
}

func expiredDetails(taskRow store.Task, attempt store.Attempt, existing store.ClaimRequest) map[string]any {
	return map[string]any{
		"task_id":        taskRow.ID.String(),
		"attempt_id":     attempt.ID.String(),
		"attempt_status": attempt.Status,
		"task_status":    taskRow.Status,
		"fencing_epoch":  existing.FencingEpoch,
	}
}

// loadVerifiedDaemon loads the Daemon row read-only and validates its
// identity and status. The Claim write path uses it before 204 short-circuits
// and the replay snapshot uses it before the replay matrix; the write path
// still re-verifies under the Daemon row lock in claimNew.
func loadVerifiedDaemon(ctx context.Context, q *store.Queries, daemonID string, incarnationID uuid.UUID) (store.Daemon, error) {
	daemon, err := q.GetDaemonByID(ctx, daemonID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return store.Daemon{}, NewError(409, CodeDaemonNotRegistered, "daemon is not registered", nil)
		}
		return store.Daemon{}, fmt.Errorf("load daemon %q: %w", daemonID, err)
	}
	if err := verifyDaemonIdentity(daemon, incarnationID); err != nil {
		return store.Daemon{}, err
	}
	return daemon, nil
}

// verifyDaemonIdentity checks the Daemon row against a Claim request
// (design D3/D12, task 4.5). A daemon without a registered incarnation is
// DAEMON_NOT_REGISTERED; quarantined and draining daemons are distinct 409
// errors; a request incarnation that is not the current registration is
// STALE_INCARNATION. Claim's write path MUST hold the Daemon row lock and
// roll back the whole transaction when this returns an error; the replay path
// may call it read-only inside its snapshot.
func verifyDaemonIdentity(daemon store.Daemon, incarnationID uuid.UUID) error {
	if !daemon.CurrentIncarnationID.Valid {
		return NewError(409, CodeDaemonNotRegistered, "daemon has no registered incarnation", nil)
	}
	switch daemon.Status {
	case "quarantined":
		return NewError(409, CodeDaemonQuarantined, "daemon is quarantined", nil)
	case "draining":
		return NewError(409, CodeDaemonDraining, "daemon is draining and cannot claim new leases", nil)
	case "active":
		// checked below
	default:
		return InternalError(fmt.Errorf("daemon %q has invalid status %q", daemon.ID, daemon.Status))
	}
	if daemon.CurrentIncarnationID.UUID != incarnationID {
		return NewError(409, CodeStaleIncarnation,
			"incarnation_id does not match the daemon's current registration", nil)
	}
	return nil
}
