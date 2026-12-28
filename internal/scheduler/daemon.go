package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/emmansun/execyra/internal/store"
)

// DaemonRegisterRequest is the input for POST /internal/daemons/register
// service logic (design D12, task 4.5). DaemonID is derived from the
// authenticated credential; DaemonIDAssertion is the optional daemon_id sent
// in the request body and must match it.
type DaemonRegisterRequest struct {
	DaemonID          string
	DaemonIDAssertion string
	IncarnationID     uuid.UUID
	Version           string
	Capabilities      json.RawMessage
}

// DaemonService implements daemon registration and identity checks.
type DaemonService struct {
	DB    store.Beginner
	Retry TxRetryOptions
}

// Register converges the Daemon row to the registering incarnation:
//   - daemon_id mismatch with the authenticated credential is 403
//     DAEMON_IDENTITY_MISMATCH;
//   - the Daemon row is locked FOR UPDATE for the whole transaction;
//   - a quarantined daemon is rejected with 409 DAEMON_QUARANTINED;
//   - re-registering the same incarnation is idempotent 200 (refreshes
//     last_seen_at, version and capabilities; preserves registered_at and
//     current_incarnation_id);
//   - a new incarnation atomically takes over current_incarnation_id,
//     version, capabilities and registered_at/last_seen_at.
func (s *DaemonService) Register(ctx context.Context, req DaemonRegisterRequest) (store.Daemon, error) {
	if s.DB == nil {
		return store.Daemon{}, InternalError(errors.New("daemon service is not configured"))
	}
	if req.DaemonIDAssertion != "" && req.DaemonIDAssertion != req.DaemonID {
		return store.Daemon{}, NewError(403, CodeDaemonIdentityMismatch,
			"daemon_id in request does not match authenticated daemon", nil)
	}
	if strings.TrimSpace(req.DaemonID) == "" {
		return store.Daemon{}, NewError(422, CodeInvalidRequest, "daemon_id is required", nil)
	}
	if req.IncarnationID == uuid.Nil {
		return store.Daemon{}, NewError(422, CodeInvalidRequest, "incarnation_id is required", nil)
	}
	caps, err := CanonicalCapabilities(req.Capabilities)
	if err != nil {
		return store.Daemon{}, NewError(422, CodeInvalidRequest, "capabilities must be a JSON object: "+err.Error(), nil)
	}

	var result store.Daemon
	err = RunTxWithRetry(ctx, s.DB, s.Retry, func(tx pgx.Tx) error {
		q := store.New(tx)
		if err := q.InsertDaemonIfMissing(ctx, req.DaemonID); err != nil {
			return fmt.Errorf("insert daemon if missing: %w", err)
		}
		daemon, err := q.LockDaemonByID(ctx, req.DaemonID)
		if err != nil {
			return fmt.Errorf("lock daemon %q: %w", req.DaemonID, err)
		}
		if daemon.Status == "quarantined" {
			return NewError(409, CodeDaemonQuarantined, "daemon is quarantined", nil)
		}
		switch daemon.Status {
		case "active", "draining":
		default:
			return InternalError(fmt.Errorf("daemon %q has invalid status %q", daemon.ID, daemon.Status))
		}

		nowRow, err := q.GetDatabaseClock(ctx)
		if err != nil {
			return fmt.Errorf("read database clock for register: %w", err)
		}
		if !nowRow.Valid {
			return errors.New("read database clock for register: invalid timestamp")
		}
		decisionTime := nowRow.Time

		if daemon.CurrentIncarnationID.Valid && daemon.CurrentIncarnationID.UUID == req.IncarnationID {
			refreshed, err := q.RefreshDaemonRegistration(ctx, store.RefreshDaemonRegistrationParams{
				Version:      req.Version,
				Capabilities: caps,
				LastSeenAt:   pgtype.Timestamptz{Time: decisionTime, Valid: true},
				ID:           req.DaemonID,
			})
			if err != nil {
				return fmt.Errorf("refresh daemon registration for %q: %w", req.DaemonID, err)
			}
			result = refreshed
			return nil
		}

		updated, err := q.UpdateDaemonRegistration(ctx, store.UpdateDaemonRegistrationParams{
			Version:              req.Version,
			Capabilities:         caps,
			CurrentIncarnationID: uuid.NullUUID{UUID: req.IncarnationID, Valid: true},
			RegisteredAt:         pgtype.Timestamptz{Time: decisionTime, Valid: true},
			ID:                   req.DaemonID,
		})
		if err != nil {
			return fmt.Errorf("update daemon registration for %q: %w", req.DaemonID, err)
		}
		result = updated
		return nil
	})
	if err != nil {
		return store.Daemon{}, err
	}
	return result, nil
}
