package events

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/emmansun/execyra/internal/store"
)

// AppendParams are the inputs for Append.
type AppendParams struct {
	TaskID uuid.UUID
	// AttemptID is required for attempt-level kinds, forbidden for task-level
	// kinds and optional for task.cancelled (design D13).
	AttemptID *uuid.UUID
	Kind      Kind
	Payload   Payload
}

// Append validates and writes one server-generated audit event inside tx,
// allocating the next per-task task_seq via tasks.event_seq (design D13/D17).
// It locks the Task row (and the Attempt row when the event carries one) in
// the design D17 lock order, verifies the Attempt belongs to TaskID, and only
// then allocates task_seq and inserts the event. Every validation failure
// returns before task_seq is allocated; the event and the caller's state
// transition commit or roll back atomically.
func Append(ctx context.Context, tx pgx.Tx, params AppendParams) (store.Event, error) {
	if tx == nil {
		return store.Event{}, errors.New("events: transaction is required")
	}
	if params.TaskID == uuid.Nil {
		return store.Event{}, errors.New("events: task_id is required")
	}
	req, err := params.Kind.AttemptRequirement()
	if err != nil {
		return store.Event{}, err
	}
	var attemptID uuid.NullUUID
	switch req {
	case AttemptRequired:
		if params.AttemptID == nil || *params.AttemptID == uuid.Nil {
			return store.Event{}, fmt.Errorf("events: kind %q requires attempt_id", params.Kind)
		}
		attemptID = uuid.NullUUID{UUID: *params.AttemptID, Valid: true}
	case AttemptForbidden:
		if params.AttemptID != nil {
			return store.Event{}, fmt.Errorf("events: kind %q forbids attempt_id", params.Kind)
		}
	case AttemptOptional:
		if params.AttemptID != nil {
			if *params.AttemptID == uuid.Nil {
				return store.Event{}, fmt.Errorf("events: kind %q attempt_id must not be nil UUID", params.Kind)
			}
			attemptID = uuid.NullUUID{UUID: *params.AttemptID, Valid: true}
		}
	}

	data, err := Marshal(params.Kind, params.Payload)
	if err != nil {
		return store.Event{}, err
	}

	// The typed payload must describe the same Task/Attempt the event row is
	// filed under, so payload and columns can never disagree.
	var ref struct {
		TaskID    string `json:"task_id"`
		AttemptID string `json:"attempt_id"`
	}
	if err := json.Unmarshal(data, &ref); err != nil {
		return store.Event{}, fmt.Errorf("events: decode %s payload reference: %w", params.Kind, err)
	}
	if ref.TaskID != params.TaskID.String() {
		return store.Event{}, fmt.Errorf("events: payload task_id %q does not match Append task %s", ref.TaskID, params.TaskID)
	}
	if !attemptID.Valid {
		if ref.AttemptID != "" {
			return store.Event{}, fmt.Errorf("events: %s payload carries attempt_id %q but Append has no attempt", params.Kind, ref.AttemptID)
		}
	} else if ref.AttemptID != attemptID.UUID.String() {
		return store.Event{}, fmt.Errorf("events: %s payload attempt_id %q does not match Append attempt %s", params.Kind, ref.AttemptID, attemptID.UUID)
	}

	q := store.New(tx)
	if _, err := q.LockTaskByID(ctx, params.TaskID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return store.Event{}, fmt.Errorf("events: lock task %s: %w", params.TaskID, store.ErrTaskNotFound)
		}
		return store.Event{}, fmt.Errorf("events: lock task %s: %w", params.TaskID, err)
	}
	if attemptID.Valid {
		att, err := q.LockAttemptByID(ctx, attemptID.UUID)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return store.Event{}, fmt.Errorf("events: lock attempt %s: %w", attemptID.UUID, store.ErrAttemptNotFound)
			}
			return store.Event{}, fmt.Errorf("events: lock attempt %s: %w", attemptID.UUID, err)
		}
		if att.TaskID != params.TaskID {
			return store.Event{}, fmt.Errorf("events: attempt %s belongs to task %s, not %s", attemptID.UUID, att.TaskID, params.TaskID)
		}
	}

	seq, err := store.AllocateTaskSeq(ctx, tx, params.TaskID)
	if err != nil {
		return store.Event{}, err
	}
	ev, err := q.InsertEvent(ctx, store.InsertEventParams{
		TaskID:    params.TaskID,
		AttemptID: attemptID,
		TaskSeq:   seq,
		DaemonSeq: pgtype.Int8{}, // server-generated events have no daemon_seq
		Kind:      string(params.Kind),
		Payload:   data,
	})
	if err != nil {
		return store.Event{}, fmt.Errorf("insert task %s event (kind %s task_seq %d): %w", params.TaskID, params.Kind, seq, err)
	}
	return ev, nil
}
