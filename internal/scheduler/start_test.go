package scheduler

import (
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/emmansun/execyra/internal/events"
	"github.com/emmansun/execyra/internal/task"
)

func TestStartTransitionsAndIsIdempotent(t *testing.T) {
	f := setupClaimedFixture(t, time.Minute)
	svc := &StartService{DB: f.db.Pool}

	outcome, err := svc.Start(f.ctx, startRequestFromFixture(f))
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	if outcome.Idempotent {
		t.Fatal("first Start reported Idempotent")
	}
	if outcome.TaskID != f.taskID || outcome.AttemptID != f.lease.AttemptID ||
		outcome.AttemptNo != 1 || outcome.Epoch != f.lease.Epoch {
		t.Fatalf("Start outcome = %+v", outcome)
	}
	if outcome.TaskStatus != task.StatusRunning || outcome.AttemptStatus != task.AttemptRunning {
		t.Fatalf("Start statuses = %s/%s, want running/running", outcome.TaskStatus, outcome.AttemptStatus)
	}
	if outcome.StartedAt.IsZero() {
		t.Fatal("Start outcome StartedAt is zero")
	}

	taskRow := getTaskRow(t, f.ctx, f.db, f.taskID)
	if taskRow.Status != string(task.StatusRunning) || taskRow.Version != 3 ||
		!taskRow.CurrentAttemptID.Valid || taskRow.CurrentAttemptID.UUID != f.lease.AttemptID {
		t.Fatalf("task after Start = status %s version %d attempt %+v, want running/3/%s",
			taskRow.Status, taskRow.Version, taskRow.CurrentAttemptID, f.lease.AttemptID)
	}
	if taskRow.FencingEpoch != 1 {
		t.Fatalf("task fencing_epoch = %d, want 1", taskRow.FencingEpoch)
	}
	attemptRow := getAttemptRow(t, f.ctx, f.db, f.lease.AttemptID)
	if attemptRow.Status != string(task.AttemptRunning) || !attemptRow.StartedAt.Valid ||
		!attemptRow.StartedAt.Time.Equal(outcome.StartedAt) {
		t.Fatalf("attempt after Start = status %s started_at %+v, want running/%v",
			attemptRow.Status, attemptRow.StartedAt, outcome.StartedAt)
	}
	evs := listTaskEvents(t, f.ctx, f.db, f.taskID)
	if len(evs) != 2 || evs[0].Kind != string(events.KindTaskLeased) || evs[1].Kind != string(events.KindTaskStarted) {
		t.Fatalf("events = %d, want task.leased then task.started", len(evs))
	}
	if !evs[1].AttemptID.Valid || evs[1].AttemptID.UUID != f.lease.AttemptID {
		t.Fatalf("task.started attempt_id = %+v, want %s", evs[1].AttemptID, f.lease.AttemptID)
	}
	payload := eventPayloadMap(t, evs[1])
	requireDetailString(t, payload, "attempt_id", f.lease.AttemptID.String())
	requireDetailString(t, payload, "daemon_id", claimTestDaemonID)
	requireDetailString(t, payload, "from_status", "leased")
	requireDetailString(t, payload, "to_status", "running")
	requireDetailString(t, payload, "attempt_status", "running")
	requirePayloadNumber(t, payload, "attempt_no", 1)

	// Repeating Start on the now-running attempt is an idempotent 200 with no
	// additional writes or events.
	replay, err := svc.Start(f.ctx, startRequestFromFixture(f))
	if err != nil {
		t.Fatalf("second Start: %v", err)
	}
	if !replay.Idempotent {
		t.Fatal("second Start did not report Idempotent")
	}
	if replay.AttemptID != outcome.AttemptID || replay.AttemptNo != outcome.AttemptNo ||
		replay.Epoch != outcome.Epoch || replay.TaskStatus != task.StatusRunning ||
		replay.AttemptStatus != task.AttemptRunning || !replay.StartedAt.Equal(outcome.StartedAt) {
		t.Fatalf("idempotent Start outcome = %+v, want original %+v", replay, outcome)
	}
	if n := countRows(t, f.ctx, f.db, "events"); n != 2 {
		t.Fatalf("events = %d after idempotent Start, want 2", n)
	}
	if taskRow := getTaskRow(t, f.ctx, f.db, f.taskID); taskRow.Version != 3 {
		t.Fatalf("task version = %d after idempotent Start, want 3", taskRow.Version)
	}
	f.db.AssertQuotaInvariants(t, f.ctx)
}

func TestStartRejectedWhenCancelRequested(t *testing.T) {
	t.Run("task status cancelling", func(t *testing.T) {
		f := setupClaimedFixture(t, time.Minute)
		markTaskCancellingDirect(t, f.ctx, f.db, f.taskID)

		outcome, err := (&StartService{DB: f.db.Pool}).Start(f.ctx, startRequestFromFixture(f))
		if outcome != nil {
			t.Fatalf("Start outcome = %+v, want nil", outcome)
		}
		requireSchedulerError(t, err, 409, CodeCancellationRequested)
		taskRow := getTaskRow(t, f.ctx, f.db, f.taskID)
		if taskRow.Status != string(task.StatusCancelling) || taskRow.Version != 3 {
			t.Fatalf("task = %s version %d, want unchanged cancelling/3", taskRow.Status, taskRow.Version)
		}
		if attemptRow := getAttemptRow(t, f.ctx, f.db, f.lease.AttemptID); attemptRow.Status != string(task.AttemptLeased) || attemptRow.StartedAt.Valid {
			t.Fatalf("attempt = %s started_at %+v, want unchanged leased", attemptRow.Status, attemptRow.StartedAt)
		}
		if n := countRows(t, f.ctx, f.db, "events"); n != 1 {
			t.Fatalf("events = %d, want 1", n)
		}
	})

	t.Run("cancel_requested_at only", func(t *testing.T) {
		f := setupClaimedFixture(t, time.Minute)
		if _, err := f.db.Pool.Exec(f.ctx,
			`UPDATE tasks SET cancel_requested_at = clock_timestamp() WHERE id = $1`, f.taskID); err != nil {
			t.Fatalf("set cancel_requested_at: %v", err)
		}
		outcome, err := (&StartService{DB: f.db.Pool}).Start(f.ctx, startRequestFromFixture(f))
		if outcome != nil {
			t.Fatalf("Start outcome = %+v, want nil", outcome)
		}
		requireSchedulerError(t, err, 409, CodeCancellationRequested)
		taskRow := getTaskRow(t, f.ctx, f.db, f.taskID)
		if taskRow.Status != string(task.StatusLeased) || taskRow.Version != 2 {
			t.Fatalf("task = %s version %d, want unchanged leased/2", taskRow.Status, taskRow.Version)
		}
		if n := countRows(t, f.ctx, f.db, "events"); n != 1 {
			t.Fatalf("events = %d, want 1", n)
		}
	})

	t.Run("already running with cancel intent", func(t *testing.T) {
		f := setupClaimedFixture(t, time.Minute)
		startClaimedAttempt(t, f)
		markTaskCancellingDirect(t, f.ctx, f.db, f.taskID)

		outcome, err := (&StartService{DB: f.db.Pool}).Start(f.ctx, startRequestFromFixture(f))
		if outcome != nil {
			t.Fatalf("Start outcome = %+v, want nil (cancel intent precedes idempotency)", outcome)
		}
		requireSchedulerError(t, err, 409, CodeCancellationRequested)
		if n := countRows(t, f.ctx, f.db, "events"); n != 2 {
			t.Fatalf("events = %d, want 2", n)
		}
	})
}

func TestStartRejectsStaleOrExpiredLease(t *testing.T) {
	cases := []struct {
		name       string
		wantStatus int
		wantCode   string
		arrange    func(t *testing.T, f *claimedFixture, req *StartRequest)
	}{
		{
			name: "expired lease", wantStatus: 409, wantCode: CodeStaleLease,
			arrange: func(t *testing.T, f *claimedFixture, _ *StartRequest) {
				expireLeaseDirect(t, f.ctx, f.db, f.taskID)
			},
		},
		{
			name: "wrong token", wantStatus: 409, wantCode: CodeStaleLease,
			arrange: func(_ *testing.T, _ *claimedFixture, req *StartRequest) { req.Token = "k1.invalid" },
		},
		{
			name: "wrong epoch", wantStatus: 409, wantCode: CodeStaleLease,
			arrange: func(_ *testing.T, _ *claimedFixture, req *StartRequest) { req.Epoch++ },
		},
		{
			name: "wrong incarnation", wantStatus: 409, wantCode: CodeStaleIncarnation,
			arrange: func(_ *testing.T, _ *claimedFixture, req *StartRequest) { req.IncarnationID = uuid.New() },
		},
		{
			name: "superseded incarnation", wantStatus: 409, wantCode: CodeStaleIncarnation,
			arrange: func(t *testing.T, f *claimedFixture, _ *StartRequest) {
				registerClaimDaemon(t, f.ctx, f.db, claimTestDaemonID, uuid.New())
			},
		},
		{
			name: "quarantined daemon", wantStatus: 409, wantCode: CodeDaemonQuarantined,
			arrange: func(t *testing.T, f *claimedFixture, _ *StartRequest) {
				if _, err := f.db.Pool.Exec(f.ctx,
					`UPDATE daemons SET status = 'quarantined' WHERE id = $1`, claimTestDaemonID); err != nil {
					t.Fatalf("quarantine daemon: %v", err)
				}
			},
		},
		{
			name: "unregistered daemon", wantStatus: 409, wantCode: CodeDaemonNotRegistered,
			arrange: func(_ *testing.T, _ *claimedFixture, req *StartRequest) { req.DaemonID = "ghost-daemon" },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := setupClaimedFixture(t, time.Minute)
			req := startRequestFromFixture(f)
			tc.arrange(t, f, &req)

			outcome, err := (&StartService{DB: f.db.Pool}).Start(f.ctx, req)
			if outcome != nil {
				t.Fatalf("Start outcome = %+v, want nil", outcome)
			}
			requireSchedulerError(t, err, tc.wantStatus, tc.wantCode)
			if n := countRows(t, f.ctx, f.db, "events"); n != 1 {
				t.Fatalf("events = %d, want 1", n)
			}
			taskRow := getTaskRow(t, f.ctx, f.db, f.taskID)
			if taskRow.Status != string(task.StatusLeased) || taskRow.Version != 2 {
				t.Fatalf("task = %s version %d, want unchanged leased/2", taskRow.Status, taskRow.Version)
			}
			attemptRow := getAttemptRow(t, f.ctx, f.db, f.lease.AttemptID)
			if attemptRow.Status != string(task.AttemptLeased) || attemptRow.StartedAt.Valid {
				t.Fatalf("attempt = %s started_at %+v, want unchanged leased", attemptRow.Status, attemptRow.StartedAt)
			}
		})
	}
}

func TestStartRejectsInvalidRequest(t *testing.T) {
	f := setupClaimedFixture(t, time.Minute)
	req := startRequestFromFixture(f)
	req.Token = " "

	outcome, err := (&StartService{DB: f.db.Pool}).Start(f.ctx, req)
	if outcome != nil {
		t.Fatalf("Start outcome = %+v, want nil", outcome)
	}
	requireSchedulerError(t, err, 422, CodeInvalidRequest)
	if n := countRows(t, f.ctx, f.db, "events"); n != 1 {
		t.Fatalf("events = %d, want 1", n)
	}
}
