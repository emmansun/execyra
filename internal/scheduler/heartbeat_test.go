package scheduler

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/emmansun/execyra/internal/task"
)

func TestHeartbeatExtendsLease(t *testing.T) {
	t.Run("leased attempt", func(t *testing.T) {
		f := setupClaimedFixture(t, time.Minute)
		svc := &HeartbeatService{DB: f.db.Pool, LeaseTTL: 2 * time.Minute}
		daemonBefore := getDaemonRow(t, f.ctx, f.db, claimTestDaemonID)

		outcome, err := svc.Heartbeat(f.ctx, heartbeatRequestFromFixture(f))
		if err != nil {
			t.Fatalf("Heartbeat: %v", err)
		}
		if outcome.TaskID != f.taskID || outcome.AttemptID != f.lease.AttemptID {
			t.Fatalf("outcome identity = %s/%s, want %s/%s",
				outcome.TaskID, outcome.AttemptID, f.taskID, f.lease.AttemptID)
		}
		if outcome.CancelRequested || outcome.TaskStatus != task.StatusLeased {
			t.Fatalf("cancel/status = %v/%s, want false/leased", outcome.CancelRequested, outcome.TaskStatus)
		}
		if !outcome.ExpiresAt.After(f.lease.ExpiresAt) {
			t.Fatalf("expires_at = %v, want after original %v", outcome.ExpiresAt, f.lease.ExpiresAt)
		}
		leaseRow, found := getLeaseRow(t, f.ctx, f.db, f.taskID)
		if !found {
			t.Fatal("lease row missing after heartbeat")
		}
		if !leaseRow.ExpiresAt.Valid || !leaseRow.ExpiresAt.Time.Equal(outcome.ExpiresAt) {
			t.Fatalf("lease.expires_at = %v, want %v", leaseRow.ExpiresAt.Time, outcome.ExpiresAt)
		}
		if !leaseRow.HeartbeatAt.Valid {
			t.Fatal("lease.heartbeat_at is NULL")
		}
		if got := leaseRow.ExpiresAt.Time.Sub(leaseRow.HeartbeatAt.Time); got != 2*time.Minute {
			t.Fatalf("expires_at - heartbeat_at = %v, want TTL 2m", got)
		}
		if leaseRow.HeartbeatAt.Time.Before(daemonBefore.LastSeenAt.Time) {
			t.Fatalf("heartbeat_at %v before daemon last_seen_at %v", leaseRow.HeartbeatAt.Time, daemonBefore.LastSeenAt.Time)
		}
		daemonAfter := getDaemonRow(t, f.ctx, f.db, claimTestDaemonID)
		if !daemonAfter.LastSeenAt.Valid || !daemonAfter.LastSeenAt.Time.Equal(leaseRow.HeartbeatAt.Time) {
			t.Fatalf("daemon.last_seen_at = %v, want %v", daemonAfter.LastSeenAt.Time, leaseRow.HeartbeatAt.Time)
		}
		if taskRow := getTaskRow(t, f.ctx, f.db, f.taskID); taskRow.Version != 2 || taskRow.Status != string(task.StatusLeased) {
			t.Fatalf("task after heartbeat = %s version %d, want unchanged leased/2", taskRow.Status, taskRow.Version)
		}
		if n := countRows(t, f.ctx, f.db, "events"); n != 1 {
			t.Fatalf("events = %d, want 1 (heartbeat writes no event)", n)
		}
		f.db.AssertQuotaInvariants(t, f.ctx)
	})

	t.Run("running attempt", func(t *testing.T) {
		f := setupClaimedFixture(t, time.Minute)
		startClaimedAttempt(t, f)
		svc := &HeartbeatService{DB: f.db.Pool, LeaseTTL: 2 * time.Minute}

		outcome, err := svc.Heartbeat(f.ctx, heartbeatRequestFromFixture(f))
		if err != nil {
			t.Fatalf("Heartbeat: %v", err)
		}
		if outcome.CancelRequested || outcome.TaskStatus != task.StatusRunning {
			t.Fatalf("cancel/status = %v/%s, want false/running", outcome.CancelRequested, outcome.TaskStatus)
		}
		if !outcome.ExpiresAt.After(f.lease.ExpiresAt) {
			t.Fatalf("expires_at = %v, want after original %v", outcome.ExpiresAt, f.lease.ExpiresAt)
		}
		if n := countRows(t, f.ctx, f.db, "events"); n != 2 {
			t.Fatalf("events = %d, want 2", n)
		}
	})
}

func TestHeartbeatReportsCancelRequested(t *testing.T) {
	f := setupClaimedFixture(t, time.Minute)
	markTaskCancellingDirect(t, f.ctx, f.db, f.taskID)
	svc := &HeartbeatService{DB: f.db.Pool, LeaseTTL: 2 * time.Minute}

	outcome, err := svc.Heartbeat(f.ctx, heartbeatRequestFromFixture(f))
	if err != nil {
		t.Fatalf("Heartbeat: %v", err)
	}
	if !outcome.CancelRequested || outcome.TaskStatus != task.StatusCancelling {
		t.Fatalf("cancel/status = %v/%s, want true/cancelling", outcome.CancelRequested, outcome.TaskStatus)
	}
	if !outcome.ExpiresAt.After(f.lease.ExpiresAt) {
		t.Fatalf("expires_at = %v, want renewed lease", outcome.ExpiresAt)
	}
	if n := countRows(t, f.ctx, f.db, "events"); n != 1 {
		t.Fatalf("events = %d, want 1", n)
	}
}

func TestHeartbeatAllowsDrainingDaemon(t *testing.T) {
	f := setupClaimedFixture(t, time.Minute)
	if _, err := f.db.Pool.Exec(f.ctx, `UPDATE daemons SET status = 'draining' WHERE id = $1`, claimTestDaemonID); err != nil {
		t.Fatalf("set daemon draining: %v", err)
	}
	svc := &HeartbeatService{DB: f.db.Pool, LeaseTTL: 2 * time.Minute}
	if _, err := svc.Heartbeat(f.ctx, heartbeatRequestFromFixture(f)); err != nil {
		t.Fatalf("Heartbeat on draining daemon: %v", err)
	}
}

func TestHeartbeatRejectsInvalidOwnership(t *testing.T) {
	cases := []struct {
		name       string
		wantStatus int
		wantCode   string
		arrange    func(t *testing.T, f *claimedFixture, req *HeartbeatRequest)
	}{
		{
			name: "wrong token", wantStatus: 409, wantCode: CodeStaleLease,
			arrange: func(_ *testing.T, _ *claimedFixture, req *HeartbeatRequest) { req.Token = "k1.invalid" },
		},
		{
			name: "wrong epoch", wantStatus: 409, wantCode: CodeStaleLease,
			arrange: func(_ *testing.T, _ *claimedFixture, req *HeartbeatRequest) { req.Epoch++ },
		},
		{
			name: "expired lease", wantStatus: 409, wantCode: CodeStaleLease,
			arrange: func(t *testing.T, f *claimedFixture, _ *HeartbeatRequest) {
				expireLeaseDirect(t, f.ctx, f.db, f.taskID)
			},
		},
		{
			name: "wrong incarnation", wantStatus: 409, wantCode: CodeStaleIncarnation,
			arrange: func(_ *testing.T, _ *claimedFixture, req *HeartbeatRequest) { req.IncarnationID = uuid.New() },
		},
		{
			name: "quarantined daemon", wantStatus: 409, wantCode: CodeDaemonQuarantined,
			arrange: func(t *testing.T, f *claimedFixture, _ *HeartbeatRequest) {
				if _, err := f.db.Pool.Exec(f.ctx, `UPDATE daemons SET status = 'quarantined' WHERE id = $1`, claimTestDaemonID); err != nil {
					t.Fatalf("quarantine daemon: %v", err)
				}
			},
		},
		{
			name: "unregistered daemon", wantStatus: 409, wantCode: CodeDaemonNotRegistered,
			arrange: func(_ *testing.T, _ *claimedFixture, req *HeartbeatRequest) { req.DaemonID = "ghost-daemon" },
		},
		{
			name: "unknown attempt", wantStatus: 409, wantCode: CodeStaleLease,
			arrange: func(_ *testing.T, _ *claimedFixture, req *HeartbeatRequest) { req.AttemptID = uuid.New() },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := setupClaimedFixture(t, time.Minute)
			req := heartbeatRequestFromFixture(f)
			tc.arrange(t, f, &req)
			beforeLease, found := getLeaseRow(t, f.ctx, f.db, f.taskID)
			if !found {
				t.Fatal("lease missing before rejected heartbeat")
			}
			svc := &HeartbeatService{DB: f.db.Pool, LeaseTTL: 2 * time.Minute}
			outcome, err := svc.Heartbeat(f.ctx, req)
			if outcome != nil {
				t.Fatalf("Heartbeat outcome = %+v, want nil", outcome)
			}
			requireSchedulerError(t, err, tc.wantStatus, tc.wantCode)
			if n := countRows(t, f.ctx, f.db, "events"); n != 1 {
				t.Fatalf("events = %d, want 1 after rejected heartbeat", n)
			}
			leaseRow, found := getLeaseRow(t, f.ctx, f.db, f.taskID)
			if !found {
				t.Fatal("lease missing after rejected heartbeat")
			}
			if !leaseRow.ExpiresAt.Time.Equal(beforeLease.ExpiresAt.Time) ||
				!leaseRow.HeartbeatAt.Time.Equal(beforeLease.HeartbeatAt.Time) {
				t.Fatalf("lease = expires_at %v heartbeat_at %v, want unchanged %v/%v",
					leaseRow.ExpiresAt.Time, leaseRow.HeartbeatAt.Time, beforeLease.ExpiresAt.Time, beforeLease.HeartbeatAt.Time)
			}
			if taskRow := getTaskRow(t, f.ctx, f.db, f.taskID); taskRow.Status != string(task.StatusLeased) || taskRow.Version != 2 {
				t.Fatalf("task after rejected heartbeat = %s version %d, want leased/2", taskRow.Status, taskRow.Version)
			}
		})
	}
}

func TestHeartbeatLockWaitCrossesExpiryRejected(t *testing.T) {
	const ttl = 400 * time.Millisecond
	f := setupClaimedFixture(t, ttl)
	svc := &HeartbeatService{DB: f.db.Pool, LeaseTTL: time.Minute}

	conn := f.db.Conn(t)
	lockTx, err := conn.Begin(f.ctx)
	if err != nil {
		t.Fatalf("begin lock tx: %v", err)
	}
	defer func() { _ = lockTx.Rollback(f.ctx) }()
	var lockedID uuid.UUID
	if err := lockTx.QueryRow(f.ctx, `SELECT id FROM tasks WHERE id = $1 FOR UPDATE`, f.taskID).Scan(&lockedID); err != nil {
		t.Fatalf("lock task row: %v", err)
	}

	type result struct {
		outcome *HeartbeatOutcome
		err     error
	}
	done := make(chan result, 1)
	heartbeatCtx, cancel := context.WithTimeout(f.ctx, 15*time.Second)
	defer cancel()
	go func() {
		outcome, err := svc.Heartbeat(heartbeatCtx, heartbeatRequestFromFixture(f))
		done <- result{outcome: outcome, err: err}
	}()

	waitForBlockedLock(t, f.ctx, f.db, "tasks")
	time.Sleep(ttl + 150*time.Millisecond)
	if err := lockTx.Rollback(f.ctx); err != nil {
		t.Fatalf("release task row lock: %v", err)
	}

	select {
	case res := <-done:
		if res.outcome != nil {
			t.Fatalf("Heartbeat outcome = %+v, want nil", res.outcome)
		}
		requireSchedulerError(t, res.err, 409, CodeStaleLease)
	case <-time.After(5 * time.Second):
		t.Fatal("Heartbeat did not complete after releasing the task row lock")
	}
	leaseRow, found := getLeaseRow(t, f.ctx, f.db, f.taskID)
	if !found {
		t.Fatal("lease missing after expired heartbeat")
	}
	if !leaseRow.ExpiresAt.Time.Equal(f.lease.ExpiresAt) {
		t.Fatalf("lease.expires_at = %v, want unchanged %v (expiry checked after lock wait)", leaseRow.ExpiresAt.Time, f.lease.ExpiresAt)
	}
	if n := countRows(t, f.ctx, f.db, "events"); n != 1 {
		t.Fatalf("events = %d, want 1", n)
	}
}
