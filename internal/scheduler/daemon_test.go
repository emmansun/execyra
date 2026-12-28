package scheduler

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/emmansun/execyra/internal/store"
	"github.com/emmansun/execyra/internal/testkit/pg"
)

func canonicalCapabilitiesString(t *testing.T, raw []byte) string {
	t.Helper()
	canonical, err := CanonicalCapabilities(raw)
	if err != nil {
		t.Fatalf("CanonicalCapabilities(%s): %v", raw, err)
	}
	return string(canonical)
}

func TestDaemonRegisterIdentityAndIncarnationLifecycle(t *testing.T) {
	db := pg.NewMigrated(t)
	ctx := schedulerTestContext(t)
	svc := &DaemonService{DB: db.Pool}
	inc1 := uuid.New()

	created, err := svc.Register(ctx, DaemonRegisterRequest{
		DaemonID:      "daemon-1",
		IncarnationID: inc1,
		Version:       "1.0.0",
		Capabilities:  json.RawMessage(`{"b":2,"a":1}`),
	})
	if err != nil {
		t.Fatalf("initial Register: %v", err)
	}
	if created.ID != "daemon-1" || created.Status != "active" ||
		!created.CurrentIncarnationID.Valid || created.CurrentIncarnationID.UUID != inc1 ||
		created.Version != "1.0.0" {
		t.Fatalf("created daemon = %+v", created)
	}
	if got := canonicalCapabilitiesString(t, created.Capabilities); got != `{"a":1,"b":2}` {
		t.Fatalf("canonical capabilities = %s, want {\"a\":1,\"b\":2}", got)
	}
	if !created.RegisteredAt.Valid || !created.LastSeenAt.Valid {
		t.Fatalf("registered_at/last_seen_at = %v/%v, want both set", created.RegisteredAt, created.LastSeenAt)
	}

	time.Sleep(5 * time.Millisecond)

	// Re-registering the same incarnation is idempotent 200: last_seen_at,
	// version and capabilities are refreshed; registered_at and
	// current_incarnation_id are preserved.
	again, err := svc.Register(ctx, DaemonRegisterRequest{
		DaemonID:      "daemon-1",
		IncarnationID: inc1,
		Version:       "9.9.9",
		Capabilities:  json.RawMessage(`{"x":true}`),
	})
	if err != nil {
		t.Fatalf("idempotent Register: %v", err)
	}
	if again.CurrentIncarnationID.UUID != inc1 || again.Version != "9.9.9" ||
		!again.RegisteredAt.Time.Equal(created.RegisteredAt.Time) {
		t.Fatalf("idempotent register = %+v, want version 9.9.9 with preserved registered_at/incarnation", again)
	}
	if got := canonicalCapabilitiesString(t, again.Capabilities); got != `{"x":true}` {
		t.Fatalf("idempotent register capabilities = %s, want {\"x\":true}", got)
	}
	if again.LastSeenAt.Time.Before(created.LastSeenAt.Time) {
		t.Fatalf("last_seen_at went backwards: %v < %v", again.LastSeenAt.Time, created.LastSeenAt.Time)
	}

	time.Sleep(5 * time.Millisecond)

	// A new incarnation atomically takes over the registration.
	inc2 := uuid.New()
	takeover, err := svc.Register(ctx, DaemonRegisterRequest{
		DaemonID:      "daemon-1",
		IncarnationID: inc2,
		Version:       "2.0.0",
		Capabilities:  json.RawMessage(`{"c":3}`),
	})
	if err != nil {
		t.Fatalf("takeover Register: %v", err)
	}
	if !takeover.CurrentIncarnationID.Valid || takeover.CurrentIncarnationID.UUID != inc2 ||
		takeover.Version != "2.0.0" {
		t.Fatalf("takeover daemon = %+v", takeover)
	}
	if got := canonicalCapabilitiesString(t, takeover.Capabilities); got != `{"c":3}` {
		t.Fatalf("takeover capabilities = %s, want {\"c\":3}", got)
	}
	if !takeover.RegisteredAt.Time.After(created.RegisteredAt.Time) {
		t.Fatalf("takeover registered_at = %v, want after %v", takeover.RegisteredAt.Time, created.RegisteredAt.Time)
	}

	// daemon_id in the body that disagrees with the authenticated identity is
	// rejected with 403 and changes nothing.
	_, err = svc.Register(ctx, DaemonRegisterRequest{
		DaemonID:          "daemon-1",
		DaemonIDAssertion: "daemon-2",
		IncarnationID:     uuid.New(),
		Version:           "3.0.0",
	})
	requireSchedulerError(t, err, 403, CodeDaemonIdentityMismatch)

	// Input validation errors.
	_, err = svc.Register(ctx, DaemonRegisterRequest{
		DaemonID:      "daemon-1",
		IncarnationID: uuid.Nil,
	})
	requireSchedulerError(t, err, 422, CodeInvalidRequest)
	_, err = svc.Register(ctx, DaemonRegisterRequest{
		DaemonID:      " ",
		IncarnationID: uuid.New(),
	})
	requireSchedulerError(t, err, 422, CodeInvalidRequest)
	_, err = svc.Register(ctx, DaemonRegisterRequest{
		DaemonID:      "daemon-1",
		IncarnationID: uuid.New(),
		Capabilities:  json.RawMessage(`["not","object"]`),
	})
	requireSchedulerError(t, err, 422, CodeInvalidRequest)

	// Quarantined daemons cannot register or take over.
	if _, err := db.Pool.Exec(ctx, `UPDATE daemons SET status = 'quarantined' WHERE id = 'daemon-1'`); err != nil {
		t.Fatalf("quarantine daemon: %v", err)
	}
	_, err = svc.Register(ctx, DaemonRegisterRequest{
		DaemonID:      "daemon-1",
		IncarnationID: uuid.New(),
		Version:       "4.0.0",
	})
	requireSchedulerError(t, err, 409, CodeDaemonQuarantined)

	row, err := store.New(db.Pool).GetDaemonByID(ctx, "daemon-1")
	if err != nil {
		t.Fatalf("GetDaemonByID: %v", err)
	}
	if !row.CurrentIncarnationID.Valid || row.CurrentIncarnationID.UUID != inc2 || row.Version != "2.0.0" {
		t.Fatalf("daemon changed by rejected registrations: %+v", row)
	}
}

func seedClaimQuotas(t *testing.T, ctx context.Context, db *pg.DB) {
	t.Helper()
	if _, err := db.Pool.Exec(ctx, `
		INSERT INTO quotas (scope_key, "limit", in_use)
		VALUES ('global', 5, 0), ('provider:codex', 5, 0)
	`); err != nil {
		t.Fatalf("seed quotas: %v", err)
	}
}

func assertFailedClaimRolledBack(t *testing.T, ctx context.Context, db *pg.DB, taskID uuid.UUID) {
	t.Helper()
	assertTaskUntouched(t, ctx, db, taskID)
	assertNoClaimTrace(t, ctx, db)
	assertQuotaInUse(t, ctx, db, map[string]int32{"global": 0, "provider:codex": 0})
	if n := countRows(t, ctx, db, "quota_reservations"); n != 0 {
		t.Fatalf("quota_reservations = %d, want 0", n)
	}
	if err := store.VerifyQuotaInvariants(ctx, db.Pool); err != nil {
		t.Fatalf("VerifyQuotaInvariants: %v", err)
	}
}

func TestClaimDaemonIdentityAndStatusChecks(t *testing.T) {
	t.Run("identity assertion mismatch", func(t *testing.T) {
		db := pg.NewMigrated(t)
		ctx := schedulerTestContext(t)
		tokens := newTestTokenManager(t)
		incarnation := uuid.New()
		registerClaimDaemon(t, ctx, db, claimTestDaemonID, incarnation)
		taskID := insertClaimTask(t, ctx, db, "codex")
		seedClaimQuotas(t, ctx, db)

		req := baseClaimRequest(claimTestDaemonID, incarnation, "req-mismatch")
		req.DaemonIDAssertion = "other-daemon"
		svc := newClaimService(db.Pool, tokens, time.Minute)
		outcome, err := svc.Claim(ctx, req)
		if outcome != nil {
			t.Fatalf("outcome = %+v, want nil", outcome)
		}
		requireSchedulerError(t, err, 403, CodeDaemonIdentityMismatch)
		assertFailedClaimRolledBack(t, ctx, db, taskID)
	})

	t.Run("input validation", func(t *testing.T) {
		db := pg.NewMigrated(t)
		ctx := schedulerTestContext(t)
		tokens := newTestTokenManager(t)
		incarnation := uuid.New()
		registerClaimDaemon(t, ctx, db, claimTestDaemonID, incarnation)
		svc := newClaimService(db.Pool, tokens, time.Minute)

		mutations := []struct {
			name   string
			mutate func(*ClaimRequest)
		}{
			{"empty request_id", func(r *ClaimRequest) { r.RequestID = "" }},
			{"padded request_id", func(r *ClaimRequest) { r.RequestID = " req-pad " }},
			{"nil incarnation", func(r *ClaimRequest) { r.IncarnationID = uuid.Nil }},
			{"negative slots", func(r *ClaimRequest) { r.AvailableSlots = -1 }},
			{"empty provider entry", func(r *ClaimRequest) { r.Providers = []string{"codex", " "} }},
			{"non-object capabilities", func(r *ClaimRequest) { r.Capabilities = json.RawMessage(`"str"`) }},
			{"malformed capabilities", func(r *ClaimRequest) { r.Capabilities = json.RawMessage(`{`) }},
		}
		for _, tc := range mutations {
			req := baseClaimRequest(claimTestDaemonID, incarnation, "req-invalid")
			tc.mutate(&req)
			outcome, err := svc.Claim(ctx, req)
			if outcome != nil {
				t.Fatalf("%s: outcome = %+v, want nil", tc.name, outcome)
			}
			requireSchedulerError(t, err, 422, CodeInvalidRequest)
		}
	})

	daemonFailures := []struct {
		name     string
		register bool
		status   string
		claimInc func(registered uuid.UUID) uuid.UUID
		wantCode string
	}{
		{
			name:     "unregistered daemon",
			register: false,
			claimInc: func(uuid.UUID) uuid.UUID { return uuid.New() },
			wantCode: CodeDaemonNotRegistered,
		},
		{
			name:     "stale incarnation",
			register: true,
			claimInc: func(uuid.UUID) uuid.UUID { return uuid.New() },
			wantCode: CodeStaleIncarnation,
		},
		{
			name:     "draining daemon",
			register: true,
			status:   "draining",
			claimInc: func(current uuid.UUID) uuid.UUID { return current },
			wantCode: CodeDaemonDraining,
		},
		{
			name:     "draining daemon with stale incarnation",
			register: true,
			status:   "draining",
			claimInc: func(uuid.UUID) uuid.UUID { return uuid.New() },
			wantCode: CodeDaemonDraining,
		},
		{
			name:     "quarantined daemon",
			register: true,
			status:   "quarantined",
			claimInc: func(current uuid.UUID) uuid.UUID { return current },
			wantCode: CodeDaemonQuarantined,
		},
	}
	for _, tc := range daemonFailures {
		t.Run(tc.name, func(t *testing.T) {
			db := pg.NewMigrated(t)
			ctx := schedulerTestContext(t)
			tokens := newTestTokenManager(t)
			registered := uuid.New()
			if tc.register {
				registerClaimDaemon(t, ctx, db, claimTestDaemonID, registered)
				if tc.status != "" {
					if _, err := db.Pool.Exec(ctx, `UPDATE daemons SET status = $1 WHERE id = $2`, tc.status, claimTestDaemonID); err != nil {
						t.Fatalf("update daemon status: %v", err)
					}
				}
			}
			taskID := insertClaimTask(t, ctx, db, "codex")
			seedClaimQuotas(t, ctx, db)

			req := baseClaimRequest(claimTestDaemonID, tc.claimInc(registered), "req-daemon")
			svc := newClaimService(db.Pool, tokens, time.Minute)
			outcome, err := svc.Claim(ctx, req)
			if outcome != nil {
				t.Fatalf("outcome = %+v, want nil", outcome)
			}
			requireSchedulerError(t, err, 409, tc.wantCode)
			assertFailedClaimRolledBack(t, ctx, db, taskID)
		})
	}

	t.Run("registered row without current incarnation", func(t *testing.T) {
		db := pg.NewMigrated(t)
		ctx := schedulerTestContext(t)
		tokens := newTestTokenManager(t)
		if _, err := db.Pool.Exec(ctx, `INSERT INTO daemons (id, status) VALUES ($1, 'active')`, claimTestDaemonID); err != nil {
			t.Fatalf("insert daemon row: %v", err)
		}
		taskID := insertClaimTask(t, ctx, db, "codex")
		seedClaimQuotas(t, ctx, db)

		svc := newClaimService(db.Pool, tokens, time.Minute)
		outcome, err := svc.Claim(ctx, baseClaimRequest(claimTestDaemonID, uuid.New(), "req-null-incarnation"))
		if outcome != nil {
			t.Fatalf("outcome = %+v, want nil", outcome)
		}
		requireSchedulerError(t, err, 409, CodeDaemonNotRegistered)
		assertFailedClaimRolledBack(t, ctx, db, taskID)
	})
}

func TestOldIncarnationLosesOwnershipAfterTakeover(t *testing.T) {
	db := pg.NewMigrated(t)
	ctx := schedulerTestContext(t)
	tokens := newTestTokenManager(t)
	oldIncarnation := uuid.New()
	registerClaimDaemon(t, ctx, db, claimTestDaemonID, oldIncarnation)

	taskID := insertClaimTask(t, ctx, db, "codex")
	svc := newClaimService(db.Pool, tokens, time.Minute)
	oldReq := baseClaimRequest(claimTestDaemonID, oldIncarnation, "req-old")
	oldOutcome, err := svc.Claim(ctx, oldReq)
	if err != nil || oldOutcome.Status != 200 || oldOutcome.Lease == nil {
		t.Fatalf("old incarnation initial Claim = %+v, %v", oldOutcome, err)
	}

	newIncarnation := uuid.New()
	registerClaimDaemon(t, ctx, db, claimTestDaemonID, newIncarnation)

	// Old incarnation cannot obtain new leases.
	task2 := insertClaimTask(t, ctx, db, "codex")
	newReq := baseClaimRequest(claimTestDaemonID, oldIncarnation, "req-stale")
	outcome, err := svc.Claim(ctx, newReq)
	if outcome != nil {
		t.Fatalf("stale incarnation outcome = %+v, want nil", outcome)
	}
	requireSchedulerError(t, err, 409, CodeStaleIncarnation)
	assertTaskUntouched(t, ctx, db, task2)

	// Replaying the old incarnation's claim is an identity error: the old
	// incarnation is no longer current, so it gets STALE_INCARNATION and must
	// not reissue or inherit the lease.
	outcome, err = svc.Claim(ctx, oldReq)
	if outcome != nil {
		t.Fatalf("old claim replay outcome = %+v, want nil", outcome)
	}
	requireSchedulerError(t, err, 409, CodeStaleIncarnation)

	// The new incarnation cannot reuse the old request_id either: the stored
	// fingerprint contains the old incarnation_id, so this is a conflict.
	reusedReq := baseClaimRequest(claimTestDaemonID, newIncarnation, "req-old")
	outcome, err = svc.Claim(ctx, reusedReq)
	if outcome != nil {
		t.Fatalf("new incarnation reusing old request_id outcome = %+v, want nil", outcome)
	}
	requireSchedulerError(t, err, 409, CodeClaimRequestConflict)

	// The new incarnation claims the second task with a fresh attempt/lease
	// that never inherits the old lease row.
	freshReq := baseClaimRequest(claimTestDaemonID, newIncarnation, "req-new")
	freshOutcome, err := svc.Claim(ctx, freshReq)
	if err != nil {
		t.Fatalf("new incarnation Claim: %v", err)
	}
	if freshOutcome.Status != 200 || freshOutcome.Lease == nil {
		t.Fatalf("new incarnation outcome = %+v, want 200", freshOutcome)
	}
	if freshOutcome.Lease.TaskID != task2 || freshOutcome.Lease.AttemptID == oldOutcome.Lease.AttemptID {
		t.Fatalf("new lease %+v reused old attempt %s", freshOutcome.Lease, oldOutcome.Lease.AttemptID)
	}
	if n := countRows(t, ctx, db, "attempts"); n != 2 {
		t.Fatalf("attempts = %d, want 2 (one per successful claim)", n)
	}
	oldLease, err := store.New(db.Pool).GetLeaseByAttemptID(ctx, oldOutcome.Lease.AttemptID)
	if err != nil {
		t.Fatalf("old lease lookup: %v", err)
	}
	if oldLease.TaskID != taskID || oldLease.OwnerDaemonID != claimTestDaemonID {
		t.Fatalf("old lease row = %+v", oldLease)
	}
}

func TestDaemonRegisterAndClaimSerialize(t *testing.T) {
	db := pg.NewMigrated(t)
	ctx := schedulerTestContext(t)
	tokens := newTestTokenManager(t)

	for i := 0; i < 4; i++ {
		daemonID := fmt.Sprintf("daemon-race-%d", i)
		oldIncarnation := uuid.New()
		registerClaimDaemon(t, ctx, db, daemonID, oldIncarnation)
		taskID := insertClaimTask(t, ctx, db, "codex")

		claimSvc := newClaimService(db.NewPool(t), tokens, time.Minute)
		registerSvc := &DaemonService{DB: db.NewPool(t)}

		type claimResult struct {
			outcome *ClaimOutcome
			err     error
		}
		var claimRes claimResult
		var registerRow store.Daemon
		var registerErr error
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			outcome, err := claimSvc.Claim(ctx, baseClaimRequest(daemonID, oldIncarnation, fmt.Sprintf("req-race-%d", i)))
			claimRes = claimResult{outcome: outcome, err: err}
		}()
		newIncarnation := uuid.New()
		go func() {
			defer wg.Done()
			<-start
			registerRow, registerErr = registerSvc.Register(ctx, DaemonRegisterRequest{
				DaemonID:      daemonID,
				IncarnationID: newIncarnation,
				Version:       "2.0.0",
				Capabilities:  json.RawMessage(`{"providers":["codex"]}`),
			})
		}()
		close(start)
		wg.Wait()

		if registerErr != nil {
			t.Fatalf("iteration %d: concurrent Register error = %v", i, registerErr)
		}
		if !registerRow.CurrentIncarnationID.Valid || registerRow.CurrentIncarnationID.UUID != newIncarnation {
			t.Fatalf("iteration %d: daemon current incarnation = %+v, want %s", i, registerRow.CurrentIncarnationID, newIncarnation)
		}

		var attemptCount int
		if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM attempts WHERE task_id = $1`, taskID).Scan(&attemptCount); err != nil {
			t.Fatalf("iteration %d: count attempts: %v", i, err)
		}
		if claimRes.err == nil {
			// Claim committed before Register took over; linearized earlier.
			if claimRes.outcome == nil || claimRes.outcome.Status != 200 || claimRes.outcome.Lease == nil {
				t.Fatalf("iteration %d: successful claim outcome = %+v", i, claimRes.outcome)
			}
			if attemptCount != 1 {
				t.Fatalf("iteration %d: attempts = %d, want 1", i, attemptCount)
			}
			leaseRow, err := store.New(db.Pool).GetLeaseByAttemptID(ctx, claimRes.outcome.Lease.AttemptID)
			if err != nil {
				t.Fatalf("iteration %d: lease lookup: %v", i, err)
			}
			attemptRow, err := store.New(db.Pool).GetAttemptByID(ctx, claimRes.outcome.Lease.AttemptID)
			if err != nil {
				t.Fatalf("iteration %d: attempt lookup: %v", i, err)
			}
			if attemptRow.IncarnationID != oldIncarnation || leaseRow.AttemptID != attemptRow.ID {
				t.Fatalf("iteration %d: lease/attempt incarnation = %s/%s", i, leaseRow.AttemptID, attemptRow.IncarnationID)
			}
			// The old incarnation's lease is invalidated by the takeover; its
			// replay is rejected as an identity error.
			replay, err := claimSvc.Claim(ctx, baseClaimRequest(daemonID, oldIncarnation, fmt.Sprintf("req-race-%d", i)))
			if replay != nil {
				t.Fatalf("iteration %d: replay after takeover = %+v, want nil", i, replay)
			}
			requireSchedulerError(t, err, 409, CodeStaleIncarnation)
			// The new incarnation reusing the old request_id is a fingerprint conflict.
			reuse, err := claimSvc.Claim(ctx, baseClaimRequest(daemonID, newIncarnation, fmt.Sprintf("req-race-%d", i)))
			if reuse != nil {
				t.Fatalf("iteration %d: request_id reuse by new incarnation = %+v, want nil", i, reuse)
			}
			requireSchedulerError(t, err, 409, CodeClaimRequestConflict)
		} else {
			// Register committed first; the in-flight Claim must roll back.
			requireSchedulerError(t, claimRes.err, 409, CodeStaleIncarnation)
			if attemptCount != 0 {
				t.Fatalf("iteration %d: attempts = %d, want 0 after stale claim", i, attemptCount)
			}
			assertTaskUntouched(t, ctx, db, taskID)
			var claimCount int
			if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM claim_requests WHERE daemon_id = $1`, daemonID).Scan(&claimCount); err != nil {
				t.Fatalf("iteration %d: count claim_requests: %v", i, err)
			}
			if claimCount != 0 {
				t.Fatalf("iteration %d: claim_requests = %d, want 0", i, claimCount)
			}
		}
	}
}
