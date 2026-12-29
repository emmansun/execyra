package integration

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/emmansun/execyra/internal/events"
	"github.com/emmansun/execyra/internal/scheduler"
	"github.com/emmansun/execyra/internal/store"
	"github.com/emmansun/execyra/internal/testkit/cluster"
	"github.com/emmansun/execyra/internal/testkit/compete"
	"github.com/emmansun/execyra/internal/testkit/fakedaemon"
	"github.com/emmansun/execyra/internal/testkit/pg"
	"github.com/emmansun/execyra/internal/testkit/pgapi"
)

// 8.24 RH-M1-025: a lease signed with key_version=1 keeps working
// (heartbeat/complete) after deploying key_version=2 that retains previous=1,
// new claims use key_version=2, and removing k1 while a k1 lease is still
// active is rejected by the startup self-check and makes replay fail with 409
// CLAIM_REPLAY_UNAVAILABLE without issuing a token.
func TestRH_M1_025_SecretRotationDuringActiveLease(t *testing.T) {
	c := compete.StartCase(t, "RH-025")
	s1 := []byte(pg.DefaultLeaseSecret)
	s2 := []byte("fedcba9876543210fedcba9876543210")

	c.Run(t, "previous_key_keeps_active_lease", func(t *testing.T) {
		db, api := startTestAPI(t, pgapi.APIConfig{
			LeaseSecret:     s1,
			LeaseKeyVersion: 1,
		})
		snap1 := createTaskWith(t, api.URL, map[string]any{"max_attempts": 3})
		task1ID := snap1.ID

		fd := newFakeDaemon(t, api.URL, pg.DefaultDaemonToken)
		registerOK(t, fd, "register daemon-1")
		lease1 := claimOK(t, fd, "claim with k1")
		if lease1.TaskID != task1ID || lease1.AttemptNo != 1 || lease1.Epoch != 1 {
			t.Fatalf("lease1 = (task=%s attempt_no=%d epoch=%d), want task %s attempt 1 epoch 1",
				lease1.TaskID, lease1.AttemptNo, lease1.Epoch, task1ID)
		}
		if v, ok := scheduler.ParseTokenVersion(lease1.Token); !ok || v != 1 {
			t.Fatalf("lease1 token version = (%d, %t), want (1, true)", v, ok)
		}
		startOK(t, fd, "start with k1")

		leaseRow1, ok := getLeaseRow(t, db, task1ID)
		if !ok || leaseRow1.KeyVersion != 1 {
			t.Fatalf("lease row after k1 claim: exists=%t key_version=%d, want 1", ok, leaseRow1.KeyVersion)
		}
		att1 := getAttemptRow(t, db, lease1.AttemptID)
		if att1.LeaseKeyVersion != 1 {
			t.Fatalf("attempt1 lease_key_version = %d, want 1", att1.LeaseKeyVersion)
		}

		api2 := api.RestartWithConfig(t, pgapi.APIConfig{
			LeaseSecret:         s2,
			LeaseKeyVersion:     2,
			LeaseSecretPrevious: s1,
		})
		if api2.Config.LeasePreviousKeyVersion != 1 {
			t.Fatalf("normalized previous key version = %d, want 1", api2.Config.LeasePreviousKeyVersion)
		}

		// The active k1 lease keeps working under previous=1.
		hbResp := fd.HeartbeatWith(lease1.Options())
		requireDaemonOK(t, hbResp, "heartbeat active k1 lease")
		hb := decodeDaemonBody[fakedaemon.HeartbeatResponse](t, hbResp, "heartbeat active k1 lease")
		if hb.CancelRequested || hb.TaskStatus != "running" {
			t.Fatalf("heartbeat after rotation = (cancel_requested=%t task_status=%s), want (false, running)",
				hb.CancelRequested, hb.TaskStatus)
		}
		compResp := fd.CompleteWith(fakedaemon.CompleteOptions{
			LeaseOptions: lease1.Options(),
			Outcome:      "succeeded",
		})
		requireDaemonOK(t, compResp, "complete active k1 lease")
		env := decodeDaemonBody[fakedaemon.CompletionEnvelope](t, compResp, "complete active k1 lease")
		if env.AttemptID != lease1.AttemptID.String() || env.CommittedOutcome != "succeeded" ||
			env.CommittedTaskStatus != "succeeded" || env.AttemptStatus != "succeeded" {
			t.Fatalf("k1 complete envelope = (attempt_match=%t outcome=%s task_status=%s attempt_status=%s)",
				env.AttemptID == lease1.AttemptID.String(), env.CommittedOutcome,
				env.CommittedTaskStatus, env.AttemptStatus)
		}
		requireTaskStatus(t, db, task1ID, "succeeded", "task1 after k1 complete")
		requireNoLease(t, db, task1ID, "task1 after k1 complete")
		if n := countReservationsForAttempt(t, db, lease1.AttemptID); n != 0 {
			t.Fatalf("reservations for attempt1 = %d, want 0", n)
		}
		requireInUse(t, db, "global", 0, "after k1 complete")
		requireInUse(t, db, "provider:codex", 0, "after k1 complete")

		// New claims are signed with key version 2.
		snap2 := createTaskWith(t, api2.URL, map[string]any{"max_attempts": 3})
		task2ID := snap2.ID
		lease2 := claimOK(t, fd, "claim with k2")
		if lease2.TaskID != task2ID || lease2.AttemptNo != 1 || lease2.Epoch != 1 {
			t.Fatalf("lease2 = (task=%s attempt_no=%d epoch=%d), want task %s attempt 1 epoch 1",
				lease2.TaskID, lease2.AttemptNo, lease2.Epoch, task2ID)
		}
		if v, ok := scheduler.ParseTokenVersion(lease2.Token); !ok || v != 2 {
			t.Fatalf("lease2 token version = (%d, %t), want (2, true)", v, ok)
		}
		leaseRow2, ok := getLeaseRow(t, db, task2ID)
		if !ok || leaseRow2.KeyVersion != 2 {
			t.Fatalf("lease row after k2 claim: exists=%t key_version=%d, want 2", ok, leaseRow2.KeyVersion)
		}
		att2 := getAttemptRow(t, db, lease2.AttemptID)
		if att2.LeaseKeyVersion != 2 {
			t.Fatalf("attempt2 lease_key_version = %d, want 2", att2.LeaseKeyVersion)
		}
		startOK(t, fd, "start with k2")
		completeOK(t, fd, fakedaemon.CompleteOptions{Outcome: "succeeded"}, "complete with k2")
		requireTaskStatus(t, db, task2ID, "succeeded", "task2 after k2 complete")

		requireNoLeases(t, db, "after rotated completes")
		requireNoReservations(t, db, "after rotated completes")
		requireInUse(t, db, "global", 0, "after rotated completes")
		requireInUse(t, db, "provider:codex", 0, "after rotated completes")
		verifyLeaseKeyInvariants(t, db, api2.Config.LeaseSecrets())
		verifyQuotaInvariants(t, db)
		assertCurrentAttemptConsistency(t, db, "8.24 rotation")
		c.Assert("active k1 lease completes under previous key after rotating to k2",
			api2.Config.LeasePreviousKeyVersion == 1 && getTaskRow(t, db, task1ID).Status == "succeeded" &&
				countLeases(t, db) == 0 && countReservations(t, db) == 0,
			fmt.Sprintf("previous_key_version=%d task1_status=%s leases=%d reservations=%d",
				api2.Config.LeasePreviousKeyVersion, getTaskRow(t, db, task1ID).Status,
				countLeases(t, db), countReservations(t, db)), "RH-025")
		c.Assert("claims after rotation are signed with key_version 2",
			leaseRow2.KeyVersion == 2 && att2.LeaseKeyVersion == 2,
			fmt.Sprintf("lease_key_version=%d attempt_lease_key_version=%d", leaseRow2.KeyVersion, att2.LeaseKeyVersion), "RH-025")
	})

	c.Run(t, "removed_key_replay_unavailable", func(t *testing.T) {
		db2, apiB := startTestAPI(t, pgapi.APIConfig{
			LeaseSecret:     s1,
			LeaseKeyVersion: 1,
		})
		// Boot the only-k2 node while the lease table is still empty so its D16
		// startup self-check passes; once a k1 lease exists it serves replay
		// requests over HTTP as the removed-key deployment.
		apiK2 := pgapi.StartAPI(t, db2, pgapi.APIConfig{
			LeaseSecret:     s2,
			LeaseKeyVersion: 2,
		})
		snap := createTaskWith(t, apiB.URL, map[string]any{"max_attempts": 3})
		taskID := snap.ID

		inc := uuid.New()
		regRes, regErr := rawRegister(apiB.URL, pg.DefaultDaemonToken, inc)
		if !wireStatusIs(regRes, regErr, http.StatusOK) {
			t.Fatalf("register daemon-1: %s", wireSummary(regRes, regErr))
		}
		reqID := uuid.NewString()
		claimRes, claimErr := rawClaim(apiB.URL, pg.DefaultDaemonToken, inc, reqID)
		if !wireStatusIs(claimRes, claimErr, http.StatusOK) {
			t.Fatalf("claim with k1: %s", wireSummary(claimRes, claimErr))
		}
		lease := decodeWire[wireClaimResponse](t, claimRes, "claim with k1")
		if lease.TaskID != taskID || lease.AttemptNo != 1 || lease.Epoch != 1 ||
			lease.TaskStatus != "leased" || lease.CancelRequested || lease.Token == "" {
			t.Fatalf("lease = (task=%s attempt_no=%d epoch=%d status=%s cancel=%t token_set=%t)",
				lease.TaskID, lease.AttemptNo, lease.Epoch, lease.TaskStatus, lease.CancelRequested, lease.Token != "")
		}
		if v, ok := scheduler.ParseTokenVersion(lease.Token); !ok || v != 1 {
			t.Fatalf("lease token version = (%d, %t), want (1, true)", v, ok)
		}
		leaseRow, ok := getLeaseRow(t, db2, taskID)
		if !ok || leaseRow.KeyVersion != 1 {
			t.Fatalf("lease row: exists=%t key_version=%d, want 1", ok, leaseRow.KeyVersion)
		}
		att := getAttemptRow(t, db2, lease.AttemptID)
		if att.LeaseKeyVersion != 1 {
			t.Fatalf("attempt lease_key_version = %d, want 1", att.LeaseKeyVersion)
		}
		baseTask := getTaskRow(t, db2, taskID)
		baseAttempt := att
		baseLease := leaseRow
		requireCounts(t, db2, 1, 1, 1, 2, 2, "before removed-key replay")
		requireInUse(t, db2, "global", 1, "before removed-key replay")
		requireInUse(t, db2, "provider:codex", 1, "before removed-key replay")

		// Control: replaying the same request against the deployment that still
		// holds k1 returns the active lease (200) with no side effects.
		ctrlRes, ctrlErr := rawClaim(apiB.URL, pg.DefaultDaemonToken, inc, reqID)
		if !wireStatusIs(ctrlRes, ctrlErr, http.StatusOK) {
			t.Fatalf("control replay with k1: %s", wireSummary(ctrlRes, ctrlErr))
		}
		ctrlLease := decodeWire[wireClaimResponse](t, ctrlRes, "control replay with k1")
		if ctrlLease.TaskID != taskID || ctrlLease.AttemptID != lease.AttemptID ||
			ctrlLease.AttemptNo != lease.AttemptNo || ctrlLease.Epoch != lease.Epoch ||
			!ctrlLease.ExpiresAt.Equal(lease.ExpiresAt) || ctrlLease.Token != lease.Token ||
			ctrlLease.TaskStatus != lease.TaskStatus || ctrlLease.CancelRequested != lease.CancelRequested {
			t.Fatalf("control replay with k1 differs from original lease: task=%s attempt=%s attempt_no=%d epoch=%d expires_match=%t token_match=%t",
				ctrlLease.TaskID, ctrlLease.AttemptID, ctrlLease.AttemptNo, ctrlLease.Epoch,
				ctrlLease.ExpiresAt.Equal(lease.ExpiresAt), ctrlLease.Token == lease.Token)
		}
		requireOwnedRowsEqual(t, db2, taskID, lease.AttemptID, baseTask, baseAttempt, baseLease, "after control k1 replay")
		requireCounts(t, db2, 1, 1, 1, 2, 2, "after control k1 replay")

		// Deploying with only k2 must be rejected while an active k1 lease exists:
		// the in-process check reports it, and the real binary exits non-zero with
		// the same invariant error on stderr (D16 startup self-check).
		onlyK2 := map[int][]byte{2: s2}
		cctx, ccancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer ccancel()
		if err := store.VerifyLeaseKeyInvariants(cctx, db2.Pool, onlyK2); err == nil {
			t.Fatal("VerifyLeaseKeyInvariants with only k2 passed while an active k1 lease exists")
		}
		startupLogs, waitErr := cluster.StartClusterExpectStartupFailure(t, db2, cluster.Config{
			LeaseSecret:     s2,
			LeaseKeyVersion: 2,
		})
		if waitErr == nil {
			t.Fatalf("execyra-api with only k2 exited cleanly while an active k1 lease exists; logs: %s", startupLogs)
		}
		// Match only stable domain tokens instead of the full production error
		// wording so harmless message rewording does not fail the Release Gate
		// fixture; secrets are checked separately below.
		lowerStartupLogs := strings.ToLower(startupLogs)
		for _, needle := range []string{"lease key", "key_version"} {
			if !strings.Contains(lowerStartupLogs, needle) {
				t.Fatalf("startup failure logs missing %q: %s", needle, startupLogs)
			}
		}
		requireNoForbidden(t, startupLogs, map[string]string{
			"lease secret k1":  string(s1),
			"lease secret k2":  string(s2),
			"daemon token":     pg.DefaultDaemonToken,
			"daemon token 2":   pg.DefaultDaemonToken2,
			"management token": pg.DefaultManagementToken,
		}, "removed-key startup failure logs")

		// The running only-k2 node answers the same replay over HTTP with the
		// unified 409 CLAIM_REPLAY_UNAVAILABLE envelope and never issues a token.
		replayRes, replayErr := rawClaim(apiK2.URL, pg.DefaultDaemonToken, inc, reqID)
		if replayErr != nil {
			t.Fatalf("removed-key replay: transport error: %v", replayErr)
		}
		errEnv := requireError(t, replayRes, http.StatusConflict, "CLAIM_REPLAY_UNAVAILABLE", "removed-key replay")
		requireDetailString(t, errEnv, "task_id", taskID.String(), "removed-key replay")
		requireDetailString(t, errEnv, "attempt_id", lease.AttemptID.String(), "removed-key replay")
		requireDetailString(t, errEnv, "attempt_status", "leased", "removed-key replay")
		requireDetailString(t, errEnv, "task_status", "leased", "removed-key replay")
		requireDetailInt(t, errEnv, "fencing_epoch", lease.Epoch, "removed-key replay")
		requireNoForbidden(t, string(replayRes.Body), map[string]string{
			"lease token":     lease.Token,
			"lease secret k1": string(s1),
			"lease secret k2": string(s2),
			"daemon token":    pg.DefaultDaemonToken,
			"lease_token":     "lease_token",
		}, "removed-key replay response")

		requireOwnedRowsEqual(t, db2, taskID, lease.AttemptID, baseTask, baseAttempt, baseLease, "after removed-key replay")
		requireCounts(t, db2, 1, 1, 1, 2, 2, "after removed-key replay")
		requireInUse(t, db2, "global", 1, "after removed-key replay")
		requireInUse(t, db2, "provider:codex", 1, "after removed-key replay")
		c.Assert("removed-key replay rejected with no token and no side effects",
			replayRes.Status == http.StatusConflict && countLeases(t, db2) == 1 && countReservations(t, db2) == 2 &&
				quotaInUse(t, db2, "global") == 1 && quotaInUse(t, db2, "provider:codex") == 1,
			fmt.Sprintf("status=%d leases=%d reservations=%d global=%d provider:codex=%d",
				replayRes.Status, countLeases(t, db2), countReservations(t, db2),
				quotaInUse(t, db2, "global"), quotaInUse(t, db2, "provider:codex")), "RH-025")
		if err := store.VerifyLeaseKeyInvariants(context.Background(), db2.Pool, onlyK2); err == nil {
			t.Fatal("VerifyLeaseKeyInvariants with only k2 passed after removed-key replay")
		}
		verifyQuotaInvariants(t, db2)
		assertCurrentAttemptConsistency(t, db2, "8.24 removed-key replay")
	})
}

// 8.25 RH-M1-026: Register(I2) racing with Claim(I1) for an already registered
// I1 linearizes by commit order: if Register commits first, I1's Claim rolls
// back with 409 STALE_INCARNATION and leaves no attempt/lease/reservations; if
// Claim commits first, its lease becomes invalid for I1 after Register
// commits. Both paths leave no deadlock, no quota leak and clean invariants.
func TestRH_M1_026_RegisterVsClaimRace(t *testing.T) {
	c := compete.StartCase(t, "RH-026")
	db, api := startTestAPI(t, pgapi.APIConfig{
		LeaseTTL: 60 * time.Second,
		Quotas:   map[string]int{"global": 100000, "provider:codex": 100000},
	})
	url := api.URL
	token := pg.DefaultDaemonToken

	// (i) Deterministic register-first ordering.
	{
		taskID, _ := seedQueuedTask(t, db, pg.DefaultProvider, 1, 0)
		seedRow := getTaskRow(t, db, taskID)
		inc1 := uuid.New()
		res, err := rawRegister(url, token, inc1)
		if !wireStatusIs(res, err, http.StatusOK) {
			t.Fatalf("(i) register inc1: %s", wireSummary(res, err))
		}
		inc2 := uuid.New()
		res, err = rawRegister(url, token, inc2)
		if !wireStatusIs(res, err, http.StatusOK) {
			t.Fatalf("(i) register inc2: %s", wireSummary(res, err))
		}
		requireDaemonIncarnation(t, db, pg.DefaultDaemonID, inc2, "(i) register takeover")

		claimRes, claimErr := rawClaim(url, token, inc1, uuid.NewString())
		if !wireErrorIs(claimRes, claimErr, http.StatusConflict, "STALE_INCARNATION") {
			t.Fatalf("(i) stale-incarnation claim: %s, want 409 STALE_INCARNATION", wireSummary(claimRes, claimErr))
		}
		requireTaskRowEqual(t, getTaskRow(t, db, taskID), seedRow, "(i) rejected claim task")
		if n := countAttemptsForTask(t, db, taskID); n != 0 {
			t.Fatalf("(i) attempts for task = %d, want 0", n)
		}
		if n := countClaimRequestsForTask(t, db, taskID); n != 0 {
			t.Fatalf("(i) claim_requests for task = %d, want 0", n)
		}
		if n := countLeases(t, db); n != 0 {
			t.Fatalf("(i) leases = %d, want 0", n)
		}
		if n := countReservations(t, db); n != 0 {
			t.Fatalf("(i) quota_reservations = %d, want 0", n)
		}
		if n := countEventsForTask(t, db, taskID); n != 0 {
			t.Fatalf("(i) events for task = %d, want 0", n)
		}
		requireInUse(t, db, "global", 0, "(i) rejected claim")
		requireInUse(t, db, "provider:codex", 0, "(i) rejected claim")

		cancelRes := doJSON(t, url, http.MethodPost, "/v1/tasks/"+taskID.String()+"/cancel", pg.DefaultManagementToken, nil)
		requireStatus(t, cancelRes, http.StatusOK, "(i) cancel queued task")
		requireTaskStatus(t, db, taskID, "cancelled", "(i) cleanup")
	}

	// (ii) Deterministic claim-first ordering.
	{
		taskID, _ := seedQueuedTask(t, db, pg.DefaultProvider, 1, 0)
		inc3 := uuid.New()
		regRes, regErr := rawRegister(url, token, inc3)
		if !wireStatusIs(regRes, regErr, http.StatusOK) {
			t.Fatalf("(ii) register inc3: %s", wireSummary(regRes, regErr))
		}
		reqID := uuid.NewString()
		claimRes, claimErr := rawClaim(url, token, inc3, reqID)
		if !wireStatusIs(claimRes, claimErr, http.StatusOK) {
			t.Fatalf("(ii) claim inc3: %s", wireSummary(claimRes, claimErr))
		}
		lease := decodeWire[wireClaimResponse](t, claimRes, "(ii) claim inc3")
		if lease.TaskID != taskID || lease.AttemptNo != 1 || lease.Epoch != 1 ||
			lease.TaskStatus != "leased" || lease.Token == "" {
			t.Fatalf("(ii) lease = (task=%s attempt_no=%d epoch=%d status=%s token_set=%t)",
				lease.TaskID, lease.AttemptNo, lease.Epoch, lease.TaskStatus, lease.Token != "")
		}

		inc4 := uuid.New()
		regRes, regErr = rawRegister(url, token, inc4)
		if !wireStatusIs(regRes, regErr, http.StatusOK) {
			t.Fatalf("(ii) register inc4: %s", wireSummary(regRes, regErr))
		}
		requireDaemonIncarnation(t, db, pg.DefaultDaemonID, inc4, "(ii) register takeover")

		baseTask := getTaskRow(t, db, taskID)
		baseAttempt := getAttemptRow(t, db, lease.AttemptID)
		baseLease, ok := getLeaseRow(t, db, taskID)
		if !ok {
			t.Fatal("(ii) lease row missing after claim")
		}
		assertAcceptedUnchanged := func(label string) {
			t.Helper()
			requireOwnedRowsEqual(t, db, taskID, lease.AttemptID, baseTask, baseAttempt, baseLease, label)
			if n := countAttemptsForTask(t, db, taskID); n != 1 {
				t.Fatalf("%s: attempts for task = %d, want 1", label, n)
			}
			if n := countClaimRequestsForTask(t, db, taskID); n != 1 {
				t.Fatalf("%s: claim_requests for task = %d, want 1", label, n)
			}
			if n := countReservations(t, db); n != 2 {
				t.Fatalf("%s: quota_reservations = %d, want 2", label, n)
			}
			if n := countEventsForTask(t, db, taskID); n != 1 {
				t.Fatalf("%s: events for task = %d, want 1", label, n)
			}
			requireInUse(t, db, "global", 1, label)
			requireInUse(t, db, "provider:codex", 1, label)
		}

		oldOps := []struct {
			name string
			run  func() (*wireResult, error)
		}{
			{"heartbeat", func() (*wireResult, error) { return rawHeartbeatFor(url, token, inc3, lease) }},
			{"start", func() (*wireResult, error) { return rawStartFor(url, token, inc3, lease) }},
			{"complete", func() (*wireResult, error) { return rawCompleteFor(url, token, inc3, lease, "succeeded", "", "") }},
		}
		for _, op := range oldOps {
			res, err := op.run()
			if !wireErrorIs(res, err, http.StatusConflict, "STALE_INCARNATION") {
				t.Fatalf("(ii) I3 %s after I4 register: %s, want 409 STALE_INCARNATION", op.name, wireSummary(res, err))
			}
			assertAcceptedUnchanged("(ii) after I3 " + op.name)
		}
		replayRes, replayErr := rawClaim(url, token, inc3, reqID)
		if !wireErrorIs(replayRes, replayErr, http.StatusConflict, "STALE_INCARNATION") {
			t.Fatalf("(ii) I3 same-request replay after takeover: %s, want 409 STALE_INCARNATION", wireSummary(replayRes, replayErr))
		}
		assertAcceptedUnchanged("(ii) after I3 replay")

		expireLeaseNow(t, db, taskID)
		rec := reconcileOnce(t, api)
		if rec.ExpiredLeases != 1 {
			t.Fatalf("(ii) ExpiredLeases = %d, want 1", rec.ExpiredLeases)
		}
		failedRow := requireTaskStatus(t, db, taskID, "failed", "(ii) task after expiry")
		if !failedRow.ErrorCode.Valid || failedRow.ErrorCode.String != "lease_expired" {
			t.Fatalf("(ii) task error_code = %q, want lease_expired", failedRow.ErrorCode.String)
		}
		att := getAttemptRow(t, db, lease.AttemptID)
		if att.Status != "lease_expired" ||
			!att.CommittedTaskStatus.Valid || att.CommittedTaskStatus.String != "failed" ||
			len(att.ResultFingerprint) != 0 {
			t.Fatalf("(ii) attempt after expiry = (status=%s committed=%q fingerprint_len=%d)",
				att.Status, att.CommittedTaskStatus.String, len(att.ResultFingerprint))
		}
		requireNoLeases(t, db, "(ii) after expiry")
		requireNoReservations(t, db, "(ii) after expiry")
		requireInUse(t, db, "global", 0, "(ii) after expiry")
		requireInUse(t, db, "provider:codex", 0, "(ii) after expiry")
		verifyQuotaInvariants(t, db)
		assertCurrentAttemptConsistency(t, db, "8.25 claim-first")
	}

	// Race rounds: Register(I2) and Claim(I1) start from a barrier.
	for round := 0; round < c.Rounds(); round++ {
		label := fmt.Sprintf("round %d", round+1)
		taskID, _ := seedQueuedTask(t, db, pg.DefaultProvider, 1, 0)
		seedRow := getTaskRow(t, db, taskID)

		i1 := uuid.New()
		regRes, regErr := rawRegister(url, token, i1)
		if !wireStatusIs(regRes, regErr, http.StatusOK) {
			t.Fatalf("%s register i1: %s", label, wireSummary(regRes, regErr))
		}
		i2 := uuid.New()
		reqID := uuid.NewString()

		barrier := compete.NewBarrier(2)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		var regOut, claimOut struct {
			res *wireResult
			err error
		}
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			if werr := barrier.Wait(ctx); werr != nil {
				regOut.err = werr
				return
			}
			regOut.res, regOut.err = rawRegister(url, token, i2)
		}()
		go func() {
			defer wg.Done()
			if werr := barrier.Wait(ctx); werr != nil {
				claimOut.err = werr
				return
			}
			claimOut.res, claimOut.err = rawClaim(url, token, i1, reqID)
		}()
		wg.Wait()
		cancel()

		noTransport := regOut.err == nil && claimOut.err == nil
		regOK := noTransport && regOut.res.Status == http.StatusOK
		claimWon := noTransport && claimOut.res.Status == http.StatusOK
		claimStale := noTransport && wireErrorIs(claimOut.res, claimOut.err, http.StatusConflict, "STALE_INCARNATION")
		c.Assert(label+" no transport error", noTransport,
			wireSummary(regOut.res, regOut.err)+" / "+wireSummary(claimOut.res, claimOut.err), "RH-026")
		c.Assert(label+" register 200", regOK, wireSummary(regOut.res, regOut.err), "RH-026")
		c.Assert(label+" claim 200 or 409 STALE_INCARNATION", claimWon || claimStale,
			wireSummary(claimOut.res, claimOut.err), "RH-026")
		if !noTransport || !regOK || !(claimWon || claimStale) {
			t.Fatalf("%s: unexpected race outcome register=%s claim=%s", label,
				wireSummary(regOut.res, regOut.err), wireSummary(claimOut.res, claimOut.err))
		}
		requireDaemonIncarnation(t, db, pg.DefaultDaemonID, i2, label+" daemon current incarnation")

		if claimStale {
			// Register(I2) committed first: Claim(I1) rolled back completely.
			requireTaskRowEqual(t, getTaskRow(t, db, taskID), seedRow, label+" register-first")
			if n := countAttemptsForTask(t, db, taskID); n != 0 {
				t.Fatalf("%s: attempts for task = %d, want 0", label, n)
			}
			if n := countClaimRequestsForTask(t, db, taskID); n != 0 {
				t.Fatalf("%s: claim_requests for task = %d, want 0", label, n)
			}
			if n := countLeases(t, db); n != 0 {
				t.Fatalf("%s: leases = %d, want 0", label, n)
			}
			if n := countReservations(t, db); n != 0 {
				t.Fatalf("%s: quota_reservations = %d, want 0", label, n)
			}
			if n := countEventsForTask(t, db, taskID); n != 0 {
				t.Fatalf("%s: events for task = %d, want 0", label, n)
			}
			requireInUse(t, db, "global", 0, label+" register-first")
			requireInUse(t, db, "provider:codex", 0, label+" register-first")
			registerFirstOK := getTaskRow(t, db, taskID).Status == "queued" &&
				countAttemptsForTask(t, db, taskID) == 0 &&
				countClaimRequestsForTask(t, db, taskID) == 0 &&
				countLeases(t, db) == 0 &&
				countReservations(t, db) == 0 &&
				countEventsForTask(t, db, taskID) == 0 &&
				quotaInUse(t, db, "global") == 0 &&
				quotaInUse(t, db, "provider:codex") == 0
			c.Assert(label+" register-first claim left no side effects", registerFirstOK,
				fmt.Sprintf("status=%s attempts=%d claim_requests=%d leases=%d reservations=%d events=%d global=%d provider:codex=%d",
					getTaskRow(t, db, taskID).Status, countAttemptsForTask(t, db, taskID),
					countClaimRequestsForTask(t, db, taskID), countLeases(t, db), countReservations(t, db),
					countEventsForTask(t, db, taskID), quotaInUse(t, db, "global"), quotaInUse(t, db, "provider:codex")),
				"RH-026")

			cancelRes := doJSON(t, url, http.MethodPost, "/v1/tasks/"+taskID.String()+"/cancel", pg.DefaultManagementToken, nil)
			requireStatus(t, cancelRes, http.StatusOK, label+" cleanup cancel queued task")
			requireTaskStatus(t, db, taskID, "cancelled", label+" cleanup")
		} else {
			// Claim(I1) committed first: after Register(I2) commits, I1's lease
			// is invalidated and every old-credential request is rejected.
			lease := decodeWire[wireClaimResponse](t, claimOut.res, label+" claim")
			if lease.TaskID != taskID || lease.AttemptNo != 1 || lease.Epoch != 1 ||
				lease.TaskStatus != "leased" || lease.Token == "" {
				t.Fatalf("%s: claim lease = (task=%s attempt_no=%d epoch=%d status=%s token_set=%t)",
					label, lease.TaskID, lease.AttemptNo, lease.Epoch, lease.TaskStatus, lease.Token != "")
			}
			leaseRow, ok := getLeaseRow(t, db, taskID)
			if !ok || leaseRow.OwnerDaemonID != pg.DefaultDaemonID || leaseRow.Epoch != 1 ||
				leaseRow.AttemptID != lease.AttemptID {
				t.Fatalf("%s: lease row = (exists=%t owner=%q epoch=%d)",
					label, ok, leaseRow.OwnerDaemonID, leaseRow.Epoch)
			}
			row := getTaskRow(t, db, taskID)
			if row.Status != "leased" || !row.CurrentAttemptID.Valid ||
				row.CurrentAttemptID.UUID != lease.AttemptID || row.FencingEpoch != 1 {
				t.Fatalf("%s: task row = (status=%s current_set=%t fencing_epoch=%d)",
					label, row.Status, row.CurrentAttemptID.Valid, row.FencingEpoch)
			}
			if n := countAttemptsForTask(t, db, taskID); n != 1 {
				t.Fatalf("%s: attempts for task = %d, want 1", label, n)
			}
			if n := countClaimRequestsForTask(t, db, taskID); n != 1 {
				t.Fatalf("%s: claim_requests for task = %d, want 1", label, n)
			}
			if n := countReservations(t, db); n != 2 {
				t.Fatalf("%s: quota_reservations = %d, want 2", label, n)
			}
			requireInUse(t, db, "global", 1, label)
			requireInUse(t, db, "provider:codex", 1, label)
			if n := countEventsForTask(t, db, taskID); n != 1 {
				t.Fatalf("%s: events for task = %d, want 1", label, n)
			}
			evs := listEventsOK(t, url, taskID, "")
			requireEventKinds(t, evs, []events.Kind{events.KindTaskLeased}, label+" lease event")
			requireAllEventsValid(t, evs, taskID, label+" lease event")

			baseTask := getTaskRow(t, db, taskID)
			baseAttempt := getAttemptRow(t, db, lease.AttemptID)
			assertSuperseded := func(opLabel string) {
				t.Helper()
				requireOwnedRowsEqual(t, db, taskID, lease.AttemptID, baseTask, baseAttempt, leaseRow, opLabel)
				if n := countAttemptsForTask(t, db, taskID); n != 1 {
					t.Fatalf("%s: attempts for task = %d, want 1", opLabel, n)
				}
				if n := countClaimRequestsForTask(t, db, taskID); n != 1 {
					t.Fatalf("%s: claim_requests for task = %d, want 1", opLabel, n)
				}
				if n := countReservations(t, db); n != 2 {
					t.Fatalf("%s: quota_reservations = %d, want 2", opLabel, n)
				}
				if n := countEventsForTask(t, db, taskID); n != 1 {
					t.Fatalf("%s: events for task = %d, want 1", opLabel, n)
				}
				requireInUse(t, db, "global", 1, opLabel)
				requireInUse(t, db, "provider:codex", 1, opLabel)
			}
			oldOps := []struct {
				name string
				run  func() (*wireResult, error)
			}{
				{"heartbeat", func() (*wireResult, error) { return rawHeartbeatFor(url, token, i1, lease) }},
				{"start", func() (*wireResult, error) { return rawStartFor(url, token, i1, lease) }},
				{"complete", func() (*wireResult, error) { return rawCompleteFor(url, token, i1, lease, "succeeded", "", "") }},
			}
			for _, op := range oldOps {
				res, err := op.run()
				if !wireErrorIs(res, err, http.StatusConflict, "STALE_INCARNATION") {
					t.Fatalf("%s I1 %s after register takeover: %s, want 409 STALE_INCARNATION",
						label, op.name, wireSummary(res, err))
				}
				assertSuperseded(label + " after I1 " + op.name)
			}
			replayRes, replayErr := rawClaim(url, token, i1, reqID)
			if !wireErrorIs(replayRes, replayErr, http.StatusConflict, "STALE_INCARNATION") {
				t.Fatalf("%s I1 same-request replay after takeover: %s, want 409 STALE_INCARNATION",
					label, wireSummary(replayRes, replayErr))
			}
			assertSuperseded(label + " after I1 replay")
			supersededTask := getTaskRow(t, db, taskID)
			supersededAttempt := getAttemptRow(t, db, lease.AttemptID)
			claimFirstOK := supersededTask.Status == "leased" && supersededTask.FencingEpoch == 1 &&
				supersededTask.CurrentAttemptID.Valid && supersededTask.CurrentAttemptID.UUID == lease.AttemptID &&
				supersededAttempt.Status == "leased" &&
				countAttemptsForTask(t, db, taskID) == 1 &&
				countClaimRequestsForTask(t, db, taskID) == 1 &&
				countLeases(t, db) == 1 && countReservations(t, db) == 2 &&
				countEventsForTask(t, db, taskID) == 1 &&
				quotaInUse(t, db, "global") == 1 && quotaInUse(t, db, "provider:codex") == 1
			c.Assert(label+" claim-first lease invalidated after register", claimFirstOK,
				fmt.Sprintf("status=%s fencing_epoch=%d attempt=%s leases=%d reservations=%d events=%d",
					supersededTask.Status, supersededTask.FencingEpoch, supersededAttempt.Status,
					countLeases(t, db), countReservations(t, db), countEventsForTask(t, db, taskID)), "RH-026")

			expireLeaseNow(t, db, taskID)
			rec := reconcileOnce(t, api)
			if rec.ExpiredLeases != 1 {
				t.Fatalf("%s ExpiredLeases = %d, want 1", label, rec.ExpiredLeases)
			}
			failedRow := requireTaskStatus(t, db, taskID, "failed", label+" cleanup task")
			if !failedRow.ErrorCode.Valid || failedRow.ErrorCode.String != "lease_expired" {
				t.Fatalf("%s cleanup task error_code = %q, want lease_expired", label, failedRow.ErrorCode.String)
			}
			att := getAttemptRow(t, db, lease.AttemptID)
			if att.Status != "lease_expired" ||
				!att.CommittedTaskStatus.Valid || att.CommittedTaskStatus.String != "failed" ||
				len(att.ResultFingerprint) != 0 {
				t.Fatalf("%s cleanup attempt = (status=%s committed=%q fingerprint_len=%d)",
					label, att.Status, att.CommittedTaskStatus.String, len(att.ResultFingerprint))
			}
			requireNoLeases(t, db, label+" cleanup")
			requireNoReservations(t, db, label+" cleanup")
			requireInUse(t, db, "global", 0, label+" cleanup")
			requireInUse(t, db, "provider:codex", 0, label+" cleanup")
			evs = listEventsOK(t, url, taskID, "")
			requireEventKinds(t, evs, []events.Kind{events.KindTaskLeased, events.KindTaskFailed}, label+" cleanup events")
			requireAllEventsValid(t, evs, taskID, label+" cleanup events")
		}

		if n := countLeases(t, db); n != 0 {
			t.Fatalf("%s: leases = %d, want 0", label, n)
		}
		if n := countReservations(t, db); n != 0 {
			t.Fatalf("%s: quota_reservations = %d, want 0", label, n)
		}
		requireInUse(t, db, "global", 0, label)
		requireInUse(t, db, "provider:codex", 0, label)
		verifyQuotaInvariants(t, db)
	}

	if n := lockWaitCount(t, db); n != 0 {
		t.Fatalf("lock waiters = %d, want 0", n)
	}
	verifyQuotaInvariants(t, db)
	assertCurrentAttemptConsistency(t, db, "8.25 final")
}
