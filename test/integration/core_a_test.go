package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/emmansun/execyra/internal/scheduler"
	"github.com/emmansun/execyra/internal/store"
	"github.com/emmansun/execyra/internal/testkit/cluster"
	"github.com/emmansun/execyra/internal/testkit/compete"
	"github.com/emmansun/execyra/internal/testkit/pg"
	"github.com/emmansun/execyra/internal/testkit/pgapi"
)

// 8.1 RH-002: concurrent Claim across multiple API processes grants each task
// to exactly one daemon with one lease, and concurrent Claims sharing one
// request_id create a single attempt, claim_requests row and reservation set.
func TestRH002_AtomicClaim(t *testing.T) {
	c := compete.StartCase(t, "RH-002")

	// Use c.Run so a subtest skip (no database/Docker) marks the structured
	// case result as skip instead of an empty pass.
	c.Run(t, "multi_process_claim_no_duplicate_or_loss", func(t *testing.T) {
		db := pg.NewMigrated(t)
		daemons := []pg.DaemonToken{
			{DaemonID: "daemon-1", Token: "daemon-1-token-0123456789abcdef"},
			{DaemonID: "daemon-2", Token: "daemon-2-token-0123456789abcdef"},
			{DaemonID: "daemon-3", Token: "daemon-3-token-0123456789abcdef"},
		}
		cl := cluster.StartCluster(t, db, 3,
			cluster.WithLeaseTTL(60*time.Second),
			cluster.WithQuotas(map[string]int{"global": 1_000_000, "provider:codex": 1_000_000}),
			cluster.WithBootstrapTokens(pg.DefaultManagementToken, daemons),
		)
		incarnations := make([]uuid.UUID, len(daemons))
		urls := cl.URLs()
		for i, tok := range daemons {
			inc := uuid.New()
			incarnations[i] = inc
			res, err := rawRegister(urls[i%len(urls)], tok.Token, inc)
			if err != nil {
				t.Fatalf("pre-register daemon %s: transport error: %v", tok.DaemonID, err)
			}
			requireStatus(t, res, http.StatusOK, "pre-register daemon "+tok.DaemonID)
		}

		const (
			taskCount = 100
			workers   = 20
		)
		rounds := c.Rounds()
		for round := 0; round < rounds; round++ {
			resetTaskData(t, db)
			seeded := make(map[uuid.UUID]bool, taskCount)
			for i := 0; i < taskCount; i++ {
				id, _ := seedQueuedTask(t, db, pg.DefaultProvider, 3, 0)
				seeded[id] = true
			}

			barrier := pg.NewBarrier(workers)
			ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
			var (
				mu     sync.Mutex
				claims []wireClaimResponse
				errs   []string
				wg     sync.WaitGroup
			)
			for w := 0; w < workers; w++ {
				wg.Add(1)
				go func(idx int) {
					defer wg.Done()
					if err := barrier.Wait(ctx); err != nil {
						mu.Lock()
						errs = append(errs, "barrier: "+err.Error())
						mu.Unlock()
						return
					}
					tok := daemons[idx].Token
					inc := incarnations[idx]
					base := urls[idx%len(urls)]
					emptyPolls := 0
					for emptyPolls < 30 {
						res, err := rawClaim(base, tok, inc, uuid.NewString())
						if err != nil {
							mu.Lock()
							errs = append(errs, "transport: "+err.Error())
							mu.Unlock()
							return
						}
						switch res.Status {
						case http.StatusNoContent:
							emptyPolls++
						case http.StatusOK:
							var lease wireClaimResponse
							if err := json.Unmarshal(res.Body, &lease); err != nil {
								mu.Lock()
								errs = append(errs, fmt.Sprintf("decode claim: %v", err))
								mu.Unlock()
								return
							}
							mu.Lock()
							claims = append(claims, lease)
							mu.Unlock()
						default:
							mu.Lock()
							errs = append(errs, "unexpected "+wireSummary(res, nil))
							mu.Unlock()
							return
						}
					}
				}(w % len(daemons))
			}
			wg.Wait()
			cancel()

			c.Assert("RH-002 no claim transport or unexpected-status errors",
				len(errs) == 0, fmt.Sprintf("round %d: %v", round, errs), "INV-01")
			c.Assert("RH-002 exactly 100 tasks leased",
				len(claims) == taskCount, fmt.Sprintf("round %d: claimed=%d", round, len(claims)), "INV-01")

			seenTasks := make(map[uuid.UUID]bool, taskCount)
			seenAttempts := make(map[uuid.UUID]bool, taskCount)
			dup := false
			unknown := false
			for _, l := range claims {
				if seenTasks[l.TaskID] || seenAttempts[l.AttemptID] {
					dup = true
				}
				seenTasks[l.TaskID] = true
				seenAttempts[l.AttemptID] = true
				if !seeded[l.TaskID] {
					unknown = true
				}
			}
			c.Assert("RH-002 no duplicate task/attempt lease",
				!dup, fmt.Sprintf("round %d: duplicate=%t", round, dup), "INV-01")
			c.Assert("RH-002 every seeded task claimed once",
				!unknown && len(seenTasks) == taskCount,
				fmt.Sprintf("round %d: seen=%d unknown=%t", round, len(seenTasks), unknown), "INV-01")

			leasedCount := dbCount(t, db, `SELECT count(*) FROM tasks WHERE status = 'leased' AND current_attempt_id IS NOT NULL`)
			c.Assert("RH-002 all tasks leased with current_attempt",
				leasedCount == taskCount, fmt.Sprintf("round %d: leased=%d", round, leasedCount), "INV-01")
			leaseCount := countLeases(t, db)
			attemptCount := countAttempts(t, db)
			claimCount := countClaimRequests(t, db)
			reservationCount := countReservations(t, db)
			c.Assert("RH-002 single lease/attempt/claim/reservation set",
				leaseCount == taskCount && attemptCount == taskCount && claimCount == taskCount && reservationCount == 2*taskCount,
				fmt.Sprintf("round %d: leases=%d attempts=%d claims=%d reservations=%d",
					round, leaseCount, attemptCount, claimCount, reservationCount), "INV-01")
			dupLease := dbCount(t, db, `SELECT count(*) FROM (SELECT attempt_id FROM leases GROUP BY attempt_id HAVING count(*) > 1) d`)
			mismatch := dbCount(t, db, `SELECT count(*) FROM tasks t JOIN leases l ON l.task_id = t.id WHERE t.current_attempt_id IS DISTINCT FROM l.attempt_id`)
			c.Assert("RH-002 one lease per attempt matching current_attempt",
				dupLease == 0 && mismatch == 0,
				fmt.Sprintf("round %d: duplicate_lease=%d mismatch=%d", round, dupLease, mismatch), "INV-01")
			leasedEvents := dbCount(t, db, `SELECT count(*) FROM events WHERE kind = 'task.leased'`)
			c.Assert("RH-002 one task.leased event per claim",
				leasedEvents == taskCount, fmt.Sprintf("round %d: task.leased=%d", round, leasedEvents), "D13")

			qGlobal := quotaInUse(t, db, "global")
			qProvider := quotaInUse(t, db, "provider:codex")
			c.Assert("RH-002 quota in_use equals active leases",
				qGlobal == taskCount && qProvider == taskCount,
				fmt.Sprintf("round %d: global=%d provider:codex=%d", round, qGlobal, qProvider), "INV-01")
			qctx, qcancel := dbCtx()
			qerr := store.VerifyQuotaInvariants(qctx, db.Pool)
			qcancel()
			c.Assert("RH-002 quota invariants", qerr == nil,
				fmt.Sprintf("round %d: %v", round, qerr), "INV-01")
		}
	})

	c.Run(t, "same_request_id_concurrent_claim", func(t *testing.T) {
		db, api := startTestAPI(t, pgapi.APIConfig{
			Quotas: map[string]int{"global": 1000, "provider:codex": 1000},
		})
		inc := uuid.New()
		res, err := rawRegister(api.URL, pg.DefaultDaemonToken, inc)
		if err != nil {
			t.Fatalf("register daemon-1: transport error: %v", err)
		}
		requireStatus(t, res, http.StatusOK, "register daemon-1")

		taskID, _ := seedQueuedTask(t, db, pg.DefaultProvider, 3, 0)
		const workers = 20
		reqID := uuid.NewString()
		barrier := pg.NewBarrier(workers)
		type claimResult struct {
			res *wireResult
			err error
		}
		results := make([]claimResult, workers)
		var wg sync.WaitGroup
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				if werr := barrier.Wait(ctx); werr != nil {
					results[i] = claimResult{err: werr}
					return
				}
				r, rerr := rawClaim(api.URL, pg.DefaultDaemonToken, inc, reqID)
				results[i] = claimResult{res: r, err: rerr}
			}(w)
		}
		wg.Wait()
		cancel()

		var leases []wireClaimResponse
		allOK := true
		for i, r := range results {
			if r.err != nil || r.res == nil || r.res.Status != http.StatusOK {
				allOK = false
				t.Fatalf("worker %d: claim failed: %s", i, wireSummary(r.res, r.err))
			}
			var lease wireClaimResponse
			if err := json.Unmarshal(r.res.Body, &lease); err != nil {
				t.Fatalf("worker %d: decode claim failed: %v", i, err)
			}
			leases = append(leases, lease)
		}
		same := allOK
		for i := 1; i < len(leases); i++ {
			if leases[i].TaskID != leases[0].TaskID ||
				leases[i].AttemptID != leases[0].AttemptID ||
				leases[i].Epoch != leases[0].Epoch ||
				!leases[i].ExpiresAt.Equal(leases[0].ExpiresAt) ||
				leases[i].Token != leases[0].Token {
				same = false
			}
		}
		c.Assert("RH-002 concurrent same request_id returns identical lease to all",
			same, fmt.Sprintf("workers=%d same=%t", workers, same), "INV-01")
		if leases[0].TaskID != taskID {
			t.Fatalf("claim returned task %s, want seeded task %s", leases[0].TaskID, taskID)
		}
		c.Assert("RH-002 concurrent same request_id creates one attempt",
			countAttempts(t, db) == 1 && countClaimRequests(t, db) == 1 &&
				countLeases(t, db) == 1 && countReservations(t, db) == 2 &&
				countEventsForTask(t, db, taskID) == 1,
			fmt.Sprintf("attempts=%d claims=%d leases=%d reservations=%d events=%d",
				countAttempts(t, db), countClaimRequests(t, db), countLeases(t, db),
				countReservations(t, db), countEventsForTask(t, db, taskID)), "INV-01")
		row := requireTaskStatus(t, db, taskID, "leased", "same request_id task")
		if !row.CurrentAttemptID.Valid || row.CurrentAttemptID.UUID != leases[0].AttemptID {
			t.Fatalf("task current_attempt_id does not match claimed attempt")
		}
		qctx, qcancel := dbCtx()
		qerr := store.VerifyQuotaInvariants(qctx, db.Pool)
		qcancel()
		if qerr != nil {
			t.Fatalf("VerifyQuotaInvariants: %v", qerr)
		}
		if quotaInUse(t, db, "global") != 1 || quotaInUse(t, db, "provider:codex") != 1 {
			t.Fatalf("quota in_use = (%d,%d), want (1,1)",
				quotaInUse(t, db, "global"), quotaInUse(t, db, "provider:codex"))
		}
	})
}

// 8.2 RH-007: Idempotency-Key semantics for task creation.
func TestRH007_IdempotentCreate(t *testing.T) {
	const retention = 2 * time.Hour
	db, api := startTestAPI(t, pgapi.APIConfig{IdempotencyRetention: retention})
	marker := "marker-instruction-7f3a9c1e-do-not-leak"
	body := taskBodyWith(map[string]any{"instruction": marker})

	key1 := "rh007-key-1"
	res := createTaskRes(t, api.URL, body, key1)
	requireStatus(t, res, http.StatusCreated, "create with key1")
	first := decodeWire[taskSnapshotWire](t, res, "create with key1")
	if first.ID == uuid.Nil {
		t.Fatalf("created task id is nil")
	}
	if first.Status != "queued" || first.MaxAttempts != 3 {
		t.Fatalf("created task = (status=%s, max_attempts=%d), want (queued, 3)", first.Status, first.MaxAttempts)
	}
	if first.InstructionSHA256 != sha256Hex(marker) {
		t.Fatalf("created task instruction_sha256 mismatch")
	}
	if n := countTasks(t, db); n != 1 {
		t.Fatalf("tasks after first create = %d, want 1", n)
	}
	if n := countEvents(t, db); n != 1 {
		t.Fatalf("events after first create = %d, want 1", n)
	}

	// Reordered keys and whitespace must hash to the same canonical request.
	reordered := fmt.Sprintf("{\n\t\"instruction\": %q,\n\t\"ref\": %q,\n\t\"repo_url\": %q,\n\t\"provider\": %q\n}",
		marker, pg.DefaultRef, pg.DefaultRepoURL, pg.DefaultProvider)
	res = doJSON(t, api.URL, http.MethodPost, "/v1/tasks", pg.DefaultManagementToken, []byte(reordered),
		map[string]string{"Idempotency-Key": key1})
	requireStatus(t, res, http.StatusOK, "replay with canonical-equivalent body")
	replay := decodeWire[taskSnapshotWire](t, res, "replay with key1")
	if replay.ID != first.ID {
		t.Fatalf("replay returned task %s, want %s", replay.ID, first.ID)
	}
	if n := countTasks(t, db); n != 1 {
		t.Fatalf("tasks after replay = %d, want 1", n)
	}
	if n := countEvents(t, db); n != 1 {
		t.Fatalf("events after replay = %d, want 1", n)
	}

	// Same key with a different payload is a 409 IDEMPOTENCY_CONFLICT.
	changed := taskBodyWith(map[string]any{"instruction": marker + " changed"})
	res = createTaskRes(t, api.URL, changed, key1)
	requireError(t, res, http.StatusConflict, "IDEMPOTENCY_CONFLICT", "same key different payload")
	requireNullDetails(t, res, "same key different payload")
	if n := countTasks(t, db); n != 1 {
		t.Fatalf("tasks after conflict = %d, want 1", n)
	}

	// 20 concurrent creates with one key: exactly one 201, rest 200, one task.
	key2 := "rh007-key-2"
	const workers = 20
	concurrentBody := taskBodyWith(map[string]any{"instruction": marker, "priority": 7})
	payload, err := json.Marshal(concurrentBody)
	if err != nil {
		t.Fatalf("marshal concurrent body: %v", err)
	}
	type createResult struct {
		res *wireResult
		err error
	}
	results := make([]createResult, workers)
	barrier := pg.NewBarrier(workers)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if werr := barrier.Wait(ctx); werr != nil {
				results[i] = createResult{err: werr}
				return
			}
			r, rerr := rawDo(api.URL, http.MethodPost, "/v1/tasks", pg.DefaultManagementToken, payload,
				map[string]string{"Idempotency-Key": key2})
			results[i] = createResult{res: r, err: rerr}
		}(w)
	}
	wg.Wait()
	cancel()

	created, replayed := 0, 0
	var key2Task uuid.UUID
	for i, r := range results {
		if r.err != nil || r.res == nil {
			t.Fatalf("concurrent create worker %d: %s", i, wireSummary(r.res, r.err))
		}
		switch r.res.Status {
		case http.StatusCreated:
			created++
		case http.StatusOK:
			replayed++
		default:
			t.Fatalf("concurrent create worker %d: unexpected %s", i, wireSummary(r.res, nil))
		}
		snap := decodeWire[taskSnapshotWire](t, r.res, "concurrent create")
		if key2Task == uuid.Nil {
			key2Task = snap.ID
		} else if snap.ID != key2Task {
			t.Fatalf("concurrent create worker %d returned a different task id", i)
		}
	}
	if created != 1 || replayed != workers-1 {
		t.Fatalf("concurrent creates: 201=%d 200=%d, want 1 and %d", created, replayed, workers-1)
	}
	if key2Task == first.ID {
		t.Fatalf("distinct idempotency key returned the task created by another key")
	}
	if n := countTasks(t, db); n != 2 {
		t.Fatalf("tasks after concurrent creates = %d, want 2", n)
	}
	if n := countEvents(t, db); n != 2 {
		t.Fatalf("events after concurrent creates = %d, want 2", n)
	}
	if n := dbCount(t, db, `SELECT count(*) FROM idempotency_keys`); n != 2 {
		t.Fatalf("idempotency_keys rows = %d, want 2", n)
	}

	// Retention: expires_at - created_at is the configured retention (above
	// created_at because expires_at uses the decision_time clock sample).
	var maxDiffMicros int64
	ctx2, cancel2 := dbCtx()
	err = db.Pool.QueryRow(ctx2,
		`SELECT COALESCE(max(abs(EXTRACT(EPOCH FROM (expires_at - created_at))) * 1000000)::bigint, 0) FROM idempotency_keys`).
		Scan(&maxDiffMicros)
	cancel2()
	if err != nil {
		t.Fatalf("read idempotency retention: %v", err)
	}
	gotRetention := time.Duration(maxDiffMicros) * time.Microsecond
	delta := gotRetention - retention
	if delta < -5*time.Second || delta > 5*time.Second {
		t.Fatalf("idempotency retention = %s, want ~%s", gotRetention, retention)
	}

	// A third key creates a third distinct task.
	res = createTaskRes(t, api.URL, body, "rh007-key-3")
	requireStatus(t, res, http.StatusCreated, "create with key3")
	third := decodeWire[taskSnapshotWire](t, res, "create with key3")
	if third.ID == first.ID || third.ID == key2Task {
		t.Fatalf("key3 returned an existing task id")
	}
	if n := countTasks(t, db); n != 3 {
		t.Fatalf("tasks after key3 = %d, want 3", n)
	}

	// Responses and logs never expose the instruction body or tokens.
	needles := map[string]string{
		"instruction marker":    marker,
		"instruction field key": `"instruction":`,
		"management token":      pg.DefaultManagementToken,
		"authorization header":  "Authorization",
		"bearer scheme":         "Bearer",
	}
	snapRes := getTaskRes(t, api.URL, key2Task)
	requireStatus(t, snapRes, http.StatusOK, "get idempotent task")
	requireNoForbidden(t, string(snapRes.Body), needles, "task snapshot")
	listRes := doJSON(t, api.URL, http.MethodGet, "/v1/tasks", pg.DefaultManagementToken, nil)
	requireStatus(t, listRes, http.StatusOK, "list tasks")
	requireNoForbidden(t, string(listRes.Body), needles, "task list")
	requireNoForbidden(t, api.Logs.String(), needles, "api logs")
}

// 8.3 RH-009: provider quota scope allows at most one active lease, and every
// terminal/reclaim path releases the persisted reservation set exactly once.
func TestRH009_QuotaLifecycle(t *testing.T) {
	c := compete.StartCase(t, "RH-009")
	db, api := startTestAPI(t, pgapi.APIConfig{
		Quotas:   map[string]int{"global": 100, "provider:x": 1},
		LeaseTTL: 60 * time.Second,
	})
	inc := uuid.New()
	res, err := rawRegister(api.URL, pg.DefaultDaemonToken, inc)
	if err != nil {
		t.Fatalf("register daemon-1: transport error: %v", err)
	}
	requireStatus(t, res, http.StatusOK, "register daemon-1")

	const seedCount = 20
	for i := 0; i < seedCount; i++ {
		seedQueuedTask(t, db, "x", 1, 0)
	}

	// 20 concurrent Claims for provider x: exactly one lease is admitted.
	// A sampler polls the active lease count while the claims race so the
	// "at most one at any instant" bound is observed during the race, not
	// only at quiescence.
	const workers = 20
	barrier := pg.NewBarrier(workers)
	type claimResult struct {
		res *wireResult
		err error
	}
	results := make([]claimResult, workers)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	sampleCtx, stopSampling := context.WithCancel(context.Background())
	type leaseSample struct {
		peak int
		err  error
	}
	sampleOut := make(chan leaseSample, 1)
	go func() {
		peak := 0
		var sampleErr error
		for {
			var n int
			if qerr := db.Pool.QueryRow(sampleCtx, `SELECT count(*) FROM leases`).Scan(&n); qerr != nil {
				if sampleCtx.Err() == nil {
					sampleErr = qerr
				}
				break
			}
			if n > peak {
				peak = n
			}
			select {
			case <-sampleCtx.Done():
				sampleOut <- leaseSample{peak: peak, err: sampleErr}
				return
			case <-time.After(2 * time.Millisecond):
			}
		}
		sampleOut <- leaseSample{peak: peak, err: sampleErr}
	}()
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if werr := barrier.Wait(ctx); werr != nil {
				results[i] = claimResult{err: werr}
				return
			}
			r, rerr := rawClaimWith(api.URL, pg.DefaultDaemonToken, inc, uuid.NewString(), "1.0.0", []string{"x"}, 1)
			results[i] = claimResult{res: r, err: rerr}
		}(w)
	}
	wg.Wait()
	cancel()
	stopSampling()
	sample := <-sampleOut
	c.Assert("RH-009 at most one active lease at any sampled instant",
		sample.err == nil && sample.peak <= 1,
		fmt.Sprintf("peak_leases=%d sample_err=%v", sample.peak, sample.err), "INV-01")

	claimed := 0
	noContent := 0
	var winner wireClaimResponse
	for i, r := range results {
		if r.err != nil || r.res == nil {
			t.Fatalf("claim worker %d: %s", i, wireSummary(r.res, r.err))
		}
		switch r.res.Status {
		case http.StatusOK:
			claimed++
			if err := json.Unmarshal(r.res.Body, &winner); err != nil {
				t.Fatalf("claim worker %d decode failed: %v", i, err)
			}
		case http.StatusNoContent:
			noContent++
		default:
			t.Fatalf("claim worker %d: unexpected %s", i, wireSummary(r.res, nil))
		}
	}
	c.Assert("RH-009 provider quota admits exactly one lease",
		claimed == 1 && noContent == workers-1,
		fmt.Sprintf("200=%d 204=%d", claimed, noContent), "INV-01")
	c.Assert("RH-009 reservation counted once per scope",
		countAttempts(t, db) == 1 && countLeases(t, db) == 1 &&
			countClaimRequests(t, db) == 1 && countReservations(t, db) == 2,
		fmt.Sprintf("attempts=%d leases=%d claims=%d reservations=%d",
			countAttempts(t, db), countLeases(t, db), countClaimRequests(t, db), countReservations(t, db)), "INV-01")
	qGlobal := quotaInUse(t, db, "global")
	qProvider := quotaInUse(t, db, "provider:x")
	c.Assert("RH-009 quota in_use equals one per scope",
		qGlobal == 1 && qProvider == 1,
		fmt.Sprintf("global=%d provider:x=%d", qGlobal, qProvider), "INV-01")

	// Success path: the winning lease starts and completes succeeded.
	if res, err := rawStartFor(api.URL, pg.DefaultDaemonToken, inc, winner); err != nil || res == nil || res.Status != http.StatusOK {
		t.Fatalf("start winner: %s", wireSummary(res, err))
	}
	if res, err := rawCompleteFor(api.URL, pg.DefaultDaemonToken, inc, winner, "succeeded", "", ""); err != nil || res == nil || res.Status != http.StatusOK {
		t.Fatalf("complete winner: %s", wireSummary(res, err))
	}
	row := requireTaskStatus(t, db, winner.TaskID, "succeeded", "success path")
	if row.CurrentAttemptID.Valid {
		t.Fatalf("success path: current_attempt_id is still set")
	}
	assertReleased := func() bool {
		return quotaInUse(t, db, "global") == 0 && quotaInUse(t, db, "provider:x") == 0 &&
			countReservations(t, db) == 0 && countLeases(t, db) == 0 &&
			countReservationsForAttempt(t, db, winner.AttemptID) == 0
	}
	c.Assert("RH-009 success releases reservations and in_use",
		assertReleased(), fmt.Sprintf("global=%d provider:x=%d reservations=%d leases=%d",
			quotaInUse(t, db, "global"), quotaInUse(t, db, "provider:x"), countReservations(t, db), countLeases(t, db)), "INV-01")

	// Failure path: claim -> start -> complete failed (non-retryable).
	// Clear the 19 queued tasks left behind by the concurrent quota probe so
	// that the next Claim deterministically picks the newly seeded task.
	// resetTaskData also resets quotas.in_use to 0; this is safe only because
	// the success-path assertion above already proved in_use, reservations and
	// leases are all zero here, so the reset cannot mask a leak.
	resetTaskData(t, db)
	failTask, _ := seedQueuedTask(t, db, "x", 1, 0)
	res, err = rawClaimWith(api.URL, pg.DefaultDaemonToken, inc, uuid.NewString(), "1.0.0", []string{"x"}, 1)
	if err != nil || res == nil || res.Status != http.StatusOK {
		t.Fatalf("failure path claim: %s", wireSummary(res, err))
	}
	failLease := decodeWire[wireClaimResponse](t, res, "failure path claim")
	if failLease.TaskID != failTask {
		t.Fatalf("failure path claimed task %s, want %s", failLease.TaskID, failTask)
	}
	if res, err := rawStartFor(api.URL, pg.DefaultDaemonToken, inc, failLease); err != nil || res == nil || res.Status != http.StatusOK {
		t.Fatalf("failure path start: %s", wireSummary(res, err))
	}
	if res, err := rawCompleteFor(api.URL, pg.DefaultDaemonToken, inc, failLease, "failed", "setup_error", ""); err != nil || res == nil || res.Status != http.StatusOK {
		t.Fatalf("failure path complete: %s", wireSummary(res, err))
	}
	failRow := requireTaskStatus(t, db, failTask, "failed", "failure path")
	if !failRow.ErrorCode.Valid || failRow.ErrorCode.String != "setup_error" {
		t.Fatalf("failure path task error_code = %q, want setup_error", failRow.ErrorCode.String)
	}
	c.Assert("RH-009 failed completion releases reservations and in_use",
		quotaInUse(t, db, "global") == 0 && quotaInUse(t, db, "provider:x") == 0 &&
			countReservations(t, db) == 0 && countLeases(t, db) == 0,
		fmt.Sprintf("global=%d provider:x=%d reservations=%d leases=%d",
			quotaInUse(t, db, "global"), quotaInUse(t, db, "provider:x"), countReservations(t, db), countLeases(t, db)), "INV-01")

	// Reclaim path: claim -> lease expires -> ReconcileOnce releases.
	reclaimTask, _ := seedQueuedTask(t, db, "x", 1, 0)
	res, err = rawClaimWith(api.URL, pg.DefaultDaemonToken, inc, uuid.NewString(), "1.0.0", []string{"x"}, 1)
	if err != nil || res == nil || res.Status != http.StatusOK {
		t.Fatalf("reclaim path claim: %s", wireSummary(res, err))
	}
	reclaimLease := decodeWire[wireClaimResponse](t, res, "reclaim path claim")
	if reclaimLease.TaskID != reclaimTask {
		t.Fatalf("reclaim path claimed task %s, want %s", reclaimLease.TaskID, reclaimTask)
	}
	expireLeaseNow(t, db, reclaimTask)
	rec := reconcileOnce(t, api)
	if rec.ExpiredLeases != 1 {
		t.Fatalf("reclaim pass ExpiredLeases = %d, want 1", rec.ExpiredLeases)
	}
	reclaimRow := requireTaskStatus(t, db, reclaimTask, "failed", "reclaim path")
	if !reclaimRow.ErrorCode.Valid || reclaimRow.ErrorCode.String != "lease_expired" {
		t.Fatalf("reclaim path task error_code = %q, want lease_expired", reclaimRow.ErrorCode.String)
	}
	reclaimAttempt := getAttemptRow(t, db, reclaimLease.AttemptID)
	if reclaimAttempt.Status != "lease_expired" || reclaimAttempt.TerminationConfirmed || reclaimAttempt.ExecutionCleanupStatus != "unknown" {
		t.Fatalf("reclaim attempt = (status=%s, confirmed=%t, cleanup=%s), want (lease_expired, false, unknown)",
			reclaimAttempt.Status, reclaimAttempt.TerminationConfirmed, reclaimAttempt.ExecutionCleanupStatus)
	}
	if len(reclaimAttempt.ResultFingerprint) != 0 {
		t.Fatalf("reclaim attempt has non-empty result_fingerprint")
	}
	c.Assert("RH-009 reclaim releases reservations and in_use",
		quotaInUse(t, db, "global") == 0 && quotaInUse(t, db, "provider:x") == 0 &&
			countReservations(t, db) == 0 && countLeases(t, db) == 0,
		fmt.Sprintf("global=%d provider:x=%d reservations=%d leases=%d",
			quotaInUse(t, db, "global"), quotaInUse(t, db, "provider:x"), countReservations(t, db), countLeases(t, db)), "INV-01")

	// Complete vs Reconciler race: the reservation set is released once.
	raceTask, _ := seedQueuedTask(t, db, "x", 1, 0)
	res, err = rawClaimWith(api.URL, pg.DefaultDaemonToken, inc, uuid.NewString(), "1.0.0", []string{"x"}, 1)
	if err != nil || res == nil || res.Status != http.StatusOK {
		t.Fatalf("race path claim: %s", wireSummary(res, err))
	}
	raceLease := decodeWire[wireClaimResponse](t, res, "race path claim")
	if raceLease.TaskID != raceTask {
		t.Fatalf("race path claimed task %s, want %s", raceLease.TaskID, raceTask)
	}
	if res, err := rawStartFor(api.URL, pg.DefaultDaemonToken, inc, raceLease); err != nil || res == nil || res.Status != http.StatusOK {
		t.Fatalf("race path start: %s", wireSummary(res, err))
	}
	expireLeaseNow(t, db, raceTask)

	var (
		completeRes *wireResult
		completeErr error
	)
	// Run the early-expired Complete and ReconcileOnce concurrently.
	var raceWG sync.WaitGroup
	raceCtx2, raceCancel2 := context.WithTimeout(context.Background(), 30*time.Second)
	defer raceCancel2()
	barrier2 := pg.NewBarrier(2)
	raceWG.Add(2)
	go func() {
		defer raceWG.Done()
		if werr := barrier2.Wait(raceCtx2); werr != nil {
			completeErr = werr
			return
		}
		completeRes, completeErr = rawCompleteFor(api.URL, pg.DefaultDaemonToken, inc, raceLease, "succeeded", "", "")
	}()
	var rec2 schedulerResult
	go func() {
		defer raceWG.Done()
		if werr := barrier2.Wait(raceCtx2); werr != nil {
			rec2.err = werr
			return
		}
		rec2.res, rec2.err = api.ReconcileOnce(raceCtx2)
	}()
	raceWG.Wait()

	completeFailedAsExpected := wireErrorIs(completeRes, completeErr, http.StatusConflict, "STALE_LEASE")
	c.Assert("RH-009 expired Complete loses with STALE_LEASE",
		completeFailedAsExpected,
		fmt.Sprintf("complete: %s", wireSummary(completeRes, completeErr)), "D4")
	if rec2.err != nil {
		t.Fatalf("race ReconcileOnce error: %v", rec2.err)
	}
	if rec2.res.ExpiredLeases == 0 {
		rec3 := reconcileOnce(t, api)
		if rec3.ExpiredLeases != 1 {
			t.Fatalf("follow-up reconcile ExpiredLeases = %d, want 1", rec3.ExpiredLeases)
		}
	}
	raceRow := requireTaskStatus(t, db, raceTask, "failed", "race path")
	if !raceRow.ErrorCode.Valid || raceRow.ErrorCode.String != "lease_expired" {
		t.Fatalf("race path task error_code = %q, want lease_expired", raceRow.ErrorCode.String)
	}
	if raceRow.CurrentAttemptID.Valid {
		t.Fatalf("race path current_attempt_id is still set")
	}
	c.Assert("RH-009 concurrent Complete/Reconcile releases quota once",
		quotaInUse(t, db, "global") == 0 && quotaInUse(t, db, "provider:x") == 0 &&
			countReservations(t, db) == 0 && countLeases(t, db) == 0,
		fmt.Sprintf("global=%d provider:x=%d reservations=%d leases=%d",
			quotaInUse(t, db, "global"), quotaInUse(t, db, "provider:x"), countReservations(t, db), countLeases(t, db)), "INV-01")
	again := reconcileOnce(t, api)
	c.Assert("RH-009 follow-up reconcile is a no-op",
		again.ExpiredLeases == 0 && again.Skipped == 0 && again.Requeued == 0,
		fmt.Sprintf("expired=%d skipped=%d requeued=%d", again.ExpiredLeases, again.Skipped, again.Requeued), "D6")

	verifyQuotaInvariants(t, db)
}

type schedulerResult struct {
	res scheduler.ReconcileResult
	err error
}
