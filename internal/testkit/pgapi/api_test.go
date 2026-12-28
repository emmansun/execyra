package pgapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/emmansun/execyra/internal/scheduler"
	"github.com/emmansun/execyra/internal/task"
	"github.com/emmansun/execyra/internal/testkit/pg"
	"github.com/emmansun/execyra/internal/testkit/pgapi"
)

func mustUUIDv7(t *testing.T) uuid.UUID {
	t.Helper()
	id, err := uuid.NewV7()
	if err != nil {
		t.Fatalf("uuid.NewV7: %v", err)
	}
	return id
}

func postJSON(url, token string, body any) (int, []byte, error) {
	var reader io.Reader
	if body != nil {
		payload, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		reader = bytes.NewReader(payload)
	}
	req, err := http.NewRequest(http.MethodPost, url, reader)
	if err != nil {
		return 0, nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	client := &http.Client{Timeout: 30 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, nil, err
	}
	return resp.StatusCode, raw, nil
}

func errorCodeOf(body []byte) string {
	var env struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	_ = json.Unmarshal(body, &env)
	return env.Error.Code
}

type claimResponse struct {
	TaskID    uuid.UUID `json:"task_id"`
	AttemptID uuid.UUID `json:"attempt_id"`
	Epoch     int64     `json:"epoch"`
	Token     string    `json:"token"`
	ExpiresAt time.Time `json:"expires_at"`
}

func TestRaceRegisterClaimAndRestart(t *testing.T) {
	db := pg.NewMigrated(t)
	api := pgapi.StartAPI(t, db, pgapi.APIConfig{LeaseTTL: 30 * time.Second})

	// Create a queued task via the management API.
	res := api.Do(t, http.MethodPost, "/v1/tasks", pg.DefaultManagementToken, map[string]any{
		"provider":    pg.DefaultProvider,
		"repo_url":    pg.DefaultRepoURL,
		"ref":         pg.DefaultRef,
		"instruction": "race task",
	})
	if res.StatusCode != http.StatusCreated {
		t.Fatalf("create task status = %d, body = %s", res.StatusCode, res.Body)
	}
	var snap scheduler.TaskSnapshot
	res.DecodeJSON(t, &snap)

	i1 := mustUUIDv7(t)
	res = api.Do(t, http.MethodPost, "/internal/daemons/register", pg.DefaultDaemonToken, map[string]any{
		"incarnation_id": i1.String(),
		"version":        "1.0.0",
		"capabilities":   map[string]any{"providers": []string{pg.DefaultProvider}},
	})
	if res.StatusCode != http.StatusOK {
		t.Fatalf("register I1 status = %d, body = %s", res.StatusCode, res.Body)
	}

	i2 := mustUUIDv7(t)
	requestID := mustUUIDv7(t)
	claimBody := map[string]any{
		"request_id":      requestID.String(),
		"incarnation_id":  i1.String(),
		"version":         "1.0.0",
		"capabilities":    map[string]any{"providers": []string{pg.DefaultProvider}},
		"providers":       []string{pg.DefaultProvider},
		"available_slots": 1,
	}
	registerBody := map[string]any{
		"incarnation_id": i2.String(),
		"version":        "2.0.0",
		"capabilities":   map[string]any{"providers": []string{pg.DefaultProvider}},
	}

	var (
		registerStatus int
		claimStatus    int
		claimBodyRaw   []byte
	)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	registerErr, claimErr := pg.RaceRegisterClaim(ctx,
		func(context.Context) error {
			status, _, err := postJSON(api.URL+"/internal/daemons/register", pg.DefaultDaemonToken, registerBody)
			registerStatus = status
			return err
		},
		func(context.Context) error {
			status, raw, err := postJSON(api.URL+"/internal/claims", pg.DefaultDaemonToken, claimBody)
			claimStatus = status
			claimBodyRaw = raw
			return err
		},
	)
	if registerErr != nil || claimErr != nil {
		t.Fatalf("race transport errors: register=%v claim=%v", registerErr, claimErr)
	}
	if registerStatus != http.StatusOK {
		t.Fatalf("register I2 status = %d, want 200", registerStatus)
	}

	var attemptCount int
	if err := db.Pool.QueryRow(context.Background(), `SELECT COUNT(*) FROM attempts`).Scan(&attemptCount); err != nil {
		t.Fatalf("count attempts: %v", err)
	}
	switch claimStatus {
	case http.StatusOK:
		if attemptCount != 1 {
			t.Fatalf("attempt count after winning claim = %d, want 1", attemptCount)
		}
		var lease claimResponse
		if err := json.Unmarshal(claimBodyRaw, &lease); err != nil {
			t.Fatalf("decode lease: %v", err)
		}
		// I2 is current after both commits: the old incarnation's lease must be
		// unusable.
		status, raw, err := postJSON(api.URL+"/internal/attempts/"+lease.AttemptID.String()+"/heartbeat", pg.DefaultDaemonToken, map[string]any{
			"incarnation_id": i1.String(),
			"epoch":          lease.Epoch,
			"token":          lease.Token,
		})
		if err != nil {
			t.Fatalf("heartbeat transport: %v", err)
		}
		if status != http.StatusConflict || errorCodeOf(raw) != "STALE_INCARNATION" {
			t.Fatalf("old incarnation heartbeat = %d %s, want 409 STALE_INCARNATION", status, raw)
		}
	case http.StatusConflict:
		if code := errorCodeOf(claimBodyRaw); code != "STALE_INCARNATION" {
			t.Fatalf("claim error code = %q, want STALE_INCARNATION (body %s)", code, claimBodyRaw)
		}
		if attemptCount != 0 {
			t.Fatalf("attempt count after rejected claim = %d, want 0", attemptCount)
		}
	default:
		t.Fatalf("claim status = %d, body = %s", claimStatus, claimBodyRaw)
	}

	// The daemon's current incarnation must be I2 after the race.
	res = api.Do(t, http.MethodGet, "/v1/daemons", pg.DefaultManagementToken, nil)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("list daemons status = %d", res.StatusCode)
	}
	var daemons struct {
		Daemons []scheduler.DaemonView `json:"daemons"`
	}
	res.DecodeJSON(t, &daemons)
	if len(daemons.Daemons) != 1 || daemons.Daemons[0].CurrentIncarnationID == nil ||
		*daemons.Daemons[0].CurrentIncarnationID != i2 {
		t.Fatalf("daemons after race = %+v, want current incarnation %s", daemons.Daemons, i2)
	}
}

func TestAPIStartAndRestartPreservesState(t *testing.T) {
	db := pg.NewMigrated(t)
	api := pgapi.StartAPI(t, db, pgapi.APIConfig{LeaseTTL: 30 * time.Second})
	originalURL := api.URL

	res := api.Do(t, http.MethodPost, "/v1/tasks", pg.DefaultManagementToken, map[string]any{
		"provider":    pg.DefaultProvider,
		"repo_url":    pg.DefaultRepoURL,
		"ref":         pg.DefaultRef,
		"instruction": "restart task",
	})
	if res.StatusCode != http.StatusCreated {
		t.Fatalf("create task status = %d, body = %s", res.StatusCode, res.Body)
	}
	var created scheduler.TaskSnapshot
	res.DecodeJSON(t, &created)

	incarnation := mustUUIDv7(t)
	res = api.Do(t, http.MethodPost, "/internal/daemons/register", pg.DefaultDaemonToken, map[string]any{
		"incarnation_id": incarnation.String(),
		"version":        "1.0.0",
		"capabilities":   map[string]any{"providers": []string{pg.DefaultProvider}},
	})
	if res.StatusCode != http.StatusOK {
		t.Fatalf("register status = %d, body = %s", res.StatusCode, res.Body)
	}

	res = api.Do(t, http.MethodPost, "/internal/claims", pg.DefaultDaemonToken, map[string]any{
		"request_id":      uuid.New().String(),
		"incarnation_id":  incarnation.String(),
		"version":         "1.0.0",
		"capabilities":    map[string]any{"providers": []string{pg.DefaultProvider}},
		"providers":       []string{pg.DefaultProvider},
		"available_slots": 1,
	})
	if res.StatusCode != http.StatusOK {
		t.Fatalf("claim status = %d, body = %s", res.StatusCode, res.Body)
	}
	var lease claimResponse
	res.DecodeJSON(t, &lease)
	if lease.TaskID != created.ID {
		t.Fatalf("lease task = %s, want %s", lease.TaskID, created.ID)
	}

	api.Restart(t)
	if api.URL != originalURL {
		t.Fatalf("API URL changed across Restart: %q -> %q", originalURL, api.URL)
	}

	res = api.Do(t, http.MethodGet, "/v1/tasks/"+created.ID.String(), pg.DefaultManagementToken, nil)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("get task after restart status = %d, body = %s", res.StatusCode, res.Body)
	}
	var afterRestart scheduler.TaskSnapshot
	res.DecodeJSON(t, &afterRestart)
	if afterRestart.Status != task.StatusLeased {
		t.Fatalf("task status after restart = %q, want leased", afterRestart.Status)
	}
	if afterRestart.CurrentAttempt == nil || afterRestart.CurrentAttempt.ID != lease.AttemptID {
		t.Fatalf("current attempt after restart = %+v, want %s", afterRestart.CurrentAttempt, lease.AttemptID)
	}

	// Heartbeat and Complete must work through the restarted handler/pool.
	res = api.Do(t, http.MethodPost, "/internal/attempts/"+lease.AttemptID.String()+"/heartbeat", pg.DefaultDaemonToken, map[string]any{
		"incarnation_id": incarnation.String(),
		"epoch":          lease.Epoch,
		"token":          lease.Token,
	})
	if res.StatusCode != http.StatusOK {
		t.Fatalf("heartbeat after restart status = %d, body = %s", res.StatusCode, res.Body)
	}

	res = api.Do(t, http.MethodPost, "/internal/attempts/"+lease.AttemptID.String()+"/start", pg.DefaultDaemonToken, map[string]any{
		"incarnation_id": incarnation.String(),
		"epoch":          lease.Epoch,
		"token":          lease.Token,
	})
	if res.StatusCode != http.StatusOK {
		t.Fatalf("start after restart status = %d, body = %s", res.StatusCode, res.Body)
	}

	res = api.Do(t, http.MethodPost, "/internal/attempts/"+lease.AttemptID.String()+"/complete", pg.DefaultDaemonToken, map[string]any{
		"incarnation_id": incarnation.String(),
		"epoch":          lease.Epoch,
		"token":          lease.Token,
		"outcome":        "succeeded",
	})
	if res.StatusCode != http.StatusOK {
		t.Fatalf("complete after restart status = %d, body = %s", res.StatusCode, res.Body)
	}
	var envelope scheduler.CompletionEnvelope
	res.DecodeJSON(t, &envelope)
	if envelope.CommittedTaskStatus != task.StatusSucceeded || envelope.IdempotentReplay {
		t.Fatalf("completion envelope = %+v", envelope)
	}
	db.AssertQuotaInvariants(t, context.Background())
}

func TestRestartWithConfigRotatesLeaseKeysAndKeepsURL(t *testing.T) {
	db := pg.NewMigrated(t)
	secretV1 := []byte("execyra-pgapi-lease-secret-v1-0001")
	secretV2 := []byte("execyra-pgapi-lease-secret-v2-0001")
	api := pgapi.StartAPI(t, db, pgapi.APIConfig{
		LeaseSecret:     secretV1,
		LeaseKeyVersion: 1,
		LeaseTTL:        30 * time.Second,
	})
	originalURL := api.URL

	createTask := func(instruction string) uuid.UUID {
		t.Helper()
		res := api.Do(t, http.MethodPost, "/v1/tasks", pg.DefaultManagementToken, map[string]any{
			"provider":    pg.DefaultProvider,
			"repo_url":    pg.DefaultRepoURL,
			"ref":         pg.DefaultRef,
			"instruction": instruction,
		})
		if res.StatusCode != http.StatusCreated {
			t.Fatalf("create task status = %d, body = %s", res.StatusCode, res.Body)
		}
		var snap scheduler.TaskSnapshot
		res.DecodeJSON(t, &snap)
		return snap.ID
	}
	registerAndClaim := func(token string) (uuid.UUID, claimResponse) {
		t.Helper()
		incarnation := mustUUIDv7(t)
		res := api.Do(t, http.MethodPost, "/internal/daemons/register", token, map[string]any{
			"incarnation_id": incarnation.String(),
			"version":        "1.0.0",
			"capabilities":   map[string]any{"providers": []string{pg.DefaultProvider}},
		})
		if res.StatusCode != http.StatusOK {
			t.Fatalf("register status = %d, body = %s", res.StatusCode, res.Body)
		}
		res = api.Do(t, http.MethodPost, "/internal/claims", token, map[string]any{
			"request_id":      uuid.New().String(),
			"incarnation_id":  incarnation.String(),
			"version":         "1.0.0",
			"capabilities":    map[string]any{"providers": []string{pg.DefaultProvider}},
			"providers":       []string{pg.DefaultProvider},
			"available_slots": 1,
		})
		if res.StatusCode != http.StatusOK {
			t.Fatalf("claim status = %d, body = %s", res.StatusCode, res.Body)
		}
		var lease claimResponse
		res.DecodeJSON(t, &lease)
		return incarnation, lease
	}

	createTask("rotation task 1")
	incarnation1, lease1 := registerAndClaim(pg.DefaultDaemonToken)
	if lease1.Token == "" || lease1.Token[0] != 'k' {
		t.Fatalf("lease1 token = %q, want key-version prefixed token", lease1.Token)
	}

	// Rotate the lease key while keeping the previous secret configured: the
	// same URL keeps serving and leases signed with v1 still verify.
	api.RestartWithConfig(t, pgapi.APIConfig{
		LeaseSecret:             secretV2,
		LeaseSecretPrevious:     secretV1,
		LeaseKeyVersion:         2,
		LeasePreviousKeyVersion: 1,
		LeaseTTL:                30 * time.Second,
	})
	if api.URL != originalURL {
		t.Fatalf("API URL changed across RestartWithConfig: %q -> %q", originalURL, api.URL)
	}
	res := api.Do(t, http.MethodPost, "/internal/attempts/"+lease1.AttemptID.String()+"/heartbeat", pg.DefaultDaemonToken, map[string]any{
		"incarnation_id": incarnation1.String(),
		"epoch":          lease1.Epoch,
		"token":          lease1.Token,
	})
	if res.StatusCode != http.StatusOK {
		t.Fatalf("heartbeat with previous-key token after rotation = %d, body = %s", res.StatusCode, res.Body)
	}

	// A new claim after rotation is signed with the new key version.
	createTask("rotation task 2")
	incarnation2, lease2 := registerAndClaim(pg.DefaultDaemonToken2)
	if lease2.Token == "" || lease2.Token[:3] != "k2." {
		t.Fatalf("lease2 token = %q, want k2. prefix after rotation", lease2.Token)
	}

	for _, step := range []struct {
		incarnation uuid.UUID
		lease       claimResponse
		token       string
	}{
		{incarnation1, lease1, pg.DefaultDaemonToken},
		{incarnation2, lease2, pg.DefaultDaemonToken2},
	} {
		res := api.Do(t, http.MethodPost, "/internal/attempts/"+step.lease.AttemptID.String()+"/start", step.token, map[string]any{
			"incarnation_id": step.incarnation.String(),
			"epoch":          step.lease.Epoch,
			"token":          step.lease.Token,
		})
		if res.StatusCode != http.StatusOK {
			t.Fatalf("start after rotation = %d, body = %s", res.StatusCode, res.Body)
		}
		res = api.Do(t, http.MethodPost, "/internal/attempts/"+step.lease.AttemptID.String()+"/complete", step.token, map[string]any{
			"incarnation_id": step.incarnation.String(),
			"epoch":          step.lease.Epoch,
			"token":          step.lease.Token,
			"outcome":        "succeeded",
		})
		if res.StatusCode != http.StatusOK {
			t.Fatalf("complete after rotation = %d, body = %s", res.StatusCode, res.Body)
		}
	}
	db.AssertQuotaInvariants(t, context.Background())
}
