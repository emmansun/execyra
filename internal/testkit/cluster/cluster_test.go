package cluster_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/emmansun/execyra/internal/testkit/cluster"
	"github.com/emmansun/execyra/internal/testkit/fakedaemon"
	"github.com/emmansun/execyra/internal/testkit/pg"
)

type httpReply struct {
	StatusCode int
	Body       []byte
}

func doRequest(t *testing.T, method, url, token string, body any) httpReply {
	t.Helper()
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal request body: %v", err)
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, url, reader)
	if err != nil {
		t.Fatalf("new request %s %s: %v", method, url, err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	client := &http.Client{Timeout: 15 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response for %s %s: %v", method, url, err)
	}
	return httpReply{StatusCode: resp.StatusCode, Body: raw}
}

func errorCodeOf(raw []byte) string {
	var env struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	_ = json.Unmarshal(raw, &env)
	return env.Error.Code
}

func assertUnauthorized(t *testing.T, baseURL string) {
	t.Helper()
	reply := doRequest(t, http.MethodGet, baseURL+"/v1/tasks", "", nil)
	if reply.StatusCode != http.StatusUnauthorized || errorCodeOf(reply.Body) != "UNAUTHORIZED" {
		t.Fatalf("GET %s/v1/tasks = %d %s, want 401 UNAUTHORIZED",
			baseURL, reply.StatusCode, reply.Body)
	}
}

func createTaskVia(t *testing.T, baseURL, instruction string) uuid.UUID {
	t.Helper()
	reply := doRequest(t, http.MethodPost, baseURL+"/v1/tasks", pg.DefaultManagementToken, map[string]any{
		"provider":    pg.DefaultProvider,
		"repo_url":    pg.DefaultRepoURL,
		"ref":         pg.DefaultRef,
		"instruction": instruction,
	})
	if reply.StatusCode != http.StatusCreated {
		t.Fatalf("create task via %s = %d %s, want 201", baseURL, reply.StatusCode, reply.Body)
	}
	var snap struct {
		ID uuid.UUID `json:"id"`
	}
	if err := json.Unmarshal(reply.Body, &snap); err != nil {
		t.Fatalf("decode task snapshot: %v", err)
	}
	if snap.ID == uuid.Nil {
		t.Fatalf("created task id is nil")
	}
	return snap.ID
}

func taskStatusVia(t *testing.T, baseURL string, taskID uuid.UUID) string {
	t.Helper()
	reply := doRequest(t, http.MethodGet, baseURL+"/v1/tasks/"+taskID.String(), pg.DefaultManagementToken, nil)
	if reply.StatusCode != http.StatusOK {
		t.Fatalf("get task via %s = %d %s, want 200", baseURL, reply.StatusCode, reply.Body)
	}
	var snap struct {
		Status string `json:"status"`
	}
	if err := json.Unmarshal(reply.Body, &snap); err != nil {
		t.Fatalf("decode task snapshot: %v", err)
	}
	return snap.Status
}

func probeReachable(baseURL string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 750*time.Millisecond)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/v1/tasks", nil)
	if err != nil {
		return err
	}
	client := &http.Client{Timeout: 750 * time.Millisecond}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	_ = resp.Body.Close()
	return nil
}

func attemptURL(baseURL string, attemptID uuid.UUID, action string) string {
	return baseURL + "/internal/attempts/" + attemptID.String() + "/" + action
}

func TestClusterSharedSecretsRotationQuotasAndLogs(t *testing.T) {
	db := pg.NewMigrated(t)
	currentSecret := []byte("execyra-cluster-current-secret-0001")
	previousSecret := []byte("execyra-cluster-previous-secret-0001")

	c := cluster.StartCluster(t, db, 2,
		cluster.WithLeaseRotation(currentSecret, 2, previousSecret, 1),
		cluster.WithLeaseTTL(30*time.Second),
		cluster.WithEnabledProviders("codex", "claude"),
		cluster.WithRepoAllowlist("github.com", "gitlab.example.com"),
		cluster.WithQuotas(map[string]int{"global": 7, "provider:codex": 5}),
		cluster.WithBootstrapTokens(pg.DefaultManagementToken, []pg.DaemonToken{
			{DaemonID: pg.DefaultDaemonID, Token: pg.DefaultDaemonToken},
		}),
	)
	nodes := c.Nodes()
	if len(nodes) != 2 {
		t.Fatalf("cluster size = %d, want 2", len(nodes))
	}
	seenURLs := map[string]bool{}
	seenAddrs := map[string]bool{}
	seenPIDs := map[int]bool{}
	for _, node := range nodes {
		if !strings.HasPrefix(node.URL, "http://127.0.0.1:") {
			t.Fatalf("node %d URL = %q, want loopback http URL", node.Index, node.URL)
		}
		if seenURLs[node.URL] || seenAddrs[node.ListenAddr] || seenPIDs[node.PID] || node.PID == 0 {
			t.Fatalf("node %d shares URL/addr/PID with another node: url=%s addr=%s pid=%d",
				node.Index, node.URL, node.ListenAddr, node.PID)
		}
		seenURLs[node.URL] = true
		seenAddrs[node.ListenAddr] = true
		seenPIDs[node.PID] = true
		assertUnauthorized(t, node.URL)

		logs := node.Logs()
		if !strings.Contains(logs, `"service":"execyra-api"`) ||
			!strings.Contains(logs, `"starting execyra-api"`) ||
			!strings.Contains(logs, node.ListenAddr) {
			t.Fatalf("node %d logs missing startup markers/listen addr:\n%s", node.Index, logs)
		}
		for _, secret := range []string{
			string(currentSecret), string(previousSecret),
			pg.DefaultDaemonToken, pg.DefaultDaemonToken2, pg.DefaultManagementToken,
		} {
			if secret != "" && strings.Contains(logs, secret) {
				t.Fatalf("node %d logs leaked secret %q:\n%s", node.Index, secret, logs)
			}
		}
	}
	if urls := c.URLs(); len(urls) != 2 || urls[0] != nodes[0].URL || urls[1] != nodes[1].URL {
		t.Fatalf("URLs() = %v, want [%s %s]", urls, nodes[0].URL, nodes[1].URL)
	}

	// Explicit quotas were seeded and no default scopes were invented.
	gotQuotas := map[string]pg.Quota{}
	for _, q := range db.ListQuotas(t) {
		gotQuotas[q.ScopeKey] = q
	}
	if len(gotQuotas) != 2 {
		t.Fatalf("quota scopes = %+v, want exactly global and provider:codex", gotQuotas)
	}
	if q := gotQuotas["global"]; q.Limit != 7 || q.InUse != 0 {
		t.Fatalf("global quota = %+v, want limit 7 in_use 0", q)
	}
	if q := gotQuotas["provider:codex"]; q.Limit != 5 || q.InUse != 0 {
		t.Fatalf("provider:codex quota = %+v, want limit 5 in_use 0", q)
	}

	// Only the explicitly bootstrapped daemon token is accepted.
	unbootstrapped := doRequest(t, http.MethodPost, nodes[0].URL+"/internal/daemons/register", pg.DefaultDaemonToken2, map[string]any{
		"incarnation_id": uuid.New().String(),
		"version":        "1.0.0",
	})
	if unbootstrapped.StatusCode != http.StatusUnauthorized || errorCodeOf(unbootstrapped.Body) != "UNAUTHORIZED" {
		t.Fatalf("register with unbootstrapped token = %d %s, want 401 UNAUTHORIZED",
			unbootstrapped.StatusCode, unbootstrapped.Body)
	}

	// Claim on node 0, then heartbeat/start/complete across both processes:
	// the lease token signed with key version 2 verifies on every node.
	taskID := createTaskVia(t, nodes[0].URL, "cross-process lease task")
	d, err := fakedaemon.New(fakedaemon.Config{
		BaseURL:   nodes[0].URL,
		DaemonID:  pg.DefaultDaemonID,
		Token:     pg.DefaultDaemonToken,
		Providers: []string{pg.DefaultProvider},
	})
	if err != nil {
		t.Fatalf("fakedaemon.New: %v", err)
	}
	d.Register().RequireOK(t)
	d.Claim().RequireOK(t)
	lease := d.CurrentLease()
	if lease == nil || lease.TaskID != taskID {
		t.Fatalf("lease after claim on node 0 = %+v, want task %s", lease, taskID)
	}
	if !strings.HasPrefix(lease.Token, "k2.") {
		t.Fatalf("lease token = %q, want k2. prefix from shared LEASE_KEY_VERSION=2", lease.Token)
	}

	hb := doRequest(t, http.MethodPost, attemptURL(nodes[1].URL, lease.AttemptID, "heartbeat"), pg.DefaultDaemonToken, map[string]any{
		"incarnation_id": d.IncarnationID().String(),
		"epoch":          lease.Epoch,
		"token":          lease.Token,
	})
	if hb.StatusCode != http.StatusOK {
		t.Fatalf("heartbeat on node 1 = %d %s, want 200 (token must verify across processes)", hb.StatusCode, hb.Body)
	}
	var hbBody struct {
		ExpiresAt  time.Time `json:"expires_at"`
		TaskStatus string    `json:"task_status"`
	}
	if err := json.Unmarshal(hb.Body, &hbBody); err != nil {
		t.Fatalf("decode heartbeat body: %v", err)
	}
	if hbBody.TaskStatus != "leased" || !hbBody.ExpiresAt.After(time.Now().UTC()) {
		t.Fatalf("heartbeat body = %+v, want leased future expiry", hbBody)
	}

	startReply := doRequest(t, http.MethodPost, attemptURL(nodes[1].URL, lease.AttemptID, "start"), pg.DefaultDaemonToken, map[string]any{
		"incarnation_id": d.IncarnationID().String(),
		"epoch":          lease.Epoch,
		"token":          lease.Token,
	})
	if startReply.StatusCode != http.StatusOK {
		t.Fatalf("start on node 1 = %d %s, want 200", startReply.StatusCode, startReply.Body)
	}
	var startBody struct {
		TaskStatus    string `json:"task_status"`
		AttemptStatus string `json:"attempt_status"`
	}
	if err := json.Unmarshal(startReply.Body, &startBody); err != nil {
		t.Fatalf("decode start body: %v", err)
	}
	if startBody.TaskStatus != "running" || startBody.AttemptStatus != "running" {
		t.Fatalf("start body = %+v, want running/running", startBody)
	}

	completeReply := doRequest(t, http.MethodPost, attemptURL(nodes[0].URL, lease.AttemptID, "complete"), pg.DefaultDaemonToken, map[string]any{
		"incarnation_id": d.IncarnationID().String(),
		"epoch":          lease.Epoch,
		"token":          lease.Token,
		"outcome":        "succeeded",
	})
	if completeReply.StatusCode != http.StatusOK {
		t.Fatalf("complete on node 0 = %d %s, want 200", completeReply.StatusCode, completeReply.Body)
	}
	var envelope struct {
		CommittedTaskStatus string `json:"committed_task_status"`
		IdempotentReplay    bool   `json:"idempotent_replay"`
	}
	if err := json.Unmarshal(completeReply.Body, &envelope); err != nil {
		t.Fatalf("decode completion envelope: %v", err)
	}
	if envelope.CommittedTaskStatus != "succeeded" || envelope.IdempotentReplay {
		t.Fatalf("completion envelope = %+v, want succeeded/committed", envelope)
	}
	if got := taskStatusVia(t, nodes[1].URL, taskID); got != "succeeded" {
		t.Fatalf("task status via node 1 = %q, want succeeded", got)
	}
	db.AssertQuotaInvariants(t, context.Background())
	if q := quotaByScope(t, db, "global"); q.InUse != 0 {
		t.Fatalf("global quota in_use after completion = %d, want 0", q.InUse)
	}
}

func quotaByScope(t *testing.T, db *pg.DB, scope string) pg.Quota {
	t.Helper()
	for _, q := range db.ListQuotas(t) {
		if q.ScopeKey == scope {
			return q
		}
	}
	t.Fatalf("quota scope %q not found", scope)
	return pg.Quota{}
}

func TestClusterConcurrentIndependentProcesses(t *testing.T) {
	db := pg.NewMigrated(t)
	c := cluster.StartCluster(t, db, 2, cluster.WithLeaseTTL(30*time.Second))
	nodes := c.Nodes()
	if len(nodes) != 2 {
		t.Fatalf("cluster size = %d, want 2", len(nodes))
	}
	if nodes[0].PID == nodes[1].PID {
		t.Fatalf("nodes share PID %d", nodes[0].PID)
	}
	taskA := createTaskVia(t, nodes[0].URL, "concurrent task a")
	taskB := createTaskVia(t, nodes[1].URL, "concurrent task b")

	daemons := make([]*fakedaemon.Daemon, 2)
	for i, spec := range []struct {
		url      string
		daemonID string
		token    string
	}{
		{nodes[0].URL, pg.DefaultDaemonID, pg.DefaultDaemonToken},
		{nodes[1].URL, pg.DefaultDaemonID2, pg.DefaultDaemonToken2},
	} {
		d, err := fakedaemon.New(fakedaemon.Config{
			BaseURL:   spec.url,
			DaemonID:  spec.daemonID,
			Token:     spec.token,
			Providers: []string{pg.DefaultProvider},
		})
		if err != nil {
			t.Fatalf("fakedaemon.New: %v", err)
		}
		d.Register().RequireOK(t)
		daemons[i] = d
	}

	// Both processes claim concurrently against the shared database using
	// their own connection pools.
	start := make(chan struct{})
	responses := make([]*fakedaemon.Response, len(daemons))
	var wg sync.WaitGroup
	for i, d := range daemons {
		wg.Add(1)
		go func(i int, d *fakedaemon.Daemon) {
			defer wg.Done()
			<-start
			responses[i] = d.Claim()
		}(i, d)
	}
	close(start)
	wg.Wait()

	for i, resp := range responses {
		resp.RequireOK(t)
		if d := daemons[i]; d.CurrentLease() == nil {
			t.Fatalf("daemon %d did not record a lease", i)
		}
	}
	lease1 := daemons[0].CurrentLease()
	lease2 := daemons[1].CurrentLease()
	if lease1.TaskID == lease2.TaskID || lease1.AttemptID == lease2.AttemptID {
		t.Fatalf("concurrent claims collided: lease1=%+v lease2=%+v", lease1, lease2)
	}
	gotTasks := map[uuid.UUID]bool{lease1.TaskID: true, lease2.TaskID: true}
	if !gotTasks[taskA] || !gotTasks[taskB] {
		t.Fatalf("claimed tasks = %v, want %s and %s", gotTasks, taskA, taskB)
	}
	if !strings.HasPrefix(lease1.Token, "k1.") || !strings.HasPrefix(lease2.Token, "k1.") {
		t.Fatalf("tokens = %q / %q, want k1. prefix", lease1.Token, lease2.Token)
	}
	var attemptCount int
	if err := db.Pool.QueryRow(context.Background(), `SELECT COUNT(*) FROM attempts`).Scan(&attemptCount); err != nil {
		t.Fatalf("count attempts: %v", err)
	}
	if attemptCount != 2 {
		t.Fatalf("attempt count = %d, want 2", attemptCount)
	}

	for i, d := range daemons {
		d.Start().RequireOK(t)
		env := d.Complete("succeeded").RequireOK(t).DecodeCompletion(t)
		if env.CommittedTaskStatus != "succeeded" || env.IdempotentReplay {
			t.Fatalf("daemon %d completion envelope = %+v", i, env)
		}
	}
	for _, taskID := range []uuid.UUID{taskA, taskB} {
		if got := taskStatusVia(t, nodes[1].URL, taskID); got != "succeeded" {
			t.Fatalf("task %s status = %q, want succeeded", taskID, got)
		}
	}
	db.AssertQuotaInvariants(t, context.Background())
}

func TestClusterRestartNodeRestartAllAndStop(t *testing.T) {
	db := pg.NewMigrated(t)
	c := cluster.StartCluster(t, db, 2, cluster.WithLeaseTTL(30*time.Second))
	oldNodes := c.Nodes()
	if len(oldNodes) != 2 {
		t.Fatalf("cluster size = %d, want 2", len(oldNodes))
	}
	old0, old1 := oldNodes[0], oldNodes[1]
	task1 := createTaskVia(t, old0.URL, "restart node task")

	d, err := fakedaemon.New(fakedaemon.Config{
		BaseURL:   old0.URL,
		DaemonID:  pg.DefaultDaemonID,
		Token:     pg.DefaultDaemonToken,
		Providers: []string{pg.DefaultProvider},
	})
	if err != nil {
		t.Fatalf("fakedaemon.New: %v", err)
	}
	d.Register().RequireOK(t)
	d.Claim().RequireOK(t)
	lease := d.CurrentLease()
	if lease == nil || lease.TaskID != task1 {
		t.Fatalf("lease after claim on node 0 = %+v, want task %s", lease, task1)
	}

	// Restart one node: new PID and new random port, old process gone, the
	// other node untouched, and the lease still works through the new process
	// because lease secrets and database state are shared.
	new0 := c.RestartNode(t, 0)
	if new0 == nil || new0.Index != 0 {
		t.Fatalf("RestartNode returned %+v", new0)
	}
	if new0.PID == old0.PID || new0.URL == old0.URL {
		t.Fatalf("restarted node kept old identity: old pid=%d url=%s, new pid=%d url=%s",
			old0.PID, old0.URL, new0.PID, new0.URL)
	}
	if !old0.Exited() {
		t.Fatalf("old node 0 process is still running")
	}
	if old0.URL != new0.URL {
		if err := probeReachable(old0.URL); err == nil {
			t.Fatalf("old node 0 URL %s is still reachable after restart", old0.URL)
		}
	}
	assertUnauthorized(t, new0.URL)
	still1 := c.Node(1)
	if still1 != old1 || old1.Exited() {
		t.Fatalf("node 1 was disturbed by node 0 restart: before=%p after=%p exited=%v",
			old1, still1, old1.Exited())
	}
	if got := taskStatusVia(t, new0.URL, task1); got != "leased" {
		t.Fatalf("task status via restarted node 0 = %q, want leased", got)
	}

	hb := doRequest(t, http.MethodPost, attemptURL(new0.URL, lease.AttemptID, "heartbeat"), pg.DefaultDaemonToken, map[string]any{
		"incarnation_id": d.IncarnationID().String(),
		"epoch":          lease.Epoch,
		"token":          lease.Token,
	})
	if hb.StatusCode != http.StatusOK {
		t.Fatalf("heartbeat on restarted node 0 = %d %s, want 200", hb.StatusCode, hb.Body)
	}
	startReply := doRequest(t, http.MethodPost, attemptURL(old1.URL, lease.AttemptID, "start"), pg.DefaultDaemonToken, map[string]any{
		"incarnation_id": d.IncarnationID().String(),
		"epoch":          lease.Epoch,
		"token":          lease.Token,
	})
	if startReply.StatusCode != http.StatusOK {
		t.Fatalf("start on node 1 = %d %s, want 200", startReply.StatusCode, startReply.Body)
	}
	completeReply := doRequest(t, http.MethodPost, attemptURL(new0.URL, lease.AttemptID, "complete"), pg.DefaultDaemonToken, map[string]any{
		"incarnation_id": d.IncarnationID().String(),
		"epoch":          lease.Epoch,
		"token":          lease.Token,
		"outcome":        "succeeded",
	})
	if completeReply.StatusCode != http.StatusOK {
		t.Fatalf("complete on restarted node 0 = %d %s, want 200", completeReply.StatusCode, completeReply.Body)
	}
	task2 := createTaskVia(t, new0.URL, "post restart queued task")

	// Whole-cluster restart: every node gets a new process/port; state persists.
	beforeRestart := c.Nodes()
	c.Restart(t)
	afterRestart := c.Nodes()
	if len(afterRestart) != len(beforeRestart) {
		t.Fatalf("node count changed across Restart: %d -> %d", len(beforeRestart), len(afterRestart))
	}
	for i := range afterRestart {
		oldNode, fresh := beforeRestart[i], afterRestart[i]
		if !oldNode.Exited() {
			t.Fatalf("node %d still running after cluster Restart", i)
		}
		if fresh.Index != i || fresh.PID == oldNode.PID || fresh.URL == oldNode.URL {
			t.Fatalf("cluster Restart node %d identity: old pid=%d url=%s, new index=%d pid=%d url=%s",
				i, oldNode.PID, oldNode.URL, fresh.Index, fresh.PID, fresh.URL)
		}
		if oldNode.URL != fresh.URL {
			if err := probeReachable(oldNode.URL); err == nil {
				t.Fatalf("old node %d URL %s still reachable after cluster Restart", i, oldNode.URL)
			}
		}
		assertUnauthorized(t, fresh.URL)
	}
	if got := taskStatusVia(t, afterRestart[0].URL, task1); got != "succeeded" {
		t.Fatalf("task1 status after cluster Restart = %q, want succeeded", got)
	}
	if got := taskStatusVia(t, afterRestart[1].URL, task2); got != "queued" {
		t.Fatalf("task2 status after cluster Restart = %q, want queued", got)
	}

	// StopNode leaves the rest of the cluster serving; Stop is idempotent and
	// makes every endpoint unreachable.
	c.StopNode(t, 1)
	if !afterRestart[1].Exited() {
		t.Fatalf("node 1 still running after StopNode")
	}
	if err := probeReachable(afterRestart[1].URL); err == nil {
		t.Fatalf("stopped node 1 URL still reachable")
	}
	if afterRestart[0].Exited() {
		t.Fatalf("node 0 exited when only node 1 was stopped")
	}
	assertUnauthorized(t, afterRestart[0].URL)

	if err := c.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	for i, node := range afterRestart {
		if !node.Exited() {
			t.Fatalf("node %d still running after Stop", i)
		}
		if err := probeReachable(node.URL); err == nil {
			t.Fatalf("node %d URL %s reachable after Stop", i, node.URL)
		}
	}
	if err := c.Stop(); err != nil {
		t.Fatalf("second Stop returned error: %v", err)
	}
}

func TestClusterStopGraceful(t *testing.T) {
	db := pg.NewMigrated(t)
	c := cluster.StartCluster(t, db, 2, cluster.WithLeaseTTL(30*time.Second))
	nodes := c.Nodes()
	idle, forced := nodes[0], nodes[1]

	// An idle node shuts down gracefully within the timeout. On Unix the
	// SIGTERM path must reach main's shutdown sequence; Windows cannot
	// deliver SIGTERM and falls back to a hard kill.
	if err := idle.StopGraceful(10 * time.Second); err != nil {
		t.Fatalf("StopGraceful(idle) = %v, want nil", err)
	}
	if !idle.Exited() {
		t.Fatalf("idle node %d still running after StopGraceful", idle.Index)
	}
	if err := probeReachable(idle.URL); err == nil {
		t.Fatalf("idle node URL %s still reachable after StopGraceful", idle.URL)
	}
	if runtime.GOOS != "windows" {
		logs := idle.Logs()
		if !strings.Contains(logs, `"shutdown complete"`) {
			t.Fatalf("idle node logs missing graceful shutdown completion:\n%s", logs)
		}
	}
	if err := idle.StopGraceful(time.Second); err != nil {
		t.Fatalf("second StopGraceful = %v, want nil", err)
	}

	// A timeout too small for a graceful exit must fall back to killing the
	// process; the process must be gone regardless of the returned error
	// (Windows always hard-kills and returns nil).
	err := forced.StopGraceful(time.Nanosecond)
	if runtime.GOOS == "windows" {
		if err != nil {
			t.Fatalf("StopGraceful on Windows = %v, want nil hard-kill fallback", err)
		}
	} else if err == nil {
		t.Fatalf("StopGraceful with 1ns timeout returned nil, want forced-kill error")
	}
	if !forced.Exited() {
		t.Fatalf("node %d still running after forced StopGraceful fallback", forced.Index)
	}
	if err := probeReachable(forced.URL); err == nil {
		t.Fatalf("forced node URL %s still reachable after StopGraceful fallback", forced.URL)
	}
}
