// Package pg provides a real PostgreSQL test fixture for execyra tests
// (task 7.1 foundation, used from batch 1 onward).
//
// Connection strategy:
//   - TEST_DATABASE_URL set: use that PostgreSQL instance (schema-per-test).
//   - otherwise: start one fixed postgres:16.4-alpine container per test
//     binary via testcontainers-go, shared by all tests (schema-per-test).
//     Tests are skipped only when the Docker provider is unavailable and
//     EXECYRA_REQUIRE_DOCKER is not "1"; any other container startup failure
//     fails the test. With EXECYRA_REQUIRE_DOCKER=1 a missing Docker provider
//     fails the test too, preventing an all-skip green run. Test packages
//     should call TerminateShared from TestMain for deterministic cleanup.
//
// Every fixture creates its own schema, sets search_path on the connection
// pool, and drops the schema on cleanup, so tests never share state.
package pg

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/emmansun/execyra/internal/store"
	"github.com/emmansun/execyra/migrations"
)

// Image is the pinned PostgreSQL image used when TEST_DATABASE_URL is unset.
const Image = "postgres:16.4-alpine"

const (
	startupTimeout          = 90 * time.Second
	containerStartupTimeout = 5 * time.Minute
)

var (
	sharedContainerMu  sync.Mutex
	sharedContainerCtr testcontainers.Container
	sharedContainerDSN string
	sharedContainerErr error
)

// sharedContainer starts the testcontainers PostgreSQL instance once per test
// binary and returns its DSN. Startup uses a background context with its own
// budget, independent of whichever test happens to trigger it; the container
// handle is retained so TerminateShared can stop it explicitly.
//
// The Docker provider is checked only when no container exists yet, so a
// transient provider hiccup cannot skip tests that reuse a running container.
// A real startup failure is cached and returned to every later caller so the
// suite fails fast instead of retrying a slow start per test.
func sharedContainer(t *testing.T) (string, error) {
	t.Helper()
	sharedContainerMu.Lock()
	defer sharedContainerMu.Unlock()
	if sharedContainerCtr != nil {
		return sharedContainerDSN, nil
	}
	if sharedContainerErr != nil {
		return "", sharedContainerErr
	}
	// Skip (via t.Skipf, which runs deferred unlocks) only when Docker/the
	// provider is clearly unavailable; Skip is never cached so a later test
	// can still start the container if the provider recovers. Setting
	// EXECYRA_REQUIRE_DOCKER=1 disables the skip so a missing Docker provider
	// surfaces as a startContainer error (t.Fatalf) instead of an all-skip
	// green run.
	if os.Getenv("EXECYRA_REQUIRE_DOCKER") != "1" {
		testcontainers.SkipIfProviderIsNotHealthy(t)
	}
	ctx, cancel := context.WithTimeout(context.Background(), containerStartupTimeout)
	defer cancel()
	container, dsn, err := startContainer(ctx)
	if err != nil {
		sharedContainerErr = err
		return "", err
	}
	sharedContainerCtr = container
	sharedContainerDSN = dsn
	return dsn, nil
}

// TerminateShared stops the shared testcontainers PostgreSQL container if this
// process started one. Test packages should call it from TestMain after
// m.Run() so the container is removed even when Ryuk is disabled or the
// process exits abruptly.
func TerminateShared() {
	sharedContainerMu.Lock()
	defer sharedContainerMu.Unlock()
	if sharedContainerCtr == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_ = sharedContainerCtr.Terminate(ctx)
	sharedContainerCtr = nil
	sharedContainerDSN = ""
	sharedContainerErr = nil
}

// DB is an isolated PostgreSQL schema with a connection pool.
type DB struct {
	// Pool is connected with search_path set to Schema.
	Pool *pgxpool.Pool
	// DSN includes search_path pointing at Schema.
	DSN string
	// Schema is the isolated schema owned by this fixture.
	Schema string

	adminDSN string
}

// New creates an isolated empty schema and a pool connected to it.
// If TEST_DATABASE_URL is unset and Docker is unavailable, the test is skipped
// unless EXECYRA_REQUIRE_DOCKER=1 is set.
func New(t *testing.T) *DB {
	t.Helper()

	adminDSN := strings.TrimSpace(os.Getenv("TEST_DATABASE_URL"))
	external := adminDSN != ""
	if !external {
		dsn, err := sharedContainer(t)
		if err != nil {
			t.Fatalf("start PostgreSQL testcontainer: %v", err)
		}
		adminDSN = dsn
	}

	ctx, cancel := context.WithTimeout(context.Background(), startupTimeout)
	defer cancel()

	adminPool, err := pgxpool.New(ctx, adminDSN)
	if err != nil {
		t.Fatalf("parse TEST_DATABASE_URL: %v", err)
	}
	if err := adminPool.Ping(ctx); err != nil {
		adminPool.Close()
		t.Fatalf("ping test database: %v", err)
	}

	schema := "test_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if _, err := adminPool.Exec(ctx, `CREATE SCHEMA `+quoteIdent(schema)); err != nil {
		adminPool.Close()
		t.Fatalf("create test schema %s: %v", schema, err)
	}

	schemaDSN, err := withSearchPath(adminDSN, schema)
	if err != nil {
		_, _ = adminPool.Exec(context.Background(), `DROP SCHEMA `+quoteIdent(schema)+` CASCADE`)
		adminPool.Close()
		t.Fatalf("build schema DSN: %v", err)
	}

	pool, err := pgxpool.New(ctx, schemaDSN)
	if err != nil {
		_, _ = adminPool.Exec(context.Background(), `DROP SCHEMA `+quoteIdent(schema)+` CASCADE`)
		adminPool.Close()
		t.Fatalf("create test pool: %v", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		_, _ = adminPool.Exec(context.Background(), `DROP SCHEMA `+quoteIdent(schema)+` CASCADE`)
		adminPool.Close()
		t.Fatalf("ping test pool: %v", err)
	}

	db := &DB{Pool: pool, DSN: schemaDSN, Schema: schema, adminDSN: adminDSN}
	t.Cleanup(func() {
		pool.Close()
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cleanupCancel()
		if adminPool != nil {
			_, _ = adminPool.Exec(cleanupCtx, `DROP SCHEMA IF EXISTS `+quoteIdent(schema)+` CASCADE`)
			adminPool.Close()
		}
	})
	return db
}

// NewMigrated creates an isolated empty schema and applies all embedded
// migrations (empty-database start, design D15).
func NewMigrated(t *testing.T) *DB {
	t.Helper()
	db := New(t)
	db.Migrate(t)
	return db
}

// Migrate applies all pending embedded migrations against the fixture schema.
func (db *DB) Migrate(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), startupTimeout)
	defer cancel()
	if _, err := migrations.Up(ctx, db.Pool); err != nil {
		t.Fatalf("apply migrations: %v", err)
	}
}

// NewPool opens an additional independent pool bound to the fixture schema and
// registers its cleanup. Used to simulate multiple API instances/connections.
func (db *DB) NewPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, db.DSN)
	if err != nil {
		t.Fatalf("create independent pool: %v", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		t.Fatalf("ping independent pool: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// Conn opens an independent connection bound to the fixture schema and
// registers its cleanup. Used e.g. to hold row locks to test clock_timestamp()
// expiry boundaries (RH-M1-024).
func (db *DB) Conn(t *testing.T) *pgx.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, db.DSN)
	if err != nil {
		t.Fatalf("connect independent conn: %v", err)
	}
	t.Cleanup(func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer closeCancel()
		_ = conn.Close(closeCtx)
	})
	return conn
}

// AssertQuotaInvariants asserts that every managed quota scope has in_use
// equal to its persisted quota_reservations count (task 5.8 integration
// assertion helper).
func (db *DB) AssertQuotaInvariants(t *testing.T, ctx context.Context) {
	t.Helper()
	if err := store.VerifyQuotaInvariants(ctx, db.Pool); err != nil {
		t.Fatalf("VerifyQuotaInvariants: %v", err)
	}
}

// AssertLeaseKeyInvariants asserts that every active lease references a
// configured key version (task 5.8 integration assertion helper).
func (db *DB) AssertLeaseKeyInvariants(t *testing.T, ctx context.Context, secrets map[int][]byte) {
	t.Helper()
	if err := store.VerifyLeaseKeyInvariants(ctx, db.Pool, secrets); err != nil {
		t.Fatalf("VerifyLeaseKeyInvariants: %v", err)
	}
}

func startContainer(ctx context.Context) (testcontainers.Container, string, error) {
	req := testcontainers.ContainerRequest{
		Image:        Image,
		ExposedPorts: []string{"5432/tcp"},
		Env: map[string]string{
			"POSTGRES_USER":     "execyra",
			"POSTGRES_PASSWORD": "execyra",
			"POSTGRES_DB":       "execyra_test",
		},
		WaitingFor: wait.ForLog("database system is ready to accept connections").
			WithOccurrence(2).
			WithStartupTimeout(startupTimeout),
	}
	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: req,
		Started:          true,
	})
	if err != nil {
		return nil, "", err
	}
	host, err := container.Host(ctx)
	if err != nil {
		_ = container.Terminate(context.Background())
		return nil, "", err
	}
	port, err := container.MappedPort(ctx, "5432")
	if err != nil {
		_ = container.Terminate(context.Background())
		return nil, "", err
	}
	return container, fmt.Sprintf("postgres://execyra:execyra@%s:%s/execyra_test?sslmode=disable", host, port.Port()), nil
}

func withSearchPath(dsn, schema string) (string, error) {
	u, err := url.Parse(dsn)
	if err != nil {
		return "", err
	}
	q := u.Query()
	// search_path is a USERSET GUC; pgx forwards unknown query keys as
	// PostgreSQL startup RuntimeParams. Avoid libpq "options" here because
	// url.Values.Encode turns the separating space into '+', which pgx does
	// not decode back to a space for options.
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	return u.String(), nil
}

func quoteIdent(ident string) string {
	return `"` + strings.ReplaceAll(ident, `"`, `""`) + `"`
}
