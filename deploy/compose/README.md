# deploy/compose

Reference deployment for M1: PostgreSQL 16.4 (pinned, matching the image used
by `internal/testkit/pg`) plus one `execyra-api` instance built from
`deploy/compose/Dockerfile`. Scale `execyra-api` horizontally only under the
rules below.

## Quick start

A non-local listen address requires TLS (only loopback may serve plaintext).
Generate a local certificate/key pair for the example listener:

```bash
mkdir -p deploy/compose/tls
openssl req -x509 -newkey rsa:2048 -nodes \
  -keyout deploy/compose/tls/tls.key -out deploy/compose/tls/tls.crt \
  -days 365 -subj "/CN=localhost" \
  -addext "subjectAltName=DNS:localhost,IP:127.0.0.1"
# The container runs as UID/GID 10001 and a bind mount keeps host ownership;
# openssl creates tls.key as 0600, so the API gets EACCES on Linux unless the
# key is readable by that UID. chmod needs sudo after the ownership change.
sudo chown 10001:10001 deploy/compose/tls/tls.key deploy/compose/tls/tls.crt
sudo chmod 0600 deploy/compose/tls/tls.key
```

Then export the required secrets and start the stack:

```bash
export EXECYRA_LEASE_SECRET="$(openssl rand -hex 32)"
export EXECYRA_BOOTSTRAP_MANAGEMENT_TOKEN="$(openssl rand -hex 24)"
docker compose -f deploy/compose/docker-compose.yml up --build -d
```

The default `POSTGRES_USER`/`POSTGRES_PASSWORD`/`POSTGRES_DB` (`execyra`) are
for local evaluation only; override them in any shared environment. The
password is interpolated into `EXECYRA_DATABASE_URL` as-is, so keep it URL-safe
(no `@ : / ? # %`) or set `EXECYRA_DATABASE_URL` directly.

The container starts with `--migrate` and logs JSON lines to stdout/stderr.
Check for `startup checks passed` and `http server listening`. The HTTP
listener binds early, so use an HTTP readiness probe (for example
`curl -k https://localhost:8443/`) rather than a TCP-only probe.

## Required environment

| Variable | Notes |
|---|---|
| `EXECYRA_DATABASE_URL` | Required. Composed from the `POSTGRES_*` variables by default. |
| `EXECYRA_LEASE_SECRET` | Required, at least 32 bytes. All instances MUST share identical `EXECYRA_LEASE_SECRET*` and `EXECYRA_LEASE_KEY_VERSION`. |
| `EXECYRA_REPO_ALLOWLIST` | Required (fail closed), comma-separated repository hosts. |
| `EXECYRA_BOOTSTRAP_MANAGEMENT_TOKEN` / `EXECYRA_BOOTSTRAP_DAEMON_TOKENS` | Optional bootstrap tokens; only hashes are stored. `EXECYRA_BOOTSTRAP_DAEMON_TOKENS` is a comma-separated list of `daemon_id:token` entries (for example `daemon-01:token1,daemon-02:token2`); any other form is rejected at startup. |

All remaining variables and defaults are documented in `internal/config`
(`EXECYRA_*` prefix, overridable by flags).

## Deployment rules

- **TLS**: non-local listen addresses MUST terminate TLS (configure
  `EXECYRA_TLS_CERT_FILE`/`EXECYRA_TLS_KEY_FILE` or terminate TLS in a reverse
  proxy in front of every instance). Only loopback (`127.0.0.1`/`::1`) may
  serve plaintext, for local development. Mount the private key so it is
  readable only by the container UID (`10001` in the example image, mode
  `0600`); when using a Secret volume set the matching owner instead of relying
  on host ownership. Never commit real certificates or secrets;
  `deploy/compose/tls/` is git-ignored.
- **Shared lease keys**: all `execyra-api` instances MUST share identical
  `EXECYRA_LEASE_SECRET*` and `EXECYRA_LEASE_KEY_VERSION`. A lease token issued
  by one instance is only verifiable by another when the key version and secret
  match. Rotate by rolling out the new `EXECYRA_LEASE_KEY_VERSION` +
  `EXECYRA_LEASE_SECRET` together with `EXECYRA_LEASE_SECRET_PREVIOUS` +
  `EXECYRA_LEASE_PREVIOUS_KEY_VERSION` (defaults to current-1) to every
  instance, then remove the previous key once no active lease references it
  (startup `VerifyLeaseKeyInvariants` fails fast otherwise).
- **Quotas**: the database is the runtime authority. Startup only inserts
  missing quota scopes; existing limits are updated only when
  `EXECYRA_QUOTA_SYNC=true` (never touches `in_use`, and allows
  `limit < in_use`).
- **Bootstrap token rotation**: changing `EXECYRA_BOOTSTRAP_MANAGEMENT_TOKEN` or
  an `EXECYRA_BOOTSTRAP_DAEMON_TOKENS` entry revokes the superseded active
  token(s) for that identity. Removing an entry or leaving the management token
  empty does NOT revoke existing tokens; revoke explicitly in SQL
  (`UPDATE api_tokens SET revoked_at = clock_timestamp() WHERE ...`) until the
  management token API exists. All API instances MUST share the same bootstrap
  token configuration; an instance restarting with stale config re-converges
  old tokens back to active, so roll out new tokens to all instances together.
- **Readiness**: the HTTP listener is bound early (to fail fast before database
  side effects) but accepts connections without answering until migrations,
  invariant checks and bootstrap complete. Use an HTTP readiness probe rather
  than a TCP-only probe.
- **Migrations and rollback**: `0001_init.sql` is the baseline for clean
  installs. Migrations are versioned and append-only (goose `embed`). Dropping
  the schema is NOT a supported routine rollback mechanism: it deletes Tasks,
  Attempts, Leases, Events and the audit history. Production recovery uses
  database backups/PITR or a reviewed data migration plan; the API never
  performs automatic downgrades. Released environments require a new forward
  migration instead of editing an applied one. Until M1 is released, databases
  that already applied `0001` before schema changes must be recreated rather
  than patched in place. In production, prefer applying migrations as an
  explicit reviewed step before rollout instead of enabling `--migrate` on
  every replica.
- **PostgreSQL version**: minimum 15 (the partial unique index on `api_tokens`
  uses `NULLS NOT DISTINCT`, and migrations may use other 15+ features); M1
  pins and tests against `postgres:16.4-alpine` / 16.x.

## Local development without Docker

Run PostgreSQL separately and start `execyra-api` on loopback with plaintext
(loopback is the only plaintext exception):

```bash
EXECYRA_DATABASE_URL="postgres://execyra:execyra@127.0.0.1:5432/execyra?sslmode=disable" \
EXECYRA_LISTEN_ADDR="127.0.0.1:8080" \
EXECYRA_LEASE_SECRET="0123456789abcdef0123456789abcdef" \
EXECYRA_REPO_ALLOWLIST="github.com" \
go run ./cmd/execyra-api --migrate
```

Integration tests provision their own ephemeral databases; see
`internal/testkit/pg`.
