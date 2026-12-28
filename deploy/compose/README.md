# deploy/compose

Placeholder created in batch 1; the PostgreSQL + execyra-api compose file and
Dockerfile are added in task 9.1 (batch 6).

Operational notes (to be completed in 9.1):
- All execyra-api instances MUST share identical `EXECYRA_LEASE_SECRET*` and
  `EXECYRA_LEASE_KEY_VERSION` configuration.
- Non-local deployments MUST terminate TLS in front of execyra-api (local
  loopback development is the only exception).
- Dropping schemas is NOT a supported routine rollback mechanism; production
  recovery uses backups/PITR or a reviewed migration plan.
- Bootstrap token rotation: changing `EXECYRA_BOOTSTRAP_MANAGEMENT_TOKEN` or an
  `EXECYRA_BOOTSTRAP_DAEMON_TOKENS` entry revokes the superseded active token(s)
  for that identity. Removing an entry or leaving management token empty does
  NOT revoke existing tokens; revoke explicitly in SQL
  (`UPDATE api_tokens SET revoked_at = clock_timestamp() WHERE ...`) until the
  management token API exists. All API instances MUST share the same bootstrap
  token configuration; an instance restarting with stale config re-converges
  old tokens back to active, so roll out new tokens to all instances together.
- Readiness: the HTTP listener is bound early (to fail fast before database
  side effects), but accepts connections without answering until migrations,
  invariant checks and bootstrap complete. Use an HTTP readiness probe rather
  than a TCP-only probe.
- PostgreSQL minimum version is 15 (the partial unique index on
  `api_tokens` uses `NULLS NOT DISTINCT`, and migrations may use other 15+
  features); M1 pins and tests against `postgres:16.4-alpine` / 16.x.
- Migrations: `0001_init.sql` is the initial baseline for clean installs. Until
  M1 is released, databases that already applied 0001 before schema changes
  must be recreated rather than patched in place; released environments require
  a new forward migration instead.
