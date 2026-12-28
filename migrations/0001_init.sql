-- +goose Up
-- M1 initial schema (design D2 / tasks 2.1).
-- Only forward migrations are provided for M1: destructive down migrations are
-- forbidden by D15. Recovery uses backup/PITR or a reviewed migration plan.

CREATE TABLE tasks (
    id uuid PRIMARY KEY,
    provider text NOT NULL,
    repo_url text NOT NULL,
    ref text NOT NULL,
    instruction text NOT NULL,
    instruction_sha256 bytea NOT NULL,
    status text NOT NULL,
    priority integer NOT NULL DEFAULT 0,
    max_attempts integer NOT NULL DEFAULT 3,
    next_run_at timestamptz NOT NULL DEFAULT now(),
    current_attempt_id uuid NULL,
    fencing_epoch bigint NOT NULL DEFAULT 0,
    version bigint NOT NULL DEFAULT 1,
    cancel_requested_at timestamptz NULL,
    error_code text NULL,
    event_seq bigint NOT NULL DEFAULT 0,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT tasks_status_valid CHECK (status IN (
        'queued', 'leased', 'running', 'retry_wait', 'cancelling',
        'succeeded', 'failed', 'cancelled'
    )),
    CONSTRAINT tasks_priority_range CHECK (priority BETWEEN -100 AND 100),
    CONSTRAINT tasks_max_attempts_range CHECK (max_attempts BETWEEN 1 AND 10),
    CONSTRAINT tasks_instruction_len CHECK (octet_length(instruction) BETWEEN 1 AND 65536),
    CONSTRAINT tasks_fencing_epoch_nonnegative CHECK (fencing_epoch >= 0),
    CONSTRAINT tasks_version_positive CHECK (version >= 1),
    CONSTRAINT tasks_event_seq_nonnegative CHECK (event_seq >= 0),
    CONSTRAINT tasks_current_attempt_status_check CHECK (
        (status IN ('leased', 'running', 'cancelling') AND current_attempt_id IS NOT NULL)
        OR (status NOT IN ('leased', 'running', 'cancelling') AND current_attempt_id IS NULL)
    )
);

CREATE TABLE attempts (
    id uuid PRIMARY KEY,
    task_id uuid NOT NULL,
    attempt_no integer NOT NULL,
    daemon_id text NOT NULL,
    incarnation_id uuid NOT NULL,
    lease_token_hash bytea NOT NULL,
    lease_key_version integer NOT NULL,
    fence_epoch bigint NOT NULL,
    status text NOT NULL,
    started_at timestamptz NULL,
    finished_at timestamptz NULL,
    exit_code integer NULL,
    error_code text NULL,
    termination_result text NULL,
    termination_confirmed boolean NOT NULL DEFAULT false,
    execution_cleanup_status text NOT NULL DEFAULT 'unknown',
    result_fingerprint bytea NULL,
    committed_task_status text NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT attempts_task_id_attempt_no_key UNIQUE (task_id, attempt_no),
    CONSTRAINT attempts_task_id_fkey FOREIGN KEY (task_id) REFERENCES tasks (id),
    CONSTRAINT attempts_attempt_no_positive CHECK (attempt_no >= 1),
    CONSTRAINT attempts_lease_key_version_positive CHECK (lease_key_version >= 1),
    CONSTRAINT attempts_fence_epoch_nonnegative CHECK (fence_epoch >= 0),
    CONSTRAINT attempts_status_valid CHECK (status IN (
        'leased', 'running', 'succeeded', 'failed', 'cancelled', 'lease_expired'
    )),
    CONSTRAINT attempts_termination_result_valid CHECK (
        termination_result IS NULL OR termination_result IN (
            'graceful', 'forced', 'already_exited', 'kill_failed'
        )
    ),
    CONSTRAINT attempts_execution_cleanup_status_valid CHECK (
        execution_cleanup_status IN ('not_required', 'confirmed', 'unknown', 'failed')
    ),
    CONSTRAINT attempts_committed_task_status_valid CHECK (
        committed_task_status IS NULL OR committed_task_status IN (
            'succeeded', 'failed', 'cancelled', 'retry_wait'
        )
    )
);

ALTER TABLE tasks
    ADD CONSTRAINT tasks_current_attempt_id_fkey
    FOREIGN KEY (current_attempt_id) REFERENCES attempts (id);

CREATE TABLE quotas (
    scope_key text PRIMARY KEY,
    "limit" integer NOT NULL,
    in_use integer NOT NULL DEFAULT 0,
    CONSTRAINT quotas_limit_nonnegative CHECK ("limit" >= 0),
    CONSTRAINT quotas_in_use_nonnegative CHECK (in_use >= 0)
);

CREATE TABLE quota_reservations (
    attempt_id uuid NOT NULL,
    scope_key text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT quota_reservations_pkey PRIMARY KEY (attempt_id, scope_key),
    CONSTRAINT quota_reservations_attempt_id_fkey FOREIGN KEY (attempt_id) REFERENCES attempts (id),
    CONSTRAINT quota_reservations_scope_key_fkey FOREIGN KEY (scope_key) REFERENCES quotas (scope_key) ON DELETE RESTRICT
);

CREATE INDEX quota_reservations_scope_key_idx ON quota_reservations (scope_key);

CREATE TABLE claim_requests (
    daemon_id text NOT NULL,
    request_id text NOT NULL,
    request_hash bytea NOT NULL,
    incarnation_id uuid NOT NULL,
    task_id uuid NOT NULL,
    attempt_id uuid NOT NULL,
    fencing_epoch bigint NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT claim_requests_pkey PRIMARY KEY (daemon_id, request_id),
    CONSTRAINT claim_requests_task_id_fkey FOREIGN KEY (task_id) REFERENCES tasks (id),
    CONSTRAINT claim_requests_attempt_id_fkey FOREIGN KEY (attempt_id) REFERENCES attempts (id)
);

CREATE INDEX claim_requests_attempt_id_idx ON claim_requests (attempt_id);

CREATE TABLE leases (
    task_id uuid NOT NULL,
    attempt_id uuid NOT NULL,
    owner_daemon_id text NOT NULL,
    epoch bigint NOT NULL,
    token_hash bytea NOT NULL,
    key_version integer NOT NULL,
    expires_at timestamptz NOT NULL,
    heartbeat_at timestamptz NOT NULL,
    CONSTRAINT leases_task_id_pkey PRIMARY KEY (task_id),
    CONSTRAINT leases_attempt_id_key UNIQUE (attempt_id),
    CONSTRAINT leases_task_id_fkey FOREIGN KEY (task_id) REFERENCES tasks (id),
    CONSTRAINT leases_attempt_id_fkey FOREIGN KEY (attempt_id) REFERENCES attempts (id),
    CONSTRAINT leases_epoch_nonnegative CHECK (epoch >= 0),
    CONSTRAINT leases_key_version_positive CHECK (key_version >= 1)
);

CREATE INDEX leases_expires_at_idx ON leases (expires_at);

CREATE TABLE events (
    id bigserial PRIMARY KEY,
    task_id uuid NOT NULL,
    attempt_id uuid NULL,
    task_seq bigint NOT NULL,
    daemon_seq bigint NULL,
    kind text NOT NULL,
    payload jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT events_task_id_task_seq_key UNIQUE (task_id, task_seq),
    CONSTRAINT events_task_id_fkey FOREIGN KEY (task_id) REFERENCES tasks (id),
    CONSTRAINT events_attempt_id_fkey FOREIGN KEY (attempt_id) REFERENCES attempts (id),
    CONSTRAINT events_task_seq_positive CHECK (task_seq >= 1),
    CONSTRAINT events_daemon_seq_nonnegative CHECK (daemon_seq IS NULL OR daemon_seq >= 0)
);

CREATE UNIQUE INDEX events_attempt_id_daemon_seq_key
    ON events (attempt_id, daemon_seq)
    WHERE daemon_seq IS NOT NULL;

CREATE TABLE daemons (
    id text PRIMARY KEY,
    version text NOT NULL DEFAULT '',
    capabilities jsonb NOT NULL DEFAULT '{}'::jsonb,
    current_incarnation_id uuid NULL,
    status text NOT NULL DEFAULT 'active',
    last_seen_at timestamptz NULL,
    registered_at timestamptz NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT daemons_status_valid CHECK (status IN ('active', 'draining', 'quarantined'))
);

CREATE TABLE idempotency_keys (
    principal text NOT NULL,
    key text NOT NULL,
    request_hash bytea NOT NULL,
    task_id uuid NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz NOT NULL,
    CONSTRAINT idempotency_keys_pkey PRIMARY KEY (principal, key),
    CONSTRAINT idempotency_keys_task_id_fkey FOREIGN KEY (task_id) REFERENCES tasks (id)
);

CREATE INDEX idempotency_keys_expires_at_idx ON idempotency_keys (expires_at);

CREATE TABLE api_tokens (
    id uuid PRIMARY KEY,
    principal text NOT NULL,
    role text NOT NULL,
    daemon_id text NULL,
    token_hash bytea NOT NULL,
    expires_at timestamptz NULL,
    revoked_at timestamptz NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT api_tokens_token_hash_key UNIQUE (token_hash),
    CONSTRAINT api_tokens_role_valid CHECK (role IN ('management', 'daemon')),
    CONSTRAINT api_tokens_role_daemon_id_check CHECK (
        (role = 'daemon' AND daemon_id IS NOT NULL) OR (role = 'management' AND daemon_id IS NULL)
    )
);

CREATE UNIQUE INDEX api_tokens_active_identity_idx
    ON api_tokens (principal, role, daemon_id) NULLS NOT DISTINCT
    WHERE revoked_at IS NULL;

CREATE INDEX tasks_queued_idx
    ON tasks (status, next_run_at, priority DESC, created_at ASC)
    WHERE status = 'queued';

CREATE INDEX tasks_provider_created_at_idx ON tasks (provider, created_at);

CREATE INDEX tasks_created_at_idx ON tasks (created_at);
