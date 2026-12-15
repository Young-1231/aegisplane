BEGIN;

CREATE TABLE IF NOT EXISTS workers (
    worker_id           TEXT        PRIMARY KEY,
    endpoint            TEXT        NOT NULL CHECK (length(endpoint) BETWEEN 1 AND 512),
    incarnation         UUID        NOT NULL,
    runtime_fingerprint TEXT        NOT NULL CHECK (length(runtime_fingerprint) BETWEEN 1 AND 128),
    state               TEXT        NOT NULL CHECK (state IN ('READY', 'DRAINING', 'LOST')),
    capabilities        JSONB       NOT NULL DEFAULT '{}'::jsonb,
    last_seen_at        TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    lease_expires_at    TIMESTAMPTZ NOT NULL,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (worker_id, incarnation)
);

CREATE INDEX IF NOT EXISTS idx_workers_live ON workers (state, lease_expires_at);

CREATE TABLE IF NOT EXISTS sandbox_handles (
    tenant_id          TEXT        NOT NULL,
    actor_uid          UUID        NOT NULL,
    worker_id          TEXT        NOT NULL,
    worker_incarnation UUID        NOT NULL,
    epoch              BIGINT      NOT NULL CHECK (epoch >= 1),
    operation_id       UUID        NOT NULL,
    container_id       TEXT        NOT NULL,
    init_pid           INT         NOT NULL CHECK (init_pid > 0),
    workspace_path     TEXT        NOT NULL,
    uds_path           TEXT        NOT NULL,
    egress_admin_url   TEXT        NOT NULL DEFAULT '',
    observed_state     TEXT        NOT NULL CHECK (observed_state IN ('STARTING','RUNNING','PAUSED','CHECKPOINTED','RESTORING','ABSENT','UNKNOWN')),
    observed_at        TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    last_error         TEXT,
    PRIMARY KEY (tenant_id, actor_uid),
    FOREIGN KEY (tenant_id, actor_uid) REFERENCES actors (tenant_id, actor_uid) ON DELETE RESTRICT,
    FOREIGN KEY (worker_id) REFERENCES workers (worker_id) ON DELETE RESTRICT
);

-- Drop legacy composite FK if migrating from an earlier schema so worker restarts can publish a new incarnation.
ALTER TABLE sandbox_handles
    DROP CONSTRAINT IF EXISTS sandbox_handles_worker_id_worker_incarnation_fkey;

CREATE INDEX IF NOT EXISTS idx_sandbox_handles_worker ON sandbox_handles (worker_id, worker_incarnation, observed_state);

ALTER TABLE actors ADD COLUMN IF NOT EXISTS last_active_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp();

ALTER TABLE manifests
    ADD COLUMN IF NOT EXISTS remote_bucket TEXT,
    ADD COLUMN IF NOT EXISTS remote_key TEXT,
    ADD COLUMN IF NOT EXISTS remote_etag TEXT,
    ADD COLUMN IF NOT EXISTS remote_bundle_uri TEXT,
    ADD COLUMN IF NOT EXISTS remote_bundle_sha256 TEXT CHECK (remote_bundle_sha256 IS NULL OR length(remote_bundle_sha256) = 64),
    ADD COLUMN IF NOT EXISTS uploaded_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS restore_lease_until TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS gc_eligible_at TIMESTAMPTZ;

CREATE INDEX IF NOT EXISTS idx_manifests_remote_gc ON manifests (state, gc_eligible_at, restore_lease_until)
    WHERE state IN ('PREPARING', 'ABORTED', 'GC_PENDING');

COMMIT;
