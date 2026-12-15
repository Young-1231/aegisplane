-- AegisPlane-Fork V3 Authoritative Schema (PostgreSQL 16)
-- Strictly 5 authoritative tables: actors, fork_groups, manifests, events, intents.
-- Core database invariants:
--   1. Single-path fencing uses SELECT ... FOR NO KEY UPDATE on actors.
--   2. ON DELETE RESTRICT on manifests.parent_manifest_id and actors.active_manifest_id prevents dangling snapshots.
--   3. Depth-1 fork ceiling (depth BETWEEN 0 AND 1, branch_count BETWEEN 2 AND 8) eliminates recursive GC drift.
--   4. Atomic single-SQL Promote + CHECK ((winner_branch_id IS NOT NULL) = (decided_at IS NOT NULL)).
--   5. Epoch NEVER enters intents primary key (tenant_id, idem_key).

BEGIN;

-- 1. actors: sole mutable root row for actor lifecycle, monotonic epoch, and lease ownership.
--    Nullable FKs to manifests and fork_groups are added via ALTER TABLE below after those tables exist.
CREATE TABLE IF NOT EXISTS actors (
    tenant_id           TEXT        NOT NULL CHECK (length(tenant_id) BETWEEN 1 AND 64),
    actor_uid           UUID        NOT NULL,
    lineage_root_id     UUID        NOT NULL,
    routing_id          TEXT        NOT NULL CHECK (length(routing_id) BETWEEN 1 AND 128),
    fork_group_id       UUID,
    branch_index        SMALLINT    NOT NULL DEFAULT 0 CHECK (branch_index BETWEEN 0 AND 7),
    state               TEXT        NOT NULL CHECK (state IN (
                            'CREATED', 'WAKING', 'HOT_ACTIVE', 'SNAP_PREPARING',
                            'WARM_LOCAL', 'COLD_REMOTE', 'DRAINING', 'RECOVERING', 'TERMINATED'
                        )),
    epoch               BIGINT      NOT NULL DEFAULT 1 CHECK (epoch >= 1),
    owner_worker_id     TEXT,
    lease_expires_at    TIMESTAMPTZ,
    state_deadline_at   TIMESTAMPTZ,
    active_manifest_id  UUID,
    last_event_seq      BIGINT      NOT NULL DEFAULT 0 CHECK (last_event_seq >= 0),
    checkpoint_seq      BIGINT      NOT NULL DEFAULT 0 CHECK (checkpoint_seq >= 0),
    runtime_fingerprint TEXT        NOT NULL CHECK (length(runtime_fingerprint) BETWEEN 1 AND 128),
    primary_backend     SMALLINT    NOT NULL DEFAULT 0 CHECK (primary_backend IN (0, 1)),
    dirty_mem_mb        INT         NOT NULL DEFAULT 0 CHECK (dirty_mem_mb >= 0),
    created_at          TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, actor_uid),
    UNIQUE (tenant_id, routing_id),
    CHECK (checkpoint_seq <= last_event_seq),
    CHECK (fork_group_id IS NOT NULL OR branch_index = 0)
);

CREATE INDEX IF NOT EXISTS idx_actors_lease_scan
    ON actors (state, lease_expires_at, state_deadline_at)
    WHERE state IN ('WAKING', 'HOT_ACTIVE', 'SNAP_PREPARING', 'DRAINING');

CREATE INDEX IF NOT EXISTS idx_actors_fork_group
    ON actors (tenant_id, fork_group_id)
    WHERE fork_group_id IS NOT NULL;

-- 2. fork_groups: Depth-1 Best-of-N exploration group with atomic single-winner Promote CAS.
CREATE TABLE IF NOT EXISTS fork_groups (
    tenant_id           TEXT        NOT NULL CHECK (length(tenant_id) BETWEEN 1 AND 64),
    fork_group_id       UUID        NOT NULL,
    lineage_root_id     UUID        NOT NULL,
    parent_actor_uid    UUID        NOT NULL,
    primary_backend     SMALLINT    NOT NULL DEFAULT 0 CHECK (primary_backend IN (0, 1)),
    branch_count        SMALLINT    NOT NULL CHECK (branch_count BETWEEN 2 AND 8),
    winner_branch_id    UUID,
    epoch               BIGINT      NOT NULL DEFAULT 1 CHECK (epoch >= 1),
    deadline_at         TIMESTAMPTZ NOT NULL,
    decided_at          TIMESTAMPTZ,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, fork_group_id),
    CONSTRAINT fk_fork_groups_parent FOREIGN KEY (tenant_id, parent_actor_uid)
        REFERENCES actors (tenant_id, actor_uid) ON DELETE RESTRICT,
    CONSTRAINT fk_fork_groups_winner FOREIGN KEY (tenant_id, winner_branch_id)
        REFERENCES actors (tenant_id, actor_uid) ON DELETE RESTRICT,
    CHECK ((winner_branch_id IS NOT NULL) = (decided_at IS NOT NULL))
);

-- Covering partial unique index for decided groups; single-winner safety is enforced by PK + guarded UPDATE + CHECK.
CREATE UNIQUE INDEX IF NOT EXISTS idx_fork_groups_one_winner
    ON fork_groups (tenant_id, fork_group_id)
    WHERE winner_branch_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_fork_groups_open_deadline
    ON fork_groups (tenant_id, deadline_at)
    WHERE winner_branch_id IS NULL;

-- 3. manifests: immutable dual-state snapshot DAG (Depth-1) with ON DELETE RESTRICT & GC_PENDING state.
CREATE TABLE IF NOT EXISTS manifests (
    tenant_id           TEXT        NOT NULL CHECK (length(tenant_id) BETWEEN 1 AND 64),
    manifest_id         UUID        NOT NULL,
    actor_uid           UUID        NOT NULL,
    epoch               BIGINT      NOT NULL CHECK (epoch >= 1),
    checkpoint_seq      BIGINT      NOT NULL CHECK (checkpoint_seq >= 0),
    parent_manifest_id  UUID,
    depth               SMALLINT    NOT NULL DEFAULT 0 CHECK (depth BETWEEN 0 AND 1),
    tier                TEXT        NOT NULL CHECK (tier IN ('LOCAL_BTRFS', 'REMOTE_S3')),
    state               TEXT        NOT NULL CHECK (state IN (
                            'PREPARING', 'COMMITTED', 'SUPERSEDED', 'ABORTED', 'GC_PENDING', 'GC_DONE'
                        )),
    btrfs_subvol_path   TEXT        NOT NULL CHECK (length(btrfs_subvol_path) > 0),
    checkpoint_path     TEXT,
    snapshot_uri        TEXT        NOT NULL CHECK (length(snapshot_uri) > 0),
    snapshot_sha256     TEXT        CHECK (snapshot_sha256 IS NULL OR length(snapshot_sha256) = 64),
    workspace_hash      TEXT        CHECK (workspace_hash IS NULL OR length(workspace_hash) = 64),
    runtime_fingerprint TEXT        NOT NULL CHECK (length(runtime_fingerprint) BETWEEN 1 AND 128),
    size_bytes          BIGINT      NOT NULL DEFAULT 0 CHECK (size_bytes >= 0),
    prepare_expires_at  TIMESTAMPTZ NOT NULL,
    committed_at        TIMESTAMPTZ,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, manifest_id),
    CONSTRAINT fk_manifests_actor FOREIGN KEY (tenant_id, actor_uid)
        REFERENCES actors (tenant_id, actor_uid) ON DELETE RESTRICT,
    CONSTRAINT fk_manifests_parent FOREIGN KEY (tenant_id, parent_manifest_id)
        REFERENCES manifests (tenant_id, manifest_id) ON DELETE RESTRICT,
    CHECK (parent_manifest_id IS NULL OR parent_manifest_id <> manifest_id),
    CHECK ((parent_manifest_id IS NULL) = (depth = 0)),
    CHECK (state <> 'COMMITTED' OR (snapshot_sha256 IS NOT NULL AND workspace_hash IS NOT NULL AND committed_at IS NOT NULL))
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_manifests_subvol_path
    ON manifests (tenant_id, btrfs_subvol_path);

CREATE INDEX IF NOT EXISTS idx_manifests_parent
    ON manifests (tenant_id, parent_manifest_id)
    WHERE parent_manifest_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_manifests_gc_pending
    ON manifests (tenant_id, depth DESC, created_at ASC)
    WHERE state IN ('PREPARING', 'ABORTED', 'GC_PENDING');

-- Close the actor -> active_manifest and actor -> fork_group FKs with immediate ON DELETE RESTRICT.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'fk_actors_active_manifest') THEN
        ALTER TABLE actors
            ADD CONSTRAINT fk_actors_active_manifest
            FOREIGN KEY (tenant_id, active_manifest_id)
            REFERENCES manifests (tenant_id, manifest_id) ON DELETE RESTRICT;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'fk_actors_fork_group') THEN
        ALTER TABLE actors
            ADD CONSTRAINT fk_actors_fork_group
            FOREIGN KEY (tenant_id, fork_group_id)
            REFERENCES fork_groups (tenant_id, fork_group_id) ON DELETE RESTRICT;
    END IF;
END $$;

-- 4. events: single authoritative append-only event & audit stream (drives control state & `aegis replay`).
--    seq > 0 are strictly monotonic step/checkpoint events; seq = 0 are non-advancing audit/fault records.
CREATE TABLE IF NOT EXISTS events (
    event_id            BIGSERIAL   PRIMARY KEY,
    tenant_id           TEXT        NOT NULL CHECK (length(tenant_id) BETWEEN 1 AND 64),
    actor_uid           UUID        NOT NULL,
    seq                 BIGINT      NOT NULL CHECK (seq >= 0),
    epoch               BIGINT      NOT NULL CHECK (epoch >= 1),
    trace_id            TEXT,
    component           TEXT        NOT NULL CHECK (component IN ('CONTROL', 'WORKER', 'EGRESS', 'ROUTER', 'CHAOS')),
    event_kind          TEXT        NOT NULL CHECK (event_kind IN (
                            'STATE_CHANGE', 'TOOL_PLANNED', 'FORK', 'PROMOTE', 'SUSPEND',
                            'RESTORE', 'EPOCH_FENCED', 'INTENT_DEDUP', 'HIB_DECISION',
                            'BACKEND_FAILOVER', 'LEAK_SUSPECTED', 'FAULT'
                        )),
    payload             JSONB       NOT NULL,
    digest              TEXT        NOT NULL CHECK (length(digest) = 64),
    created_at          TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT fk_events_actor FOREIGN KEY (tenant_id, actor_uid)
        REFERENCES actors (tenant_id, actor_uid) ON DELETE RESTRICT
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_events_actor_seq
    ON events (tenant_id, actor_uid, seq)
    WHERE seq > 0;

CREATE INDEX IF NOT EXISTS idx_events_actor_replay
    ON events (tenant_id, actor_uid, event_id ASC);

-- 5. intents: 3-class side-effect intent ledger with bounded ambiguity (AMBIGUOUS_HALT).
--    INVARIANT: epoch is recorded for audit only (first_epoch) and NEVER enters the primary key.
CREATE TABLE IF NOT EXISTS intents (
    tenant_id           TEXT        NOT NULL CHECK (length(tenant_id) BETWEEN 1 AND 64),
    idem_key            TEXT        NOT NULL CHECK (length(idem_key) BETWEEN 1 AND 128),
    actor_uid           UUID        NOT NULL,
    branch_id           UUID        NOT NULL,
    fork_group_id       UUID,
    logical_step_seq    BIGINT      NOT NULL CHECK (logical_step_seq >= 0),
    first_epoch         BIGINT      NOT NULL CHECK (first_epoch >= 1),
    side_effect_class   TEXT        NOT NULL CHECK (side_effect_class IN ('PURE', 'IDEMPOTENT', 'OPAQUE')),
    phase               TEXT        NOT NULL CHECK (phase IN ('SETUP', 'READ', 'EXECUTE', 'COMMIT')),
    method              TEXT        NOT NULL CHECK (length(method) BETWEEN 1 AND 16),
    host                TEXT        NOT NULL CHECK (length(host) BETWEEN 1 AND 255),
    path_prefix         TEXT        NOT NULL CHECK (length(path_prefix) BETWEEN 1 AND 1024),
    body_sha256         TEXT        NOT NULL CHECK (length(body_sha256) = 64),
    status              TEXT        NOT NULL CHECK (status IN ('IN_PROGRESS', 'COMPLETED', 'FAILED', 'AMBIGUOUS_HALT')),
    response_status     INT,
    response_digest     TEXT        CHECK (response_digest IS NULL OR length(response_digest) = 64),
    response_body       BYTEA,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, idem_key),
    CONSTRAINT fk_intents_actor FOREIGN KEY (tenant_id, actor_uid)
        REFERENCES actors (tenant_id, actor_uid) ON DELETE RESTRICT,
    CHECK (status <> 'COMPLETED' OR response_digest IS NOT NULL),
    CHECK (side_effect_class <> 'OPAQUE' OR phase = 'COMMIT')
);

CREATE INDEX IF NOT EXISTS idx_intents_actor_inflight
    ON intents (tenant_id, actor_uid, logical_step_seq)
    WHERE status IN ('IN_PROGRESS', 'AMBIGUOUS_HALT');

COMMIT;
