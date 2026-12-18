package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"aegisplane/internal/core"
	"aegisplane/migrations"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Store struct{ pool *pgxpool.Pool }

func Open(ctx context.Context, dsn string) (*Store, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, err
	}
	return &Store{pool: pool}, nil
}

func (s *Store) Close() { s.pool.Close() }

func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }

func (s *Store) Migrate(ctx context.Context) error {
	for _, sql := range migrations.AllSQL {
		if _, err := s.pool.Exec(ctx, sql); err != nil {
			return err
		}
	}
	return nil
}

type ActorRow struct {
	TenantID           core.TenantID      `json:"tenant_id"`
	ActorUID           core.ActorUID      `json:"actor_uid"`
	LineageRootID      core.LineageRootID `json:"lineage_root_id"`
	RoutingID          string             `json:"routing_id"`
	ForkGroupID        *core.ForkGroupID  `json:"fork_group_id"`
	BranchIndex        int16              `json:"branch_index"`
	State              core.ActorState    `json:"state"`
	Epoch              core.Epoch         `json:"epoch"`
	OwnerWorkerID      *string            `json:"owner_worker_id"`
	LeaseExpiresAt     *time.Time         `json:"lease_expires_at"`
	StateDeadlineAt    *time.Time         `json:"state_deadline_at"`
	ActiveManifestID   *core.ManifestID   `json:"active_manifest_id"`
	LastEventSeq       core.Seq           `json:"last_event_seq"`
	CheckpointSeq      core.Seq           `json:"checkpoint_seq"`
	RuntimeFingerprint string             `json:"runtime_fingerprint"`
	PrimaryBackend     core.BackendID     `json:"primary_backend"`
	DirtyMemMB         int                `json:"dirty_mem_mb"`
	CreatedAt          time.Time          `json:"created_at"`
	UpdatedAt          time.Time          `json:"updated_at"`
	LastActiveAt       time.Time          `json:"last_active_at"`
}

type ForkGroupRow struct {
	TenantID       core.TenantID      `json:"tenant_id"`
	ForkGroupID    core.ForkGroupID   `json:"fork_group_id"`
	LineageRootID  core.LineageRootID `json:"lineage_root_id"`
	ParentActorUID core.ActorUID      `json:"parent_actor_uid"`
	PrimaryBackend core.BackendID     `json:"primary_backend"`
	BranchCount    int                `json:"branch_count"`
	WinnerBranchID *core.ActorUID     `json:"winner_branch_id"`
	Epoch          core.Epoch         `json:"epoch"`
	DeadlineAt     time.Time          `json:"deadline_at"`
	DecidedAt      *time.Time         `json:"decided_at"`
	CreatedAt      time.Time          `json:"created_at"`
}

type ManifestRow struct {
	TenantID           core.TenantID    `json:"tenant_id"`
	ManifestID         core.ManifestID  `json:"manifest_id"`
	ActorUID           core.ActorUID    `json:"actor_uid"`
	Epoch              core.Epoch       `json:"epoch"`
	CheckpointSeq      core.Seq         `json:"checkpoint_seq"`
	ParentManifestID   *core.ManifestID `json:"parent_manifest_id"`
	Depth              int16            `json:"depth"`
	Tier               string           `json:"tier"`
	State              string           `json:"state"`
	BtrfsSubvolPath    string           `json:"btrfs_subvol_path"`
	CheckpointPath     *string          `json:"checkpoint_path"`
	SnapshotURI        string           `json:"snapshot_uri"`
	SnapshotSHA256     *string          `json:"snapshot_sha256"`
	WorkspaceHash      *string          `json:"workspace_hash"`
	RuntimeFingerprint string           `json:"runtime_fingerprint"`
	SizeBytes          int64            `json:"size_bytes"`
	PrepareExpiresAt   time.Time        `json:"prepare_expires_at"`
	CommittedAt        *time.Time       `json:"committed_at"`
	CreatedAt          time.Time        `json:"created_at"`
	RemoteBucket       *string          `json:"remote_bucket"`
	RemoteKey          *string          `json:"remote_key"`
	RemoteETag         *string          `json:"remote_etag"`
	RemoteBundleURI    *string          `json:"remote_bundle_uri"`
	RemoteBundleSHA256 *string          `json:"remote_bundle_sha256"`
	UploadedAt         *time.Time       `json:"uploaded_at"`
	RestoreLeaseUntil  *time.Time       `json:"restore_lease_until"`
	GCEligibleAt       *time.Time       `json:"gc_eligible_at"`
}

type WorkerRow struct {
	WorkerID           string          `json:"worker_id"`
	Endpoint           string          `json:"endpoint"`
	Incarnation        [16]byte        `json:"incarnation"`
	RuntimeFingerprint string          `json:"runtime_fingerprint"`
	State              string          `json:"state"`
	Capabilities       json.RawMessage `json:"capabilities"`
	LastSeenAt         time.Time       `json:"last_seen_at"`
	LeaseExpiresAt     time.Time       `json:"lease_expires_at"`
	CreatedAt          time.Time       `json:"created_at"`
	UpdatedAt          time.Time       `json:"updated_at"`
}

type SandboxHandleRow struct {
	TenantID          core.TenantID `json:"tenant_id"`
	ActorUID          core.ActorUID `json:"actor_uid"`
	WorkerID          string        `json:"worker_id"`
	WorkerIncarnation [16]byte      `json:"worker_incarnation"`
	Epoch             core.Epoch    `json:"epoch"`
	OperationID       [16]byte      `json:"operation_id"`
	ContainerID       string        `json:"container_id"`
	InitPID           int           `json:"init_pid"`
	WorkspacePath     string        `json:"workspace_path"`
	UDSPath           string        `json:"uds_path"`
	EgressAdminURL    string        `json:"egress_admin_url"`
	ObservedState     string        `json:"observed_state"`
	ObservedAt        time.Time     `json:"observed_at"`
	LastError         *string       `json:"last_error"`
}

type IntentRow struct {
	TenantID        core.TenantID        `json:"tenant_id"`
	IdemKey         string               `json:"idem_key"`
	ActorUID        core.ActorUID        `json:"actor_uid"`
	BranchID        core.ActorUID        `json:"branch_id"`
	ForkGroupID     *core.ForkGroupID    `json:"fork_group_id"`
	LogicalStepSeq  core.Seq             `json:"logical_step_seq"`
	FirstEpoch      core.Epoch           `json:"first_epoch"`
	SideEffectClass core.SideEffectClass `json:"side_effect_class"`
	Phase           string               `json:"phase"`
	Method          string               `json:"method"`
	Host            string               `json:"host"`
	PathPrefix      string               `json:"path_prefix"`
	BodySHA256      string               `json:"body_sha256"`
	Status          string               `json:"status"`
	ResponseStatus  *int                 `json:"response_status"`
	ResponseDigest  *string              `json:"response_digest"`
	ResponseBody    []byte               `json:"response_body"`
	CreatedAt       time.Time            `json:"created_at"`
	UpdatedAt       time.Time            `json:"updated_at"`
}

type EventRow struct {
	EventID   int64           `json:"event_id"`
	TenantID  core.TenantID   `json:"tenant_id"`
	ActorUID  core.ActorUID   `json:"actor_uid"`
	Seq       core.Seq        `json:"seq"`
	Epoch     core.Epoch      `json:"epoch"`
	TraceID   *string         `json:"trace_id"`
	Component string          `json:"component"`
	EventKind string          `json:"event_kind"`
	Payload   json.RawMessage `json:"payload"`
	Digest    string          `json:"digest"`
	CreatedAt time.Time       `json:"created_at"`
}

type PromoteResult struct {
	Epoch          core.Epoch
	WinnerBranchID core.ActorUID
	Losers         []core.ActorUID
}

type CommitManifestReq struct {
	Event          *EventRow
	TenantID       core.TenantID
	ActorUID       core.ActorUID
	ManifestID     core.ManifestID
	Epoch          core.Epoch
	SnapshotSHA256 string
	WorkspaceHash  string
	SizeBytes      int64
}

type CommitManifestResult struct {
	ManifestID       core.ManifestID
	CheckpointSeq    core.Seq
	AlreadyCommitted bool
}

type FenceIntentReq struct {
	TenantID        core.TenantID
	ActorUID        core.ActorUID
	BranchID        core.ActorUID
	Epoch           core.Epoch
	LogicalStepSeq  core.Seq
	IdemKey         string
	SideEffectClass core.SideEffectClass
	Phase           core.Phase
	Method          string
	Host            string
	PathPrefix      string
	BodySHA256      string
}

type FenceIntentResult struct {
	Cached         bool
	ResponseStatus int
	ResponseDigest string
	ResponseBody   []byte
}

func one[T any](rows pgx.Rows, err error) (T, error) {
	if err != nil {
		var zero T
		return zero, err
	}
	return pgx.CollectExactlyOneRow(rows, pgx.RowToStructByPos[T])
}

func (s *Store) GetActor(ctx context.Context, tenant core.TenantID, actor core.ActorUID) (ActorRow, error) {
	return one[ActorRow](s.pool.Query(ctx, getActor, tenant, actor))
}

func (s *Store) ListActors(ctx context.Context, tenant core.TenantID) ([]ActorRow, error) {
	rows, err := s.pool.Query(ctx, listActors, tenant)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[ActorRow])
}

func (s *Store) ActorCleanupComplete(ctx context.Context, tenant core.TenantID, actor core.ActorUID) (bool, error) {
	var complete bool
	err := s.pool.QueryRow(ctx, actorCleanupComplete, tenant, actor).Scan(&complete)
	return complete, err
}

func (s *Store) GetForkGroup(ctx context.Context, tenant core.TenantID, gid core.ForkGroupID) (ForkGroupRow, error) {
	return one[ForkGroupRow](s.pool.Query(ctx, getForkGroup, tenant, gid))
}

func (s *Store) GetManifest(ctx context.Context, tenant core.TenantID, manifestID core.ManifestID) (ManifestRow, error) {
	return one[ManifestRow](s.pool.Query(ctx, getManifest, tenant, manifestID))
}

func (s *Store) UpsertWorker(ctx context.Context, r WorkerRow) error {
	if r.LastSeenAt.IsZero() {
		r.LastSeenAt = time.Now()
	}
	_, err := s.pool.Exec(ctx, upsertWorker, r.WorkerID, r.Endpoint, r.Incarnation, r.RuntimeFingerprint, r.State, r.Capabilities, r.LastSeenAt, r.LeaseExpiresAt)
	return err
}

func (s *Store) GetWorker(ctx context.Context, workerID string) (WorkerRow, error) {
	return one[WorkerRow](s.pool.Query(ctx, getWorker, workerID))
}

func (s *Store) ListLiveWorkers(ctx context.Context) ([]WorkerRow, error) {
	rows, err := s.pool.Query(ctx, listLiveWorkers)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[WorkerRow])
}

func (s *Store) MarkExpiredWorkersLost(ctx context.Context) (int64, error) {
	tag, err := s.pool.Exec(ctx, markExpiredWorkersLost)
	return tag.RowsAffected(), err
}

func (s *Store) UpsertSandboxHandle(ctx context.Context, r SandboxHandleRow) error {
	if r.ObservedAt.IsZero() {
		r.ObservedAt = time.Now()
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, upsertSandboxHandle, r.TenantID, r.ActorUID, r.WorkerID, r.WorkerIncarnation, r.Epoch, r.OperationID, r.ContainerID, r.InitPID, r.WorkspacePath, r.UDSPath, r.EgressAdminURL, r.ObservedState, r.ObservedAt, r.LastError)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE actors SET owner_worker_id=$3 WHERE tenant_id=$1 AND actor_uid=$2`, r.TenantID, r.ActorUID, r.WorkerID)
		return err
	})
}

func (s *Store) GetSandboxHandle(ctx context.Context, tenant core.TenantID, actor core.ActorUID) (SandboxHandleRow, error) {
	return one[SandboxHandleRow](s.pool.Query(ctx, getSandboxHandle, tenant, actor))
}

func (s *Store) ListWorkerSandboxHandles(ctx context.Context, workerID, fingerprint string) ([]SandboxHandleRow, error) {
	rows, err := s.pool.Query(ctx, `SELECT h.* FROM sandbox_handles h
 JOIN actors a USING (tenant_id, actor_uid)
 WHERE h.worker_id=$1 AND a.owner_worker_id=$1 AND h.epoch=a.epoch AND a.runtime_fingerprint=$2
 ORDER BY h.tenant_id, h.actor_uid`, workerID, fingerprint)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[SandboxHandleRow])
}

// RecoverWorker publishes the new lease and adopted handles together so Control
// never observes a half-updated incarnation during a normal Worker restart.
func (s *Store) RecoverWorker(ctx context.Context, worker WorkerRow, handles []SandboxHandleRow) error {
	worker.LastSeenAt = time.Now()
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		for _, h := range handles {
			if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext($1 || '/' || $2))`, string(h.TenantID), h.ActorUID.String()); err != nil {
				return err
			}
		}
		if _, err := tx.Exec(ctx, upsertWorker, worker.WorkerID, worker.Endpoint, worker.Incarnation, worker.RuntimeFingerprint, worker.State, worker.Capabilities, worker.LastSeenAt, worker.LeaseExpiresAt); err != nil {
			return err
		}
		for _, h := range handles {
			_, err := tx.Exec(ctx, `UPDATE sandbox_handles h SET worker_incarnation=$3, egress_admin_url=$4, observed_at=now()
 WHERE tenant_id=$1 AND actor_uid=$2 AND worker_id=$5 AND epoch=$6 AND container_id=$7 AND init_pid=$8
 AND EXISTS (SELECT 1 FROM actors a WHERE a.tenant_id=h.tenant_id AND a.actor_uid=h.actor_uid AND a.epoch=h.epoch AND a.owner_worker_id=h.worker_id)`, h.TenantID, h.ActorUID, worker.Incarnation, h.EgressAdminURL, worker.WorkerID, h.Epoch, h.ContainerID, h.InitPID)
			if err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *Store) DeleteSandboxHandle(ctx context.Context, tenant core.TenantID, actor core.ActorUID) error {
	_, err := s.pool.Exec(ctx, deleteSandboxHandle, tenant, actor)
	return err
}

func (s *Store) MarkManifestUploaded(ctx context.Context, tenant core.TenantID, manifestID core.ManifestID, bucket, key, etag, bundleURI, bundleSHA256 string, sizeBytes int64) error {
	tag, err := s.pool.Exec(ctx, markManifestUploaded, tenant, manifestID, bucket, key, etag, bundleURI, bundleSHA256, sizeBytes)
	if err == nil && tag.RowsAffected() == 0 {
		return pgx.ErrNoRows
	}
	return err
}

func (s *Store) AcquireRestoreLease(ctx context.Context, tenant core.TenantID, manifestID core.ManifestID, lease time.Duration) error {
	tag, err := s.pool.Exec(ctx, acquireRestoreLease, tenant, manifestID, lease.Microseconds())
	if err == nil && tag.RowsAffected() == 0 {
		return pgx.ErrNoRows
	}
	return err
}

func (s *Store) ReleaseRestoreLease(ctx context.Context, tenant core.TenantID, manifestID core.ManifestID) error {
	tag, err := s.pool.Exec(ctx, releaseRestoreLease, tenant, manifestID)
	if err == nil && tag.RowsAffected() == 0 {
		return pgx.ErrNoRows
	}
	return err
}

func (s *Store) SweepExpiredPreparing(ctx context.Context, grace time.Duration) (int64, error) {
	tag, err := s.pool.Exec(ctx, sweepExpiredPreparing, grace.Microseconds())
	return tag.RowsAffected(), err
}

func (s *Store) SweepUnreferencedCommitted(ctx context.Context) (int64, error) {
	tag, err := s.pool.Exec(ctx, sweepUnreferencedCommitted)
	return tag.RowsAffected(), err
}

func (s *Store) CountInProgressOpaque(ctx context.Context, tenant core.TenantID, actor core.ActorUID, epoch core.Epoch) (int, error) {
	var count int
	err := s.pool.QueryRow(ctx, countInProgressOpaque, tenant, actor, epoch).Scan(&count)
	return count, err
}

func (s *Store) BumpActorEpochAndState(ctx context.Context, tenant core.TenantID, actor core.ActorUID, expectedEpoch core.Epoch, to core.ActorState) (core.Epoch, error) {
	var epoch core.Epoch
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		a, err := one[ActorRow](tx.Query(ctx, lockActor, tenant, actor))
		if err != nil {
			return err
		}
		if a.Epoch != expectedEpoch {
			return core.ErrEpochStale
		}
		if a.State != to && !core.ValidActorTransition(a.State, to) {
			return core.ErrSuspendRaced
		}
		return tx.QueryRow(ctx, bumpActorEpochAndState, tenant, actor, expectedEpoch, to).Scan(&epoch)
	})
	return epoch, err
}

func (s *Store) TouchActorActivity(ctx context.Context, tenant core.TenantID, actor core.ActorUID) error {
	tag, err := s.pool.Exec(ctx, touchActorActivity, tenant, actor)
	if err == nil && tag.RowsAffected() == 0 {
		return pgx.ErrNoRows
	}
	return err
}

func (s *Store) ListActorsForReconcile(ctx context.Context, limit int) ([]ActorRow, error) {
	rows, err := s.pool.Query(ctx, listActorsForReconcile, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[ActorRow])
}

func (s *Store) WithActorAdvisoryLock(ctx context.Context, tenant core.TenantID, actor core.ActorUID, fn func(pgx.Tx) error) (bool, error) {
	// Keep the lock transaction separate so manifest commits are durable before teardown,
	// and actor RPCs cannot exhaust the query pool while holding all its connections.
	conn, err := pgx.ConnectConfig(ctx, s.pool.Config().ConnConfig.Copy())
	if err != nil {
		return false, err
	}
	defer conn.Close(context.WithoutCancel(ctx))
	var locked bool
	err = pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, tryActorAdvisoryLock, string(tenant), actor.String()).Scan(&locked); err != nil {
			return err
		}
		if locked {
			return fn(tx)
		}
		return nil
	})
	return locked, err
}

func (s *Store) CreateActor(ctx context.Context, row ActorRow) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error { return createActor(ctx, tx, row) })
}

func createActor(ctx context.Context, tx pgx.Tx, r ActorRow) error {
	if r.ActiveManifestID != nil {
		if err := tx.QueryRow(ctx, lockCommittedManifest, r.TenantID, r.ActiveManifestID).Scan(new(int16)); err != nil {
			return err
		}
	}
	_, err := tx.Exec(ctx, insertActor, r.TenantID, r.ActorUID, r.LineageRootID, r.RoutingID, r.ForkGroupID, r.BranchIndex,
		r.State, r.Epoch, r.OwnerWorkerID, r.LeaseExpiresAt, r.StateDeadlineAt, r.ActiveManifestID, r.LastEventSeq, r.CheckpointSeq,
		r.RuntimeFingerprint, r.PrimaryBackend, r.DirtyMemMB)
	return err
}

func (s *Store) CreateForkGroup(ctx context.Context, g ForkGroupRow, branches []ActorRow) error {
	if len(branches) != g.BranchCount {
		return fmt.Errorf("branch count %d differs from group count %d", len(branches), g.BranchCount)
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, insertGroup, g.TenantID, g.ForkGroupID, g.LineageRootID, g.ParentActorUID, g.PrimaryBackend, g.BranchCount, g.Epoch, g.DeadlineAt)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return pgx.ErrNoRows
		}
		for index, b := range branches {
			b.TenantID, b.LineageRootID, b.ForkGroupID, b.PrimaryBackend, b.BranchIndex = g.TenantID, g.LineageRootID, &g.ForkGroupID, g.PrimaryBackend, int16(index)
			if err := createActor(ctx, tx, b); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *Store) Promote(ctx context.Context, tenant core.TenantID, gid core.ForkGroupID, winner core.ActorUID) (PromoteResult, error) {
	var r PromoteResult
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, promoteGroup, tenant, gid, winner).Scan(&r.Epoch, &r.WinnerBranchID)
		if errors.Is(err, pgx.ErrNoRows) {
			var lost, expired bool
			if err := tx.QueryRow(ctx, promotionFailure, tenant, gid, winner).Scan(&lost, &expired); err != nil {
				return err
			}
			if lost {
				return core.ErrAlreadyPromoted
			}
			if expired {
				return core.ErrPromotedExpired
			}
			return pgx.ErrNoRows
		}
		if err != nil {
			return err
		}
		rows, err := tx.Query(ctx, drainLosers, tenant, gid, winner)
		if err != nil {
			return err
		}
		r.Losers, err = pgx.CollectRows(rows, pgx.RowTo[core.ActorUID])
		return err
	})
	if err != nil {
		return PromoteResult{}, err
	}
	return r, nil
}

func (s *Store) UpdateActorState(ctx context.Context, tenant core.TenantID, actor core.ActorUID, epoch core.Epoch, to core.ActorState) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		a, err := one[ActorRow](tx.Query(ctx, lockActor, tenant, actor))
		if err != nil {
			return err
		}
		if a.Epoch != epoch {
			return core.ErrEpochStale
		}
		if a.State == to {
			return nil
		}
		if !core.ValidActorTransition(a.State, to) {
			return core.ErrSuspendRaced
		}
		_, err = tx.Exec(ctx, updateActorState, tenant, actor, to)
		return err
	})
}

func (s *Store) BeginManifest(ctx context.Context, m ManifestRow) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		a, err := one[ActorRow](tx.Query(ctx, lockActor, m.TenantID, m.ActorUID))
		if err != nil {
			return err
		}
		if a.Epoch != m.Epoch {
			return core.ErrSuspendRaced
		}
		if m.RuntimeFingerprint != a.RuntimeFingerprint {
			return core.ErrFingerprintMismatch
		}
		switch a.State {
		case core.StateHotActive:
			if _, err := tx.Exec(ctx, startSnapshot, m.TenantID, m.ActorUID); err != nil {
				return err
			}
		case core.StateDraining, core.StateSnapPreparing:
		default:
			return core.ErrSuspendRaced
		}
		if m.ParentManifestID != nil {
			var depth int16
			if err := tx.QueryRow(ctx, lockCommittedManifest, m.TenantID, m.ParentManifestID).Scan(&depth); err != nil {
				return err
			}
			if depth != 0 {
				return errors.New("manifest parent must have depth zero")
			}
		}
		_, err = tx.Exec(ctx, insertManifest, m.TenantID, m.ManifestID, m.ActorUID, m.Epoch, m.CheckpointSeq, m.ParentManifestID, m.Depth, m.Tier,
			m.BtrfsSubvolPath, m.CheckpointPath, m.SnapshotURI, m.RuntimeFingerprint, m.SizeBytes, m.PrepareExpiresAt)
		return err
	})
}

func (s *Store) CommitManifest(ctx context.Context, req CommitManifestReq) (CommitManifestResult, error) {
	var result CommitManifestResult
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		a, err := one[ActorRow](tx.Query(ctx, lockActor, req.TenantID, req.ActorUID))
		if err != nil {
			return err
		}
		m, err := one[ManifestRow](tx.Query(ctx, lockManifest, req.TenantID, req.ManifestID))
		if err != nil {
			return err
		}
		if a.Epoch != req.Epoch || m.Epoch != req.Epoch || m.ActorUID != req.ActorUID {
			return core.ErrSuspendRaced
		}
		result.ManifestID, result.CheckpointSeq = m.ManifestID, m.CheckpointSeq
		if m.State == "COMMITTED" && *m.SnapshotSHA256 == req.SnapshotSHA256 && *m.WorkspaceHash == req.WorkspaceHash {
			result.AlreadyCommitted = true
			return nil
		}
		if m.State != "PREPARING" || (a.State != core.StateSnapPreparing && a.State != core.StateDraining) || m.CheckpointSeq < a.CheckpointSeq {
			return core.ErrSuspendRaced
		}
		lost, err := lostPromotion(ctx, tx, a)
		if err != nil {
			return err
		}
		if lost {
			return core.ErrSuspendRaced
		}
		if _, err := tx.Exec(ctx, publishSnapshot, req.TenantID, m.ManifestID, req.SnapshotSHA256, req.WorkspaceHash, req.SizeBytes); err != nil {
			return err
		}
		state := core.StateWarmLocal
		if m.Tier == "REMOTE_S3" {
			state = core.StateColdRemote
		}
		if m.Tier == "REMOTE_S3" && (m.UploadedAt == nil || m.RemoteKey == nil || *m.RemoteKey == "") {
			return errors.New("remote manifest not uploaded")
		}
		if req.Event != nil {
			ev := req.Event
			if _, err = tx.Exec(ctx, advanceSeq, req.TenantID, req.ActorUID, ev.Seq); err != nil {
				return err
			}
			if _, err = tx.Exec(ctx, insertEvent, req.TenantID, req.ActorUID, ev.Seq, req.Epoch, ev.TraceID, ev.Component, ev.EventKind, ev.Payload, ev.Digest); err != nil {
				return err
			}
		}
		_, err = tx.Exec(ctx, installSnapshot, req.TenantID, req.ActorUID, m.ManifestID, m.CheckpointSeq, state)
		return err
	})
	if err != nil {
		return CommitManifestResult{}, err
	}
	return result, nil
}

func lostPromotion(ctx context.Context, tx pgx.Tx, a ActorRow) (bool, error) {
	if a.ForkGroupID == nil {
		return false, nil
	}
	var lost bool
	err := tx.QueryRow(ctx, branchLost, a.TenantID, a.ForkGroupID, a.ActorUID).Scan(&lost)
	return lost, err
}

func (s *Store) FenceAndBeginIntent(ctx context.Context, req FenceIntentReq) (FenceIntentResult, error) {
	var result FenceIntentResult
	var halted bool
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		a, err := one[ActorRow](tx.Query(ctx, lockActor, req.TenantID, req.ActorUID))
		if err != nil {
			return err
		}
		if a.Epoch != req.Epoch {
			return core.ErrEpochStale
		}
		lost, err := lostPromotion(ctx, tx, a)
		if err != nil {
			return err
		}
		if lost || (a.ForkGroupID != nil && req.BranchID != a.ActorUID) {
			return core.ErrStaleBranch
		}
		if req.SideEffectClass == core.ClassOpaque && req.Phase != core.PhaseCommit {
			return core.ErrPhaseDenied
		}
		tag, err := tx.Exec(ctx, insertIntent, req.TenantID, req.IdemKey, req.ActorUID, req.BranchID, a.ForkGroupID, req.LogicalStepSeq,
			req.Epoch, req.SideEffectClass, req.Phase.String(), req.Method, req.Host, req.PathPrefix, req.BodySHA256)
		if err != nil || tag.RowsAffected() == 1 {
			return err
		}

		prior, err := one[IntentRow](tx.Query(ctx, lockIntent, req.TenantID, req.IdemKey))
		if err != nil {
			return err
		}
		if prior.BodySHA256 != req.BodySHA256 || prior.ActorUID != req.ActorUID || prior.BranchID != req.BranchID ||
			prior.LogicalStepSeq != req.LogicalStepSeq || prior.SideEffectClass != req.SideEffectClass ||
			prior.Phase != req.Phase.String() || prior.Method != req.Method || prior.Host != req.Host || prior.PathPrefix != req.PathPrefix {
			return core.ErrIdemKeyReuse
		}
		switch prior.Status {
		case "COMPLETED":
			if prior.ResponseStatus == nil {
				return errors.New("completed intent lacks response status")
			}
			result = FenceIntentResult{Cached: true, ResponseStatus: *prior.ResponseStatus, ResponseDigest: *prior.ResponseDigest, ResponseBody: prior.ResponseBody}
		case "IN_PROGRESS":
			if req.SideEffectClass == core.ClassOpaque {
				_, err = tx.Exec(ctx, haltIntent, req.TenantID, req.IdemKey)
				halted = true
			}
		case "AMBIGUOUS_HALT":
			halted = true
		default:
			return fmt.Errorf("intent %s is %s", req.IdemKey, prior.Status)
		}
		return err
	})
	if err != nil {
		return FenceIntentResult{}, err
	}
	// The OPAQUE halt must commit before the caller sees the rejection.
	if halted {
		return FenceIntentResult{}, core.ErrAmbiguousHalt
	}
	return result, nil
}

func (s *Store) CompleteIntent(ctx context.Context, tenant core.TenantID, idemKey string, status int, digest string, body []byte) error {
	tag, err := s.pool.Exec(ctx, completeIntent, tenant, idemKey, status, digest, body)
	if err == nil && tag.RowsAffected() == 0 {
		return pgx.ErrNoRows
	}
	return err
}

func (s *Store) MarkIntentAmbiguous(ctx context.Context, tenant core.TenantID, idemKey string) error {
	tag, err := s.pool.Exec(ctx, haltIntent, tenant, idemKey)
	if err == nil && tag.RowsAffected() == 0 {
		return pgx.ErrNoRows
	}
	return err
}

func (s *Store) MarkGCPending(ctx context.Context, tenant core.TenantID, manifestID core.ManifestID) (ManifestRow, error) {
	var m ManifestRow
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		// Reference creators lock the same manifest before attaching an actor or a child.
		if _, err := one[ManifestRow](tx.Query(ctx, lockManifest, tenant, manifestID)); err != nil {
			return err
		}
		var err error
		m, err = one[ManifestRow](tx.Query(ctx, markGCPending, tenant, manifestID))
		return err
	})
	if err != nil {
		return ManifestRow{}, err
	}
	return m, nil
}

func (s *Store) ClaimGCPendingLeaves(ctx context.Context, limit int) ([]ManifestRow, error) {
	rows, err := s.pool.Query(ctx, claimLeaves, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[ManifestRow])
}

func (s *Store) CompleteGCManifest(ctx context.Context, tenant core.TenantID, manifestID core.ManifestID) error {
	tag, err := s.pool.Exec(ctx, finishGC, tenant, manifestID)
	if err == nil && tag.RowsAffected() == 0 {
		return pgx.ErrNoRows
	}
	return err
}

func (s *Store) AppendEvent(ctx context.Context, ev EventRow) (core.Seq, error) {
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if ev.Seq > 0 {
			tag, err := tx.Exec(ctx, advanceSeq, ev.TenantID, ev.ActorUID, ev.Seq)
			if err != nil {
				return err
			}
			if tag.RowsAffected() == 0 {
				return errors.New("event sequence must advance actor")
			}
		}
		_, err := tx.Exec(ctx, insertEvent, ev.TenantID, ev.ActorUID, ev.Seq, ev.Epoch, ev.TraceID, ev.Component, ev.EventKind, ev.Payload, ev.Digest)
		return err
	})
	if err != nil {
		return 0, err
	}
	return ev.Seq, nil
}

func (s *Store) ListEvents(ctx context.Context, tenant core.TenantID, actor core.ActorUID, afterSeq core.Seq, limit int) ([]EventRow, error) {
	rows, err := s.pool.Query(ctx, listEvents, tenant, actor, afterSeq, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[EventRow])
}

func (s *Store) LatestActorManifest(ctx context.Context, t core.TenantID, id core.ActorUID) (ManifestRow, error) {
	return one[ManifestRow](s.pool.Query(ctx, `SELECT * FROM manifests WHERE tenant_id=$1 AND actor_uid=$2 AND state IN ('PREPARING','COMMITTED') ORDER BY created_at DESC LIMIT 1`, t, id))
}

// RunWithAdvisoryLeader contends for a session-scoped PostgreSQL advisory lock
// on a dedicated connection so at most one control replica runs background loops.
// If the leader process dies or its PG session drops, PostgreSQL releases the
// session lock automatically and a standby replica takes over on the next tick.
func (s *Store) RunWithAdvisoryLeader(ctx context.Context, lockKey int64, retryInterval, pingInterval time.Duration, onLead func(context.Context) error) error {
	if retryInterval <= 0 {
		retryInterval = 500 * time.Millisecond
	}
	if pingInterval <= 0 {
		pingInterval = time.Second
	}
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		conn, err := s.pool.Acquire(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(retryInterval):
				continue
			}
		}
		var locked bool
		err = conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, lockKey).Scan(&locked)
		if err != nil || !locked {
			if err != nil {
				_ = conn.Conn().Close(context.WithoutCancel(ctx))
			}
			conn.Release()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(retryInterval):
				continue
			}
		}

		leadCtx, cancelLead := context.WithCancel(ctx)
		watchStop := make(chan struct{})
		watchDone := make(chan bool, 1)
		go func() {
			tick := time.NewTicker(pingInterval)
			defer tick.Stop()
			broken := false
			for {
				select {
				case <-watchStop:
					watchDone <- broken
					return
				case <-tick.C:
					pingCtx, cancelPing := context.WithTimeout(leadCtx, pingInterval)
					var one int
					perr := conn.QueryRow(pingCtx, `SELECT 1`).Scan(&one)
					cancelPing()
					if perr != nil {
						broken = true
						cancelLead()
						watchDone <- broken
						return
					}
				}
			}
		}()

		leadErr := onLead(leadCtx)
		cancelLead()
		close(watchStop)
		broken := <-watchDone

		if broken {
			_ = conn.Conn().Close(context.WithoutCancel(ctx))
		} else {
			unlockCtx, cancelUnlock := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
			if _, uerr := conn.Exec(unlockCtx, `SELECT pg_advisory_unlock($1)`, lockKey); uerr != nil {
				_ = conn.Conn().Close(unlockCtx)
			}
			cancelUnlock()
		}
		conn.Release()

		if ctx.Err() != nil {
			return ctx.Err()
		}
		if leadErr != nil && !errors.Is(leadErr, context.Canceled) {
			return leadErr
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(retryInterval):
		}
	}
}
