package store

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"aegisplane/internal/core"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestPostgresInvariants(t *testing.T) {
	dsn := os.Getenv("AEGIS_TEST_PG")
	if dsn == "" {
		t.Skip("AEGIS_TEST_PG not set")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	s, err := Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var version int
	if err := s.pool.QueryRow(ctx, "SELECT current_setting('server_version_num')::int").Scan(&version); err != nil {
		t.Fatal(err)
	}
	if version/10000 != 16 {
		t.Fatalf("expected PostgreSQL 16, got server_version_num %d", version)
	}
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.Migrate(ctx); err != nil {
		t.Fatalf("repeat migration: %v", err)
	}
	tenant := core.TenantID("batch1-" + core.NewActorUID().String())
	lineage := core.NewLineageRootID()
	defer func() {
		for _, q := range []string{
			"DELETE FROM intents WHERE tenant_id=$1",
			"DELETE FROM sandbox_handles WHERE tenant_id=$1",
			"UPDATE actors SET active_manifest_id=NULL, fork_group_id=NULL, branch_index=0 WHERE tenant_id=$1",
			"DELETE FROM manifests WHERE tenant_id=$1 AND depth=1",
			"DELETE FROM manifests WHERE tenant_id=$1",
			"DELETE FROM fork_groups WHERE tenant_id=$1",
			"DELETE FROM actors WHERE tenant_id=$1",
			"DELETE FROM workers WHERE worker_id LIKE $1 || '%'",
		} {
			if _, err := s.pool.Exec(ctx, q, tenant); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	actor := func() ActorRow {
		id := core.NewActorUID()
		return ActorRow{TenantID: tenant, ActorUID: id, LineageRootID: lineage, RoutingID: id.String(), State: core.StateHotActive, Epoch: 1, RuntimeFingerprint: "runsc-test"}
	}
	createActor := func(t *testing.T) ActorRow {
		t.Helper()
		a := actor()
		if err := s.CreateActor(ctx, a); err != nil {
			t.Fatal(err)
		}
		return a
	}
	manifest := func(a ActorRow) ManifestRow {
		id := core.NewManifestID()
		return ManifestRow{TenantID: tenant, ActorUID: a.ActorUID, Epoch: a.Epoch, ManifestID: id, CheckpointSeq: 5,
			Tier: "LOCAL_BTRFS", BtrfsSubvolPath: "/snap/" + id.String(), SnapshotURI: "file:///snap/" + id.String(),
			RuntimeFingerprint: a.RuntimeFingerprint, PrepareExpiresAt: time.Now().Add(time.Minute)}
	}
	t.Run("worker restart handle recovery", func(t *testing.T) {
		a := createActor(t)
		worker := WorkerRow{WorkerID: string(tenant) + "-worker", Endpoint: "http://worker", Incarnation: core.NewActorUID(), RuntimeFingerprint: a.RuntimeFingerprint, State: "READY", Capabilities: []byte(`{}`), LeaseExpiresAt: time.Now().Add(time.Minute)}
		if err := s.UpsertWorker(ctx, worker); err != nil {
			t.Fatal(err)
		}
		h := SandboxHandleRow{TenantID: tenant, ActorUID: a.ActorUID, WorkerID: worker.WorkerID, WorkerIncarnation: worker.Incarnation, Epoch: a.Epoch, OperationID: core.NewActorUID(), ContainerID: a.ActorUID.String(), InitPID: 42, WorkspacePath: "/workspaces/actor", UDSPath: "/run/actor/egress.sock", ObservedState: "RUNNING"}
		if err := s.UpsertSandboxHandle(ctx, h); err != nil {
			t.Fatal(err)
		}
		handles, err := s.ListWorkerSandboxHandles(ctx, worker.WorkerID, worker.RuntimeFingerprint)
		if err != nil || len(handles) != 1 || handles[0].WorkspacePath != h.WorkspacePath {
			t.Fatalf("recovery handles=%+v err=%v", handles, err)
		}
		worker.Incarnation = core.NewActorUID()
		handles[0].EgressAdminURL = "http://new-egress"
		if err := s.RecoverWorker(ctx, worker, handles); err != nil {
			t.Fatal(err)
		}
		recovered, err := s.GetSandboxHandle(ctx, tenant, a.ActorUID)
		if err != nil || recovered.WorkerIncarnation != worker.Incarnation || recovered.EgressAdminURL != "http://new-egress" {
			t.Fatalf("recovered=%+v err=%v", recovered, err)
		}
	})
	commit := func(m ManifestRow) CommitManifestReq {
		return CommitManifestReq{TenantID: tenant, ManifestID: m.ManifestID, ActorUID: m.ActorUID, Epoch: m.Epoch,
			SnapshotSHA256: fmt.Sprintf("%x", sha256.Sum256([]byte("checkpoint"))), WorkspaceHash: fmt.Sprintf("%x", sha256.Sum256([]byte("workspace"))), SizeBytes: 10}
	}

	t.Run("32 concurrent promotions", func(t *testing.T) {
		parent := createActor(t)
		g := ForkGroupRow{TenantID: tenant, ForkGroupID: core.NewForkGroupID(), LineageRootID: lineage, ParentActorUID: parent.ActorUID, BranchCount: 2, DeadlineAt: time.Now().Add(time.Minute)}
		winner, loser := actor(), actor()
		if err := s.CreateForkGroup(ctx, g, []ActorRow{winner, loser}); err != nil {
			t.Fatal(err)
		}
		blocker, err := s.pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer blocker.Rollback(ctx)
		if _, err := blocker.Exec(ctx, lockActor, tenant, loser.ActorUID); err != nil {
			t.Fatal(err)
		}

		type outcome struct {
			r   PromoteResult
			err error
		}
		results := make(chan outcome, 32)
		promote := func(uid core.ActorUID) {
			r, err := s.Promote(ctx, tenant, g.ForkGroupID, uid)
			results <- outcome{r, err}
		}
		go promote(winner.ActorUID)
		// Hold the first winner inside Promote while its 31 competitors enter the CAS.
		waitForBlockedQuery(t, ctx, blocker)
		for range 31 {
			go promote(loser.ActorUID)
		}
		if err := blocker.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		var wins, rejections int
		for range 32 {
			out := <-results
			switch {
			case errors.Is(out.err, core.ErrAlreadyPromoted):
				rejections++
			case out.err != nil:
				t.Fatal(out.err)
			default:
				wins++
				if out.r.Epoch != 2 || out.r.WinnerBranchID != winner.ActorUID || len(out.r.Losers) != 1 || out.r.Losers[0] != loser.ActorUID {
					t.Fatalf("promote: %+v", out.r)
				}
			}
		}
		if wins != 1 || rejections != 31 {
			t.Fatalf("%d winners, %d rejected", wins, rejections)
		}
		a, err := s.GetActor(ctx, tenant, loser.ActorUID)
		if err != nil || a.Epoch != 2 || a.State != core.StateDraining {
			t.Fatalf("loser: %+v, %v", a, err)
		}
	})

	t.Run("epoch update serializes egress fence", func(t *testing.T) {
		a := createActor(t)
		tx, err := s.pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(ctx)
		if _, err := tx.Exec(ctx, "UPDATE actors SET epoch=epoch+1 WHERE tenant_id=$1 AND actor_uid=$2", tenant, a.ActorUID); err != nil {
			t.Fatal(err)
		}
		req := FenceIntentReq{TenantID: tenant, ActorUID: a.ActorUID, BranchID: a.ActorUID, Epoch: 1, IdemKey: "invoice-42",
			SideEffectClass: core.ClassOpaque, Phase: core.PhaseCommit, Method: "POST", Host: "billing.example", PathPrefix: "/invoices", BodySHA256: fmt.Sprintf("%x", sha256.Sum256([]byte("42")))}
		done := make(chan error, 1)
		go func() { _, err := s.FenceAndBeginIntent(ctx, req); done <- err }()
		waitForBlockedQuery(t, ctx, tx)
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		if err := <-done; !errors.Is(err, core.ErrEpochStale) {
			t.Fatalf("stale fence returned %v", err)
		}
		req.Epoch++
		if _, err := s.FenceAndBeginIntent(ctx, req); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if _, err := s.FenceAndBeginIntent(ctx, req); !errors.Is(err, core.ErrAmbiguousHalt) {
				t.Fatalf("opaque retry: %v", err)
			}
		}
	})

	t.Run("phase two lost acknowledgement", func(t *testing.T) {
		a := actor()
		a.LastEventSeq = 9
		if err := s.CreateActor(ctx, a); err != nil {
			t.Fatal(err)
		}
		m := manifest(a)
		if err := s.BeginManifest(ctx, m); err != nil {
			t.Fatal(err)
		}
		req := commit(m)
		for _, retry := range []bool{false, true} {
			r, err := s.CommitManifest(ctx, req)
			if err != nil || r.AlreadyCommitted != retry || r.CheckpointSeq != m.CheckpointSeq {
				t.Fatalf("commit: %+v, %v", r, err)
			}
		}
		got, err := s.GetActor(ctx, tenant, a.ActorUID)
		if err != nil || got.LastEventSeq != a.LastEventSeq || got.CheckpointSeq != 5 || got.State != core.StateWarmLocal || got.ActiveManifestID == nil || *got.ActiveManifestID != m.ManifestID {
			t.Fatalf("actor after commit: %+v, %v", got, err)
		}
		req.WorkspaceHash = req.SnapshotSHA256
		if _, err := s.CommitManifest(ctx, req); !errors.Is(err, core.ErrSuspendRaced) {
			t.Fatalf("conflicting retry: %v", err)
		}
	})

	t.Run("restrict active and parent manifests", func(t *testing.T) {
		a := createActor(t)
		m := manifest(a)
		if err := s.BeginManifest(ctx, m); err != nil {
			t.Fatal(err)
		}
		if _, err := s.CommitManifest(ctx, commit(m)); err != nil {
			t.Fatal(err)
		}
		deleteParent := func(constraint string) {
			t.Helper()
			_, err := s.pool.Exec(ctx, "DELETE FROM manifests WHERE tenant_id=$1 AND manifest_id=$2", tenant, m.ManifestID)
			var pgErr *pgconn.PgError
			if !errors.As(err, &pgErr) || pgErr.Code != "23503" || pgErr.ConstraintName != constraint {
				t.Fatalf("expected %s restrict violation, got %v", constraint, err)
			}
		}
		deleteParent("fk_actors_active_manifest")
		child := manifest(createActor(t))
		child.Depth, child.ParentManifestID = 1, &m.ManifestID
		if err := s.BeginManifest(ctx, child); err != nil {
			t.Fatal(err)
		}
		if _, err := s.pool.Exec(ctx, "UPDATE actors SET active_manifest_id=NULL WHERE tenant_id=$1 AND actor_uid=$2", tenant, a.ActorUID); err != nil {
			t.Fatal(err)
		}
		deleteParent("fk_manifests_parent")
	})
}

func waitForBlockedQuery(t *testing.T, ctx context.Context, blocker pgx.Tx) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	for {
		var waiting bool
		err := blocker.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_locks
   WHERE NOT granted AND pg_backend_pid()=ANY(pg_blocking_pids(pid)))`).Scan(&waiting)
		if err != nil {
			t.Fatalf("waiting for row-lock contention: %v", err)
		}
		if waiting {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestRunWithAdvisoryLeaderPG(t *testing.T) {
	dsn := os.Getenv("AEGIS_TEST_PG")
	if dsn == "" {
		t.Skip("AEGIS_TEST_PG not set")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	s1, err := Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer s1.Close()
	s2, err := Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	lockKey := time.Now().UnixNano()
	lead1 := make(chan struct{})
	lead2 := make(chan struct{})
	ctx1, cancel1 := context.WithCancel(ctx)
	ctx2, cancel2 := context.WithCancel(ctx)
	defer cancel1()
	defer cancel2()

	go func() {
		_ = s1.RunWithAdvisoryLeader(ctx1, lockKey, 20*time.Millisecond, 100*time.Millisecond, func(lc context.Context) error {
			close(lead1)
			<-lc.Done()
			return lc.Err()
		})
	}()
	select {
	case <-lead1:
	case <-time.After(3 * time.Second):
		t.Fatal("replica 1 did not acquire advisory leader lock")
	}

	go func() {
		_ = s2.RunWithAdvisoryLeader(ctx2, lockKey, 20*time.Millisecond, 100*time.Millisecond, func(lc context.Context) error {
			close(lead2)
			<-lc.Done()
			return lc.Err()
		})
	}()
	select {
	case <-lead2:
		t.Fatal("replica 2 acquired advisory lock while replica 1 held it")
	case <-time.After(150 * time.Millisecond):
	}

	cancel1()
	select {
	case <-lead2:
	case <-time.After(3 * time.Second):
		t.Fatal("replica 2 did not take over after replica 1 stepped down")
	}
}
