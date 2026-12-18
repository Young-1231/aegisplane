package worker

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"aegisplane/internal/core"
	"aegisplane/internal/store"
)

func operationMeta(m RPCMeta, request any) markerMeta {
	meta := markerMeta{ActorUID: m.ActorUID, CreatedAt: time.Now()}
	switch q := request.(type) {
	case StartReq:
		meta.Kind = "start"
	case ForkReq:
		meta.Kind = "fork"
		meta.ManifestID = filepath.Base(q.Snapshot.CheckpointPath)
	case SuspendReq:
		meta.Kind = "suspend"
		meta.ManifestID = filepath.Base(q.Directory.CheckpointPath)
	case RestoreReq:
		meta.Kind = "restore"
		if q.LocalSnapshot != nil {
			meta.ManifestID = filepath.Base(q.LocalSnapshot.CheckpointPath)
		} else if q.RemoteKey != "" {
			meta.ManifestID = filepath.Base(filepath.Dir(filepath.Clean(q.RemoteKey)))
		}
	}
	if meta.ManifestID == "." {
		meta.ManifestID = ""
	}
	return meta
}

func (s *Server) markerExpired(completed, modified, now time.Time) bool {
	if completed.IsZero() {
		completed = modified // Legacy records have no timestamps.
	}
	return !now.Before(completed.Add(s.cfg.OpsRetention))
}

func (s *Server) actorInFlight(uid string) bool {
	for _, flight := range s.inFlight {
		if flight.record.ActorUID == uid {
			return true
		}
	}
	return false
}

// GCMarkers retains replay history for OpsRetention. Its steady-state size
// follows the operation rate over that window plus one collection interval.
func (s *Server) GCMarkers(now time.Time) error {
	s.opMu.Lock()
	defer s.opMu.Unlock()
	entries, err := os.ReadDir(s.cfg.OpsDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if strings.HasSuffix(entry.Name(), ".json.tmp") {
			path := filepath.Join(s.cfg.OpsDir, entry.Name())
			if s.inFlight[strings.TrimSuffix(path, ".tmp")] != nil || (strings.HasPrefix(entry.Name(), "snapshot-") && len(s.inFlight) != 0) {
				continue
			}
			info, err := entry.Info()
			if err != nil {
				return err
			}
			if s.markerExpired(time.Time{}, info.ModTime(), now) {
				if err := os.Remove(path); err != nil {
					return err
				}
			}
			continue
		}
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		path := filepath.Join(s.cfg.OpsDir, entry.Name())
		if s.inFlight[path] != nil {
			continue
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		var meta markerMeta
		if err := json.Unmarshal(raw, &meta); err != nil {
			return err
		}
		if strings.HasPrefix(entry.Name(), "snapshot-") {
			var snap snapshotRecord
			if err := json.Unmarshal(raw, &snap); err != nil {
				return err
			}
			if meta.ActorUID == "" {
				meta.ActorUID = snap.Snapshot.ActorUID.String()
			}
		}
		if s.actorInFlight(meta.ActorUID) {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if s.markerExpired(meta.CompletedAt, info.ModTime(), now) {
			if err := os.Remove(path); err != nil {
				return err
			}
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for uid, destroyed := range s.destroyed {
		if !now.Before(destroyed.Add(s.cfg.OpsRetention)) && !s.actorInFlight(uid) {
			delete(s.epochs, uid)
			delete(s.destroyed, uid)
		}
	}
	return nil
}

func (s *Server) RunMarkerGC(ctx context.Context) error {
	tick := time.NewTicker(min(time.Minute, s.cfg.OpsRetention))
	defer tick.Stop()
	for {
		if err := s.GCMarkers(time.Now()); err != nil {
			slog.Error("worker marker GC", "error", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
}

// reapSnapshots removes replay markers only. Manifest data remains owned by
// Control GC. Callers hold opMu so a concurrent suspend cannot lose its marker.
func (s *Server) reapSnapshotsLocked(uid, checkpoint string) error {
	entries, err := os.ReadDir(s.cfg.OpsDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if !strings.HasPrefix(entry.Name(), "snapshot-") || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		path := filepath.Join(s.cfg.OpsDir, entry.Name())
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		var record snapshotRecord
		if err := json.Unmarshal(raw, &record); err != nil {
			return err
		}
		actor := record.Snapshot.ActorUID.String()
		if record.markerMeta.ActorUID != "" {
			actor = record.markerMeta.ActorUID
		}
		if !s.actorInFlight(actor) && ((uid != "" && actor == uid) || (checkpoint != "" && record.CheckpointPath == checkpoint)) {
			if err := os.Remove(path); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *Server) reapSnapshots(uid, checkpoint string) error {
	s.opMu.Lock()
	defer s.opMu.Unlock()
	return s.reapSnapshotsLocked(uid, checkpoint)
}

func (s *Server) gcLocal(ctx context.Context, q GCLocalReq) error {
	s.opMu.Lock()
	defer s.opMu.Unlock()
	for _, flight := range s.inFlight {
		if q.CheckpointPath != "" && flight.record.ManifestID == filepath.Base(q.CheckpointPath) {
			return errors.New("manifest operation is in flight")
		}
	}
	if err := SafeDeleteLocal(ctx, s.cfg.BtrfsRoot, s.cfg.CheckpointRoot, q.SubvolPath, q.CheckpointPath); err != nil {
		return err
	}
	return s.reapSnapshotsLocked("", q.CheckpointPath)
}

// RecoverHandles runs before publishing the new worker incarnation. Only a
// persisted handle whose current epoch and live runsc PID agree can be adopted.
func (s *Server) RecoverHandles(ctx context.Context) error {
	rows, err := s.cfg.Store.ListWorkerSandboxHandles(ctx, s.cfg.WorkerID, s.cfg.RuntimeFingerprint)
	if err != nil {
		return err
	}
	if err := s.recoverHandles(ctx, rows); err != nil {
		return err
	}
	worker, err := s.workerRow()
	if err != nil {
		return err
	}
	adopted := rows[:0]
	for _, row := range rows {
		if h, ok := s.handles[row.ActorUID.String()]; ok {
			row.EgressAdminURL = h.EgressAdminURL
			adopted = append(adopted, row)
		}
	}
	return s.cfg.Store.RecoverWorker(ctx, worker, adopted)
}

func (s *Server) recoverHandles(ctx context.Context, rows []store.SandboxHandleRow) error {
	d, ok := s.cfg.Driver.(interface {
		List(context.Context) ([]ObservedSandbox, error)
	})
	if !ok {
		return nil
	}
	live, err := d.List(ctx)
	if err != nil {
		return err
	}
	for _, row := range rows {
		for _, observed := range live {
			if row.ContainerID != observed.ContainerID || row.InitPID != observed.PID || !strings.EqualFold(observed.State, "running") {
				continue
			}
			uid := row.ActorUID.String()
			admin, err := s.ensureEgress(ctx, uid, row.UDSPath)
			if err != nil {
				return err
			}
			h := core.SandboxHandle{ActorUID: row.ActorUID, TenantID: row.TenantID, ContainerID: row.ContainerID, InitPID: row.InitPID, WorkspacePath: row.WorkspacePath, UDSPath: row.UDSPath, RuntimeFingerprint: s.cfg.RuntimeFingerprint, EgressAdminURL: admin}
			s.mu.Lock()
			s.handles[uid] = h
			s.epochs[uid] = uint64(row.Epoch)
			s.mu.Unlock()
		}
	}
	return nil
}
