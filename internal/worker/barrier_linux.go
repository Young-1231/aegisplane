//go:build linux

package worker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"

	"aegisplane/internal/core"
	"golang.org/x/sys/unix"
)

func (d *RunscDriver) Suspend(ctx context.Context, h core.SandboxHandle, dir core.CheckpointDir) (_ core.Snapshot, err error) {
	var zero core.Snapshot
	data, err := os.ReadFile(filepath.Join(d.bundle(h.ContainerID), "config.json"))
	if err != nil {
		return zero, err
	}
	var config struct{ Annotations map[string]string }
	if err = json.Unmarshal(data, &config); err != nil {
		return zero, err
	}
	version := core.NewManifestID().String()
	if dir.SubvolPath == "" {
		dir.SubvolPath = filepath.Join(d.cfg.BtrfsRoot, "snapshots", version)
	}
	if dir.CheckpointPath == "" {
		dir.CheckpointPath = filepath.Join(d.cfg.CheckpointRoot, version)
	}
	workspace, err := filepath.EvalSymlinks(h.WorkspacePath)
	if err != nil {
		return zero, err
	}
	for _, p := range []string{dir.SubvolPath, dir.CheckpointPath} {
		if !filepath.IsAbs(p) {
			return zero, fmt.Errorf("expected absolute snapshot destination: %s", p)
		}
		if err = prepareParent(workspace, filepath.Dir(p)); err != nil {
			return zero, err
		}
		if _, e := os.Lstat(p); !errors.Is(e, os.ErrNotExist) {
			if e != nil {
				return zero, e
			}
			return zero, fmt.Errorf("%s: %w", p, os.ErrExist)
		}
	}
	if err = checkFreeSpace(filepath.Dir(dir.CheckpointPath)); err != nil {
		return zero, err
	}
	drained := h.EgressAdminURL != ""
	if drained {
		if err = DrainEgressAdmin(ctx, h.EgressAdminURL, d.cfg.DrainTimeout); err != nil {
			return zero, err
		}
	}
	completed := false
	defer func() {
		if err != nil && drained && !completed {
			err = errors.Join(err, UndrainEgressAdmin(context.WithoutCancel(ctx), h.EgressAdminURL))
		}
	}()
	if err = pauseSandbox(ctx, d.cfg.RunscBin, h.ContainerID); err != nil {
		return zero, err
	}
	rollback := context.WithoutCancel(ctx)
	paused := true
	defer func() {
		if err != nil && paused {
			err = errors.Join(err, command(rollback, d.cfg.RunscBin, "--platform=systrap", "resume", h.ContainerID))
		}
	}()
	workspaceHash, err := syncAndHashWorkspace(workspace)
	if err != nil {
		return zero, err
	}
	if err = btrfsSnapshotRO(ctx, workspace, dir.SubvolPath); err != nil {
		return zero, err
	}
	if err = os.Mkdir(dir.CheckpointPath, 0700); err != nil {
		return zero, err
	}
	err = checkpointDirect(ctx, d.cfg.RunscBin, h.ContainerID, dir.CheckpointPath, d.cfg.CheckpointFlags...)
	if err != nil {
		return zero, err
	}
	// After a successful checkpoint runsc may already have stopped the guest.
	paused = false
	digest, size, err := hashDirSHA256(dir.CheckpointPath)
	if err != nil {
		return zero, err
	}
	snap := core.Snapshot{
		ActorUID: h.ActorUID, TenantID: h.TenantID,
		SubvolPath: dir.SubvolPath, ParentSubvolPath: config.Annotations["aegis.parent-subvolume"],
		CheckpointPath: dir.CheckpointPath, WorkspaceHash: workspaceHash,
		SnapshotSHA256: digest, SizeBytes: size, RuntimeFingerprint: h.RuntimeFingerprint,
	}
	completed = true
	return snap, nil
}

func prepareParent(workspace, path string) error {
	resolved, err := filepath.EvalSymlinks(path)
	if errors.Is(err, os.ErrNotExist) {
		if err = prepareParent(workspace, filepath.Dir(path)); err != nil {
			return err
		}
		return os.MkdirAll(path, 0700)
	}
	if err != nil {
		return err
	}
	rel, err := filepath.Rel(workspace, resolved)
	if err != nil {
		return err
	}
	if rel == "." || filepath.IsLocal(rel) {
		return fmt.Errorf("snapshot destination inside workspace: %s", path)
	}
	return nil
}

func pauseSandbox(ctx context.Context, runsc, id string) error {
	return command(ctx, runsc, "--platform=systrap", "pause", id)
}
func syncAndHashWorkspace(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	if err = unix.Syncfs(int(f.Fd())); err != nil {
		return "", err
	}
	digest, _, err := hashDirSHA256(path)
	return digest, err
}
func btrfsSnapshotRO(ctx context.Context, src, dst string) error {
	return command(ctx, "btrfs", "subvolume", "snapshot", "-r", src, dst)
}
func checkpointDirect(ctx context.Context, runsc, id, path string, flags ...string) error {
	args := []string{"--platform=systrap", "checkpoint", "--image-path=" + path}
	args = append(args, flags...)
	args = append(args, id)
	return command(ctx, runsc, args...)
}

func hashDirSHA256(root string) (string, int64, error) {
	h := sha256.New()
	var size int64
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		fmt.Fprintf(h, "%d:%s:%d:", len(rel), rel, info.Mode())
		switch {
		case info.Mode().IsRegular():
			fmt.Fprintf(h, "%d:", info.Size())
			f, err := os.Open(path)
			if err != nil {
				return err
			}
			n, err := io.Copy(h, f)
			size += n
			return errors.Join(err, f.Close())
		case info.Mode()&os.ModeSymlink != 0:
			dest, err := os.Readlink(path)
			if err != nil {
				return err
			}
			fmt.Fprintf(h, "%d:%s", len(dest), dest)
		}
		return nil
	})
	if err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(h.Sum(nil)), size, nil
}
