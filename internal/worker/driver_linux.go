//go:build linux

package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"aegisplane/internal/core"
)

type DriverConfig struct {
	RunscBin, BtrfsRoot, CheckpointRoot, CgroupSlice, RuntimeFingerprint string
	CheckpointFlags                                                      []string
	RootfsPath                                                           string
	UDSUID, UDSGID                                                       int
	DrainTimeout                                                         time.Duration
}
type RunscDriver struct{ cfg DriverConfig }

var _ core.SandboxDriver = (*RunscDriver)(nil)

func NewRunscDriver(cfg DriverConfig) (*RunscDriver, error) {
	if cfg.RunscBin == "" {
		cfg.RunscBin = "runsc"
	}
	if cfg.RootfsPath == "" {
		cfg.RootfsPath = filepath.Join(cfg.BtrfsRoot, "rootfs")
	}
	if cfg.UDSUID == 0 {
		cfg.UDSUID = 1000
	}
	if cfg.UDSGID == 0 {
		cfg.UDSGID = 1000
	}
	if !filepath.IsAbs(cfg.BtrfsRoot) || !filepath.IsAbs(cfg.CheckpointRoot) || cfg.RuntimeFingerprint == "" {
		return nil, errors.New("worker requires absolute storage roots and a runtime fingerprint")
	}
	return &RunscDriver{cfg}, nil
}

func setEgressProcAttr(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
}

func command(ctx context.Context, bin string, args ...string) error {
	out, err := exec.CommandContext(ctx, bin, args...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("%s %v: %w: %s", bin, args, err, strings.TrimSpace(string(out)))
	}
	return nil
}

// commandDetached runs a command whose detached grandchildren (e.g. runsc-sandbox)
// may inherit stdio FDs. Using regular files instead of Go pipes prevents Wait()
// from blocking until context cancellation after the CLI parent exits.
func commandDetached(ctx context.Context, bin string, args ...string) error {
	devNull, err := os.OpenFile(os.DevNull, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer devNull.Close()
	errFile, err := os.CreateTemp("", "aegis-runsc-*")
	if err != nil {
		return err
	}
	errPath := errFile.Name()
	defer os.Remove(errPath)
	defer errFile.Close()
	cmd := exec.CommandContext(ctx, bin, args...)
	cmd.Stdin = devNull
	cmd.Stdout = devNull
	cmd.Stderr = errFile
	if err = cmd.Run(); err != nil {
		out, _ := os.ReadFile(errPath)
		return fmt.Errorf("%s %v: %w: %s", bin, args, err, strings.TrimSpace(string(out)))
	}
	return nil
}

func CreateSubvolume(ctx context.Context, path string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	return command(ctx, "btrfs", "subvolume", "create", path)
}

func chownIfRoot(path string, uid, gid int) error {
	if os.Geteuid() == 0 {
		return os.Chown(path, uid, gid)
	}
	return nil
}

func secureWorkspaceRoot(path string) error {
	if os.Geteuid() == 0 {
		if err := os.Chown(path, 0, 0); err != nil {
			return err
		}
	}
	return os.Chmod(path, 0711)
}

func DeleteSubvolume(ctx context.Context, path string) error {
	if _, err := os.Lstat(path); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	err := command(ctx, "btrfs", "subvolume", "delete", path)
	if err != nil {
		if _, e := os.Lstat(path); errors.Is(e, os.ErrNotExist) {
			return nil
		}
	}
	return err
}

func (d *RunscDriver) bundle(id string) string { return filepath.Join(d.cfg.BtrfsRoot, "bundles", id) }

func (d *RunscDriver) Start(ctx context.Context, s core.SandboxSpec) (core.SandboxHandle, error) {
	return d.launch(ctx, s, s.ParentSubvolPath, "", "")
}

func (d *RunscDriver) Restore(ctx context.Context, snap core.Snapshot, s core.SandboxSpec) (core.SandboxHandle, error) {
	if snap.RuntimeFingerprint != d.cfg.RuntimeFingerprint {
		return core.SandboxHandle{}, core.ErrFingerprintMismatch
	}
	if snap.SubvolPath == "" || snap.CheckpointPath == "" {
		return core.SandboxHandle{}, errors.New("restore requires workspace and checkpoint paths")
	}
	s.ParentSubvolPath = snap.ParentSubvolPath
	return d.launch(ctx, s, snap.SubvolPath, snap.CheckpointPath, snap.WorkspaceHash)
}

func (d *RunscDriver) launch(ctx context.Context, s core.SandboxSpec, source, image, existingHash string) (_ core.SandboxHandle, err error) {
	var zero core.SandboxHandle
	id := s.ActorUID.String()
	if s.RuntimeFingerprint != "" && s.RuntimeFingerprint != d.cfg.RuntimeFingerprint {
		return zero, core.ErrFingerprintMismatch
	}
	if s.WorkspacePath == "" {
		s.WorkspacePath = filepath.Join(d.cfg.BtrfsRoot, "workspaces", id)
	}
	if s.UDSPath == "" {
		s.UDSPath = filepath.Join("/run/aegis", id, "egress.sock")
	}
	if !filepath.IsAbs(s.WorkspacePath) || !filepath.IsAbs(s.UDSPath) {
		return zero, errors.New("workspace and UDS paths must be absolute")
	}
	bundle := d.bundle(id)
	if err = os.MkdirAll(filepath.Dir(bundle), 0700); err != nil {
		return zero, err
	}
	if err = os.Mkdir(bundle, 0700); err != nil {
		return zero, err
	}
	releaseFiles := true
	rollback := context.WithoutCancel(ctx)
	defer func() {
		if err != nil && releaseFiles {
			err = errors.Join(err, os.RemoveAll(bundle))
		}
	}()
	if err = os.MkdirAll(filepath.Dir(s.WorkspacePath), 0700); err != nil {
		return zero, err
	}
	_, statErr := os.Lstat(s.WorkspacePath)
	if errors.Is(statErr, os.ErrNotExist) && source == "" && image == "" {
		if err = checkFreeSpace(filepath.Dir(s.WorkspacePath)); err != nil {
			return zero, err
		}
	}
	if statErr == nil && image != "" && existingHash == "" {
		// Same-worker remote restore replaces stale local workspace with the verified remote snapshot.
		if err = DeleteSubvolume(ctx, s.WorkspacePath); err != nil {
			return zero, err
		}
		statErr = os.ErrNotExist
	}
	if errors.Is(statErr, os.ErrNotExist) {
		args := []string{"subvolume", "create", s.WorkspacePath}
		if source != "" {
			args = []string{"subvolume", "snapshot", source, s.WorkspacePath}
		}
		if err = command(ctx, "btrfs", args...); err != nil {
			return zero, err
		}
		if err = secureWorkspaceRoot(s.WorkspacePath); err != nil {
			return zero, errors.Join(err, DeleteSubvolume(rollback, s.WorkspacePath))
		}
		defer func() {
			if err != nil && releaseFiles {
				err = errors.Join(err, DeleteSubvolume(rollback, s.WorkspacePath))
			}
		}()
	} else if statErr != nil {
		return zero, statErr
	} else {
		if existingHash == "" {
			return zero, fmt.Errorf("%s: %w", s.WorkspacePath, os.ErrExist)
		}
		hash, _, e := hashDirSHA256(s.WorkspacePath)
		if e != nil {
			return zero, e
		}
		if hash != existingHash {
			return zero, fmt.Errorf("workspace %s differs from checkpoint", s.WorkspacePath)
		}
	}
	if err = secureWorkspaceRoot(s.WorkspacePath); err != nil {
		return zero, err
	}
	guestWorkspace := filepath.Join(s.WorkspacePath, "repo")
	if info, e := os.Lstat(guestWorkspace); e == nil {
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return zero, fmt.Errorf("repository path %s must be a directory", guestWorkspace)
		}
	} else if !errors.Is(e, os.ErrNotExist) {
		return zero, e
	} else if entries, e := os.ReadDir(s.WorkspacePath); e != nil {
		return zero, e
	} else if len(entries) == 0 {
		if e = os.Mkdir(guestWorkspace, 0755); e != nil {
			return zero, e
		}
		if e = chownIfRoot(guestWorkspace, d.cfg.UDSUID, d.cfg.UDSGID); e != nil {
			return zero, e
		}
	}
	socketDir := filepath.Dir(s.UDSPath)
	if err = os.MkdirAll(socketDir, 0700); err != nil {
		return zero, err
	}
	if err = chownIfRoot(socketDir, d.cfg.UDSUID, d.cfg.UDSGID); err != nil {
		return zero, err
	}
	info, err := os.Stat(socketDir)
	if err != nil {
		return zero, err
	}
	if info.Mode().Perm() != 0700 {
		return zero, fmt.Errorf("egress directory %s requires mode 0700", socketDir)
	}
	if err = d.ensureCgroupSlice(); err != nil {
		return zero, err
	}
	if err = d.writeConfig(bundle, id, s); err != nil {
		return zero, err
	}
	args := []string{"--platform=systrap", "--network=none", "--host-uds=open"}
	if image == "" {
		args = append(args, "run", "--detach")
	} else {
		args = append(args, "restore", "--detach", "--background=false", "--image-path="+image)
	}
	if err = commandDetached(ctx, d.cfg.RunscBin, append(args, "--bundle", bundle, id)...); err != nil {
		return zero, err
	}
	defer func() {
		if err != nil {
			cleanupErr := command(rollback, d.cfg.RunscBin, "--platform=systrap", "delete", "--force", id)
			releaseFiles = cleanupErr == nil
			err = errors.Join(err, cleanupErr)
		}
	}()
	data, err := exec.CommandContext(ctx, d.cfg.RunscBin, "--platform=systrap", "state", id).Output()
	if err != nil {
		return zero, err
	}
	var state struct {
		PID int `json:"pid"`
	}
	if err = json.Unmarshal(data, &state); err != nil {
		return zero, err
	}
	if state.PID <= 0 {
		return zero, fmt.Errorf("runsc state for %s has invalid pid %d", id, state.PID)
	}
	return core.SandboxHandle{
		ActorUID: s.ActorUID, TenantID: s.TenantID,
		WorkspacePath: s.WorkspacePath, UDSPath: s.UDSPath,
		RuntimeFingerprint: d.cfg.RuntimeFingerprint,
		ContainerID:        id, InitPID: state.PID,
	}, nil
}

func (d *RunscDriver) ensureCgroupSlice() error {
	if d.cfg.CgroupSlice == "" || os.Geteuid() != 0 {
		return nil
	}
	sliceDir := filepath.Join("/sys/fs/cgroup", d.cfg.CgroupSlice)
	if err := os.MkdirAll(sliceDir, 0755); err != nil {
		return err
	}
	// Delegate cpu, memory, and pids controllers to per-sandbox child cgroups.
	// Pre-creating the parent slice prevents gVisor cgroupV2.Uninstall() from
	// owning and attempting to rmdir the shared slice while sibling sandboxes run.
	_ = os.WriteFile(filepath.Join(sliceDir, "cgroup.subtree_control"), []byte("+cpu +memory +pids"), 0644)
	return nil
}

func (d *RunscDriver) writeConfig(bundle, id string, s core.SandboxSpec) error {
	resources := map[string]any{}
	if s.MemoryMB > 0 {
		resources["memory"] = map[string]int64{"limit": int64(s.MemoryMB) << 20}
	} else {
		resources["memory"] = map[string]int64{"limit": 4096 << 20}
	}
	if s.CPUQuota > 0 {
		resources["cpu"] = map[string]int64{"quota": s.CPUQuota, "period": 100000}
	} else {
		resources["cpu"] = map[string]int64{"quota": 200000, "period": 100000}
	}
	resources["pids"] = map[string]int{"limit": 128}
	linux := map[string]any{"namespaces": []map[string]string{{"type": "pid"}, {"type": "mount"}, {"type": "ipc"}, {"type": "uts"}, {"type": "network"}}}
	if len(resources) > 0 || d.cfg.CgroupSlice != "" {
		linux["cgroupsPath"] = filepath.Join("/", d.cfg.CgroupSlice, id)
		linux["resources"] = resources
	}
	workdir := "/workspace"
	if info, err := os.Lstat(filepath.Join(s.WorkspacePath, "repo")); err == nil && info.IsDir() && info.Mode()&os.ModeSymlink == 0 {
		workdir = "/workspace/repo"
	}
	spec := map[string]any{
		"ociVersion": "1.0.2",
		"root":       map[string]any{"path": d.cfg.RootfsPath, "readonly": true},
		"process": map[string]any{
			"args":            []string{"/usr/local/bin/aegis-init"},
			"env":             []string{"PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin", "HOME=/home/aegis"},
			"cwd":             workdir,
			"user":            map[string]int{"uid": d.cfg.UDSUID, "gid": d.cfg.UDSGID},
			"noNewPrivileges": true,
		},
		"mounts": []map[string]any{
			{"destination": "/proc", "type": "proc", "source": "proc"},
			{"destination": "/tmp", "type": "tmpfs", "source": "tmpfs", "options": []string{"nosuid", "nodev", "mode=1777"}},
			{"destination": "/workspace", "type": "bind", "source": s.WorkspacePath, "options": []string{"bind", "rw", "nosuid", "nodev"}},
			{"destination": "/run/aegis", "type": "bind", "source": filepath.Dir(s.UDSPath), "options": []string{"rbind", "rw", "nosuid", "nodev"}},
		},
		"linux":       linux,
		"annotations": map[string]string{"aegis.parent-subvolume": s.ParentSubvolPath},
	}
	data, err := json.Marshal(spec)
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(bundle, "config.json"), data, 0600)
}

func (d *RunscDriver) Fork(ctx context.Context, p core.Snapshot, specs []core.SandboxSpec) ([]core.SandboxHandle, error) {
	if p.RuntimeFingerprint != d.cfg.RuntimeFingerprint {
		return nil, core.ErrFingerprintMismatch
	}
	if len(specs) < 2 || len(specs) > 8 || p.ParentSubvolPath != "" {
		return nil, errors.New("fork requires a depth-zero parent and 2 to 8 branches")
	}
	if p.SubvolPath == "" || p.CheckpointPath == "" {
		return nil, errors.New("fork requires workspace and checkpoint paths")
	}
	var branches []core.SandboxHandle
	for _, s := range specs {
		s.ParentSubvolPath = p.SubvolPath
		h, err := d.launch(ctx, s, p.SubvolPath, p.CheckpointPath, "")
		if err != nil {
			cleanup := context.WithoutCancel(ctx)
			for _, b := range branches {
				if e := d.Destroy(cleanup, b); e != nil {
					err = errors.Join(err, e)
				} else {
					err = errors.Join(err, DeleteSubvolume(cleanup, b.WorkspacePath))
				}
			}
			return nil, err
		}
		branches = append(branches, h)
	}
	return branches, nil
}

func (d *RunscDriver) Destroy(ctx context.Context, h core.SandboxHandle) error {
	if err := command(ctx, d.cfg.RunscBin, "--platform=systrap", "delete", "--force", h.ContainerID); err != nil {
		return err
	}
	err := os.Remove(h.UDSPath)
	if errors.Is(err, os.ErrNotExist) {
		err = nil
	}
	var subvolErr error
	if h.WorkspacePath != "" {
		subvolErr = DeleteSubvolume(ctx, h.WorkspacePath)
	}
	return errors.Join(err, subvolErr, os.RemoveAll(d.bundle(h.ContainerID)))
}

func (d *RunscDriver) Exec(ctx context.Context, h core.SandboxHandle, req core.ExecRequest) (core.ExecResult, error) {
	if len(req.Argv) == 0 {
		return core.ExecResult{}, errors.New("exec requires argv")
	}
	if req.TimeoutMs < 0 || req.TimeoutMs > 60000 {
		return core.ExecResult{}, errors.New("exec timeout must be between 0 and 60 seconds")
	}
	if req.Workdir == "" {
		req.Workdir = "/workspace"
		if info, err := os.Lstat(filepath.Join(h.WorkspacePath, "repo")); err == nil && info.IsDir() && info.Mode()&os.ModeSymlink == 0 {
			req.Workdir = "/workspace/repo"
		}
	}
	if req.MaxOutput <= 0 {
		req.MaxOutput = 256 << 10
	}
	env := req.Env
	if len(env) == 0 {
		env = []string{"PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin", "HOME=/home/aegis"}
	}
	args := req.Argv
	timeoutMarker := "\nAEGIS_TIMEOUT_" + core.NewActorUID().String() + "\n"
	if req.TimeoutMs > 0 {
		args = append([]string{"python3", "-c", guestTimeout, strconv.Itoa(req.TimeoutMs), timeoutMarker}, args...)
	}
	process := map[string]any{"args": args, "env": env, "cwd": req.Workdir, "user": map[string]int{"uid": d.cfg.UDSUID, "gid": d.cfg.UDSGID}, "noNewPrivileges": true}
	b, err := json.Marshal(process)
	if err != nil {
		return core.ExecResult{}, err
	}
	f, err := os.CreateTemp("", "aegis-process-*.json")
	if err != nil {
		return core.ExecResult{}, err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(b); err != nil {
		f.Close()
		return core.ExecResult{}, err
	}
	if err = f.Close(); err != nil {
		return core.ExecResult{}, err
	}
	start := time.Now()
	cmd := exec.CommandContext(ctx, d.cfg.RunscBin, "--platform=systrap", "exec", "--process", f.Name(), h.ContainerID)
	var out, stderr cappedBuffer
	out.limit, stderr.limit = req.MaxOutput, req.MaxOutput
	cmd.Stdout, cmd.Stderr = &out, &stderr
	err = cmd.Run()
	timedOut := req.TimeoutMs > 0 && bytes.HasSuffix(stderr.tail, []byte(timeoutMarker))
	result := core.ExecResult{Stdout: out.Bytes(), Stderr: bytes.TrimSuffix(stderr.Bytes(), []byte(timeoutMarker)), DurationMs: time.Since(start).Milliseconds(), Truncated: out.truncated || stderr.truncated}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		result.TimedOut = true
		result.ExitCode = 124
		return result, nil
	}
	if err == nil {
		return result, nil
	}
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		result.ExitCode = ee.ExitCode()
		result.TimedOut = timedOut && result.ExitCode == 124
		return result, nil
	}
	return result, err
}

type cappedBuffer struct {
	b         []byte
	tail      []byte
	limit     int
	truncated bool
}

func (b *cappedBuffer) Write(p []byte) (int, error) {
	n := len(p)
	b.tail = append(b.tail, p...)
	if len(b.tail) > 128 {
		b.tail = append([]byte(nil), b.tail[len(b.tail)-128:]...)
	}
	if len(b.b) < b.limit {
		kept := min(len(p), b.limit-len(b.b))
		b.b = append(b.b, p[:kept]...)
		b.truncated = kept < len(p)
	} else if len(p) > 0 {
		b.truncated = true
	}
	return n, nil
}
func (b *cappedBuffer) Bytes() []byte { return b.b }

const guestTimeout = `import os,signal,subprocess,sys
import time
limit=int(sys.argv[1])/1000
marker=sys.argv[2]
proc=subprocess.Popen(sys.argv[3:],start_new_session=True)
try:
 code=proc.wait(timeout=limit)
except subprocess.TimeoutExpired:
 try: os.killpg(proc.pid,signal.SIGTERM)
 except ProcessLookupError: pass
 deadline=time.monotonic()+2
 while time.monotonic()<deadline:
  proc.poll()
  try: os.killpg(proc.pid,0)
  except ProcessLookupError: break
  time.sleep(.05)
 try: os.killpg(proc.pid,signal.SIGKILL)
 except ProcessLookupError: pass
 proc.wait()
 sys.stderr.write(marker)
 sys.stderr.flush()
 sys.exit(124)
sys.exit(code)`

func (d *RunscDriver) List(ctx context.Context) ([]ObservedSandbox, error) {
	b, e := exec.CommandContext(ctx, d.cfg.RunscBin, "--platform=systrap", "list", "--format=json").Output()
	if e != nil {
		return nil, e
	}
	var rows []struct {
		ID     string `json:"id"`
		PID    int    `json:"pid"`
		Status string `json:"status"`
	}
	if e = json.Unmarshal(b, &rows); e != nil {
		return nil, e
	}
	out := make([]ObservedSandbox, 0, len(rows))
	for _, r := range rows {
		out = append(out, ObservedSandbox{ContainerID: r.ID, PID: r.PID, State: r.Status})
	}
	return out, nil
}
func (d *RunscDriver) Resume(ctx context.Context, cid string) error {
	return command(ctx, d.cfg.RunscBin, "--platform=systrap", "resume", cid)
}
func SafeDeleteLocal(ctx context.Context, btrfsRoot, checkpointRoot, subvolPath, checkpointPath string) error {
	for _, p := range []struct{ root, path string }{{btrfsRoot, subvolPath}, {checkpointRoot, checkpointPath}} {
		if p.path == "" {
			continue
		}
		root, e := filepath.Abs(p.root)
		if e != nil {
			return e
		}
		path, e := filepath.Abs(p.path)
		if e != nil {
			return e
		}
		rel, e := filepath.Rel(root, path)
		if e != nil || rel == "." || !filepath.IsLocal(rel) {
			return fmt.Errorf("path escapes deletion root: %s", p.path)
		}
		if info, e := os.Lstat(path); e == nil && info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("refusing symlink deletion: %s", path)
		} else if e != nil && !errors.Is(e, os.ErrNotExist) {
			return e
		}
	}
	if subvolPath != "" {
		if e := DeleteSubvolume(ctx, subvolPath); e != nil {
			return e
		}
	}
	if checkpointPath != "" {
		return os.RemoveAll(checkpointPath)
	}
	return nil
}
