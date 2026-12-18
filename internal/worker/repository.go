package worker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"

	"aegisplane/internal/core"
	"aegisplane/internal/repoarchive"
)

type repositoryResponse struct {
	Manifest repoarchive.Manifest `json:"manifest"`
}

func (s *Server) handleRepository(w http.ResponseWriter, r *http.Request, uid string) {
	meta, ok := s.rpcMetaFromHeaders(w, r)
	if !ok {
		return
	}
	if meta.ActorUID != uid {
		fail(w, http.StatusBadRequest, errors.New("sandbox path and RPC actor mismatch"))
		return
	}
	s.mu.Lock()
	h, ok := s.handles[uid]
	s.mu.Unlock()
	if !ok {
		fail(w, http.StatusNotFound, os.ErrNotExist)
		return
	}
	manifest, err := importRepository(r.Context(), h.WorkspacePath, s.cfg.RepositoryRoot, uid, meta.OperationID, r.Body, s.cfg.UDSUID, s.cfg.UDSGID)
	if err != nil {
		status := http.StatusBadRequest
		var tooLarge *http.MaxBytesError
		if errors.Is(err, ErrInsufficientStorage) {
			status = http.StatusInsufficientStorage
		} else if errors.Is(err, repoarchive.ErrTooLarge) || errors.As(err, &tooLarge) {
			status = http.StatusRequestEntityTooLarge
		}
		fail(w, status, err)
		return
	}
	write(w, http.StatusOK, repositoryResponse{Manifest: manifest})
}

func (s *Server) handleRepositoryDiff(w http.ResponseWriter, r *http.Request, uid string) {
	meta, ok := s.rpcMetaFromHeaders(w, r)
	if !ok {
		return
	}
	if meta.ActorUID != uid {
		fail(w, http.StatusBadRequest, errors.New("sandbox path and RPC actor mismatch"))
		return
	}
	s.mu.Lock()
	h, ok := s.handles[uid]
	s.mu.Unlock()
	if !ok {
		fail(w, http.StatusNotFound, os.ErrNotExist)
		return
	}
	patch, err := repositoryDiff(r.Context(), h.WorkspacePath, filepath.Join(s.cfg.RepositoryRoot, uid))
	if err != nil {
		fail(w, http.StatusInternalServerError, err)
		return
	}
	w.Header().Set("Content-Type", "application/vnd.git-patch")
	_, _ = w.Write(patch)
}

func (s *Server) rpcMetaFromHeaders(w http.ResponseWriter, r *http.Request) (RPCMeta, bool) {
	epoch, err := strconv.ParseUint(r.Header.Get(HeaderEpoch), 10, 64)
	if err != nil {
		fail(w, http.StatusBadRequest, errors.New("invalid RPC epoch"))
		return RPCMeta{}, false
	}
	deadline, err := strconv.ParseInt(r.Header.Get(HeaderDeadlineUnixNano), 10, 64)
	if err != nil {
		fail(w, http.StatusBadRequest, errors.New("invalid RPC deadline"))
		return RPCMeta{}, false
	}
	meta := RPCMeta{
		OperationID:       r.Header.Get(HeaderOperationID),
		ActorUID:          r.Header.Get(HeaderActorUID),
		Epoch:             epoch,
		WorkerIncarnation: r.Header.Get(HeaderWorkerIncarnation),
		DeadlineUnixNano:  deadline,
	}
	if _, err := core.ParseUUID(meta.ActorUID); err != nil {
		fail(w, http.StatusBadRequest, errors.New("invalid actor UID"))
		return RPCMeta{}, false
	}
	if !s.meta(w, r, meta) {
		return RPCMeta{}, false
	}
	return meta, true
}

func importRepository(ctx context.Context, workspace, repoRoot, uid, operationID string, archive io.Reader, ownerUID, ownerGID int) (repoarchive.Manifest, error) {
	if workspace == "" || repoRoot == "" {
		return repoarchive.Manifest{}, errors.New("repository paths are unavailable")
	}
	if _, err := core.ParseUUID(operationID); err != nil {
		return repoarchive.Manifest{}, errors.New("invalid repository upload operation ID")
	}
	if err := checkFreeSpace(workspace); err != nil {
		return repoarchive.Manifest{}, err
	}
	if err := checkFreeSpace(filepath.Dir(repoRoot)); err != nil {
		return repoarchive.Manifest{}, err
	}
	if err := os.MkdirAll(repoRoot, 0700); err != nil {
		return repoarchive.Manifest{}, err
	}
	stageName := ".repo-upload-" + operationID
	stagePath := filepath.Join(workspace, stageName)
	if err := os.MkdirAll(workspace, 0700); err != nil {
		return repoarchive.Manifest{}, err
	}
	manifest, err := repoarchive.Unpack(archive, stagePath)
	if err != nil {
		return manifest, err
	}
	defer os.RemoveAll(stagePath)
	if err := initializeGuestRepository(ctx, stagePath); err != nil {
		return manifest, err
	}
	if err := setRepositoryOwner(stagePath, ownerUID, ownerGID); err != nil {
		return manifest, err
	}
	privateStage, err := os.MkdirTemp(repoRoot, ".baseline-"+uid+"-")
	if err != nil {
		return manifest, err
	}
	defer os.RemoveAll(privateStage)
	baselineStage := filepath.Join(privateStage, "git")
	if err := createBaseline(ctx, stagePath, baselineStage); err != nil {
		return manifest, err
	}
	privateRoot, err := os.OpenRoot(repoRoot)
	if err != nil {
		return manifest, err
	}
	defer privateRoot.Close()
	backupBaseline := ".baseline-backup-" + uid + "-" + operationID
	if _, err := privateRoot.Lstat(uid); err == nil {
		if err := privateRoot.Rename(uid, backupBaseline); err != nil {
			return manifest, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return manifest, err
	}
	if err := privateRoot.Rename(filepath.Join(filepath.Base(privateStage), filepath.Base(baselineStage)), uid); err != nil {
		_ = privateRoot.Rename(backupBaseline, uid)
		return manifest, err
	}
	workspaceRoot, err := os.OpenRoot(workspace)
	if err != nil {
		_ = privateRoot.RemoveAll(uid)
		_ = privateRoot.Rename(backupBaseline, uid)
		return manifest, err
	}
	defer workspaceRoot.Close()
	if err := replaceDirContents(workspaceRoot, stageName, "repo", ".repo-backup-"+operationID, ownerUID, ownerGID); err != nil {
		_ = privateRoot.RemoveAll(uid)
		_ = privateRoot.Rename(backupBaseline, uid)
		return manifest, err
	}
	_ = privateRoot.RemoveAll(backupBaseline)
	return manifest, nil
}

// replaceDirContents swaps the children of dst with src while preserving dst's directory inode
// so an active gVisor sandbox holding dst as its working directory can still checkpoint cleanly.
func replaceDirContents(root *os.Root, src, dst, backup string, ownerUID, ownerGID int) error {
	if _, err := root.Lstat(dst); errors.Is(err, os.ErrNotExist) {
		if err := root.Mkdir(dst, 0755); err != nil {
			return err
		}
		if os.Geteuid() == 0 {
			_ = os.Chown(filepath.Join(root.Name(), dst), ownerUID, ownerGID)
		}
	} else if err != nil {
		return err
	}
	if err := root.Mkdir(backup, 0700); err != nil {
		return err
	}
	defer root.RemoveAll(backup)
	existing, err := os.ReadDir(filepath.Join(root.Name(), dst))
	if err != nil {
		return err
	}
	movedOld := make([]string, 0, len(existing))
	for _, entry := range existing {
		name := entry.Name()
		if err := root.Rename(filepath.Join(dst, name), filepath.Join(backup, name)); err != nil {
			for _, old := range movedOld {
				_ = root.Rename(filepath.Join(backup, old), filepath.Join(dst, old))
			}
			return err
		}
		movedOld = append(movedOld, name)
	}
	incoming, err := os.ReadDir(filepath.Join(root.Name(), src))
	if err != nil {
		for _, old := range movedOld {
			_ = root.Rename(filepath.Join(backup, old), filepath.Join(dst, old))
		}
		return err
	}
	movedNew := make([]string, 0, len(incoming))
	for _, entry := range incoming {
		name := entry.Name()
		if err := root.Rename(filepath.Join(src, name), filepath.Join(dst, name)); err != nil {
			for _, added := range movedNew {
				_ = root.RemoveAll(filepath.Join(dst, added))
			}
			for _, old := range movedOld {
				_ = root.Rename(filepath.Join(backup, old), filepath.Join(dst, old))
			}
			return err
		}
		movedNew = append(movedNew, name)
	}
	return nil
}

func setRepositoryOwner(root string, uid, gid int) error {
	if os.Geteuid() != 0 {
		return nil
	}
	return filepath.WalkDir(root, func(name string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if !info.IsDir() && !info.Mode().IsRegular() {
			return fmt.Errorf("unsupported repository file type at %q", name)
		}
		return os.Chown(name, uid, gid)
	})
}

func initializeGuestRepository(ctx context.Context, worktree string) error {
	commands := [][]string{
		{"init", "--quiet"},
		{"config", "user.name", "Aegis User"},
		{"config", "user.email", "aegis@localhost"},
		{"add", "-A", "--", "."},
		{"-c", "core.hooksPath=/dev/null", "commit", "--quiet", "--allow-empty", "-m", "uploaded baseline"},
	}
	for _, args := range commands {
		cmd := exec.CommandContext(ctx, "git", append([]string{"-C", worktree}, args...)...)
		cmd.Env = safeGitEnv(nil)
		if output, err := cmd.CombinedOutput(); err != nil {
			return fmt.Errorf("initialize guest repository: %w: %s", err, strings.TrimSpace(string(output)))
		}
	}
	return nil
}

func createBaseline(ctx context.Context, worktree, gitDir string) error {
	cmd := exec.CommandContext(ctx, "git", "init", "--bare", "--quiet", gitDir)
	cmd.Env = safeGitEnv(nil)
	if output, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("initialize repository baseline: %w: %s", err, strings.TrimSpace(string(output)))
	}
	if err := runGit(ctx, gitDir, worktree, nil, "-c", "core.hooksPath=/dev/null", "-c", "user.name=Aegis", "-c", "user.email=aegis@localhost", "add", "-A", "--", "."); err != nil {
		return err
	}
	return runGit(ctx, gitDir, worktree, nil, "-c", "core.hooksPath=/dev/null", "-c", "user.name=Aegis", "-c", "user.email=aegis@localhost", "commit", "--quiet", "--allow-empty", "-m", "uploaded baseline")
}

func repositoryDiff(ctx context.Context, workspace, gitDir string) ([]byte, error) {
	worktree := filepath.Join(workspace, "repo")
	index, err := os.CreateTemp(filepath.Dir(gitDir), ".index-*")
	if err != nil {
		return nil, err
	}
	indexPath := index.Name()
	if err := index.Close(); err != nil {
		os.Remove(indexPath)
		return nil, err
	}
	if err := os.Remove(indexPath); err != nil {
		return nil, err
	}
	defer os.Remove(indexPath)
	env := []string{"GIT_INDEX_FILE=" + indexPath}
	if err := runGit(ctx, gitDir, worktree, env, "read-tree", "HEAD"); err != nil {
		return nil, err
	}
	config := []string{"-c", "core.hooksPath=/dev/null", "-c", "diff.external=", "-c", "core.attributesFile=/dev/null"}
	if err := runGit(ctx, gitDir, worktree, env, append(config, "add", "-A", "--", ".")...); err != nil {
		return nil, err
	}
	return gitOutput(ctx, gitDir, worktree, env, append(config, "diff", "--cached", "--binary", "--full-index", "--no-ext-diff", "--no-textconv", "HEAD", "--")...)
}

func runGit(ctx context.Context, gitDir, worktree string, extraEnv []string, args ...string) error {
	_, err := gitOutput(ctx, gitDir, worktree, extraEnv, args...)
	return err
}

func gitOutput(ctx context.Context, gitDir, worktree string, extraEnv []string, args ...string) ([]byte, error) {
	all := []string{"--git-dir=" + gitDir, "--work-tree=" + worktree}
	all = append(all, args...)
	cmd := exec.CommandContext(ctx, "git", all...)
	cmd.Env = safeGitEnv(extraEnv)
	var stdout repositoryBuffer
	stdout.limit = 64 << 20
	var stderr strings.Builder
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("git repository operation: %w: %s", err, strings.TrimSpace(stderr.String()))
	}
	if stdout.truncated {
		return nil, errors.New("repository diff exceeds 64 MiB")
	}
	return stdout.Bytes(), nil
}

func safeGitEnv(extra []string) []string {
	env := make([]string, 0, len(os.Environ())+len(extra)+3)
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		if !strings.HasPrefix(key, "GIT_") {
			env = append(env, entry)
		}
	}
	env = append(env, "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=/dev/null", "GIT_TERMINAL_PROMPT=0")
	return append(env, extra...)
}

type repositoryBuffer struct {
	bytes.Buffer
	limit     int
	truncated bool
}

func (b *repositoryBuffer) Write(data []byte) (int, error) {
	n := len(data)
	if remaining := b.limit - b.Len(); remaining > 0 {
		kept := min(remaining, len(data))
		_, _ = b.Buffer.Write(data[:kept])
		b.truncated = kept < len(data)
	} else if n > 0 {
		b.truncated = true
	}
	return n, nil
}
