package worker

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"aegisplane/internal/repoarchive"
)

func TestRepositoryDiffUsesProtectedUploadedBaseline(t *testing.T) {
	source := t.TempDir()
	gitRepoTest(t, source, "init", "-q")
	for name, data := range map[string][]byte{"modified.txt": []byte("before\n"), "deleted.txt": []byte("remove\n"), "binary.bin": {0, 1, 2}, "run.sh": []byte("#!/bin/sh\necho before\n")} {
		if err := os.WriteFile(filepath.Join(source, name), data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Chmod(filepath.Join(source, "run.sh"), 0755); err != nil {
		t.Fatal(err)
	}
	gitRepoTest(t, source, "add", ".")
	archive, _, err := repoarchive.Pack(source)
	if err != nil {
		t.Fatal(err)
	}
	workspace, private := t.TempDir(), t.TempDir()
	if _, err := importRepository(context.Background(), workspace, private, "actor", "d717b68d-42db-4d15-83fd-96edbb038a5b", bytes.NewReader(archive), 1000, 1000); err != nil {
		t.Fatal(err)
	}
	repo := filepath.Join(workspace, "repo")
	if err := os.WriteFile(filepath.Join(repo, "modified.txt"), []byte("after\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(repo, "deleted.txt")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, "new.txt"), []byte("new\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, "binary.bin"), []byte{0, 1, 3, 0xff}, 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Join(repo, "run.sh"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, ".git", "HEAD"), []byte("tampered"), 0600); err != nil {
		t.Fatal(err)
	}
	patch, err := repositoryDiff(context.Background(), workspace, filepath.Join(private, "actor"))
	if err != nil {
		t.Fatal(err)
	}
	text := string(patch)
	for _, want := range []string{"modified.txt", "deleted.txt", "new.txt", "binary.bin", "100755", "100644", "GIT binary patch"} {
		if !strings.Contains(text, want) {
			t.Errorf("diff missing %q", want)
		}
	}
	if strings.Contains(text, "tampered") {
		t.Fatal("guest .git data affected protected baseline diff")
	}
}

func gitRepoTest(t *testing.T, dir string, args ...string) {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git %v: %v: %s", args, err, output)
	}
}
