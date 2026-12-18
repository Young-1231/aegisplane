package repoarchive

import (
	"archive/tar"
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestPackUsesCurrentTrackedAndUnignoredFiles(t *testing.T) {
	repo := t.TempDir()
	gitTest(t, repo, "init", "-q")
	for name, content := range map[string]string{"tracked.txt": "tracked", "line\nbreak.txt": "newline", ".env": "secret", "large.bin": strings.Repeat("x", maxFileSize+1)} {
		if err := os.WriteFile(filepath.Join(repo, name), []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(repo, ".gitignore"), []byte("ignored.txt\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, "ignored.txt"), []byte("ignored"), 0600); err != nil {
		t.Fatal(err)
	}
	gitTest(t, repo, "add", "tracked.txt", "line\nbreak.txt", ".env", "large.bin", ".gitignore")
	archive, skipped, err := Pack(repo)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(strings.Join(skipped, "\n"), ".env") || !strings.Contains(strings.Join(skipped, "\n"), "large.bin") {
		t.Fatalf("missing skip entries: %v", skipped)
	}
	destination := filepath.Join(t.TempDir(), "repo")
	manifest, err := Unpack(bytes.NewReader(archive), destination)
	if err != nil {
		t.Fatal(err)
	}
	if len(manifest.Files) != 3 {
		t.Fatalf("manifest entries = %d, want two tracked files and .gitignore", len(manifest.Files))
	}
	if _, err := os.Stat(filepath.Join(destination, "line\nbreak.txt")); err != nil {
		t.Fatalf("newline filename was not preserved: %v", err)
	}
	if _, err := os.Stat(filepath.Join(destination, "ignored.txt")); err == nil {
		t.Fatal("ignored file unexpectedly packed")
	}
}

func TestUnpackRejectsUnsafeEntriesAndPreservesDestination(t *testing.T) {
	for _, tc := range []struct {
		name string
		kind byte
		path string
	}{
		{name: "traversal", kind: tar.TypeReg, path: "../outside"},
		{name: "absolute", kind: tar.TypeReg, path: "/outside"},
		{name: "symlink", kind: tar.TypeSymlink, path: "link"},
		{name: "hardlink", kind: tar.TypeLink, path: "link"},
		{name: "device", kind: tar.TypeChar, path: "device"},
		{name: "duplicate", kind: tar.TypeReg, path: "same"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			destination := filepath.Join(t.TempDir(), "repo")
			if err := os.Mkdir(destination, 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(destination, "keep"), []byte("old"), 0600); err != nil {
				t.Fatal(err)
			}
			archive := tarBytes(t, tc.kind, tc.path, tc.name == "duplicate")
			if _, err := Unpack(bytes.NewReader(archive), destination); err == nil {
				t.Fatal("unsafe archive accepted")
			}
			if data, err := os.ReadFile(filepath.Join(destination, "keep")); err != nil || string(data) != "old" {
				t.Fatalf("destination changed after failed import: %q, %v", data, err)
			}
		})
	}
}

func TestUnpackRejectsOversizeAndLeavesNoStaging(t *testing.T) {
	destination := filepath.Join(t.TempDir(), "repo")
	archive := tarBytes(t, tar.TypeReg, "large", false)
	if _, err := Unpack(bytes.NewReader(archive), destination); err == nil {
		t.Fatal("oversize archive accepted")
	}
	entries, err := os.ReadDir(filepath.Dir(destination))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("failed import left staging entries: %v", entries)
	}
}

func tarBytes(t *testing.T, kind byte, name string, duplicate bool) []byte {
	t.Helper()
	var out bytes.Buffer
	w := tar.NewWriter(&out)
	count := 1
	if duplicate {
		count = 2
	}
	for i := 0; i < count; i++ {
		size := int64(0)
		if name == "large" {
			size = maxFileSize + 1
		}
		h := &tar.Header{Name: name, Typeflag: kind, Mode: 0600, Size: size}
		if err := w.WriteHeader(h); err != nil {
			t.Fatal(err)
		}
		if size > 0 {
			if _, err := w.Write(make([]byte, size)); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return out.Bytes()
}

func gitTest(t *testing.T, dir string, args ...string) {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git %v: %v: %s", args, err, output)
	}
}
