//go:build linux

package worker

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"aegisplane/internal/core"
)

func TestWorkspaceMountRemainsStableAcrossRepoImport(t *testing.T) {
	workspace := t.TempDir()
	if err := os.Mkdir(filepath.Join(workspace, "repo"), 0755); err != nil {
		t.Fatal(err)
	}
	bundle := t.TempDir()
	driver := &RunscDriver{cfg: DriverConfig{RootfsPath: "/rootfs", UDSUID: 1000, UDSGID: 1000}}
	spec := core.SandboxSpec{WorkspacePath: workspace, UDSPath: filepath.Join(t.TempDir(), "egress.sock")}
	if err := driver.writeConfig(bundle, "actor", spec); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(bundle, "config.json"))
	if err != nil {
		t.Fatal(err)
	}
	var config struct {
		Process struct {
			Cwd string `json:"cwd"`
		} `json:"process"`
		Mounts []struct {
			Destination string `json:"destination"`
			Source      string `json:"source"`
		} `json:"mounts"`
	}
	if err := json.Unmarshal(data, &config); err != nil {
		t.Fatal(err)
	}
	if config.Process.Cwd != "/workspace/repo" {
		t.Fatalf("guest cwd = %q", config.Process.Cwd)
	}
	for _, mount := range config.Mounts {
		if mount.Destination == "/workspace" {
			if mount.Source != workspace {
				t.Fatalf("workspace mount source = %q, want stable parent %q", mount.Source, workspace)
			}
			return
		}
	}
	t.Fatal("workspace mount missing")
}
