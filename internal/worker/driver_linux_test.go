//go:build linux

package worker

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"aegisplane/internal/core"
)

func TestExecGuestExit124AndTimeout(t *testing.T) {
	// Stand in for runsc exec while exercising the real process spec and wrapper.
	bin := filepath.Join(t.TempDir(), "runsc")
	script := "#!/usr/bin/env python3\nimport json,os,sys\np=json.load(open(sys.argv[sys.argv.index('--process')+1]))\nos.execvp(p['args'][0],p['args'])\n"
	if err := os.WriteFile(bin, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	d := &RunscDriver{cfg: DriverConfig{RunscBin: bin}}
	for _, test := range []struct {
		name, program string
		timedOut      bool
	}{
		{"exit124", "import sys; sys.exit(124)", false},
		{"timeout", "import sys,time; sys.stderr.write('x'*10000); sys.stderr.flush(); time.sleep(30)", true},
	} {
		t.Run(test.name, func(t *testing.T) {
			result, err := d.Exec(context.Background(), core.SandboxHandle{}, core.ExecRequest{Argv: []string{"python3", "-c", test.program}, Workdir: "/tmp", TimeoutMs: 500, MaxOutput: 128})
			if err != nil || result.ExitCode != 124 || result.TimedOut != test.timedOut || strings.Contains(string(result.Stderr), "AEGIS_TIMEOUT_") {
				t.Fatalf("result=%+v err=%v", result, err)
			}
		})
	}
}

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
