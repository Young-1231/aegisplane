//go:build !linux

package worker

import (
	"context"
	"os"
	"os/exec"
	"time"

	"aegisplane/internal/core"
)

func setEgressProcAttr(*exec.Cmd) {}

type DriverConfig struct {
	RunscBin, BtrfsRoot, CheckpointRoot, CgroupSlice, RuntimeFingerprint string
	CheckpointFlags                                                      []string
	RootfsPath                                                           string
	UDSUID, UDSGID                                                       int
	DrainTimeout                                                         time.Duration
}

type RunscDriver struct{ cfg DriverConfig }

var _ core.SandboxDriver = (*RunscDriver)(nil)

func NewRunscDriver(cfg DriverConfig) (*RunscDriver, error) { return nil, core.ErrNotSupported }

func CreateSubvolume(_ context.Context, path string) error { return os.MkdirAll(path, 0700) }
func DeleteSubvolume(context.Context, string) error        { return core.ErrNotSupported }
func SafeDeleteLocal(context.Context, string, string, string, string) error {
	return core.ErrNotSupported
}

func (d *RunscDriver) Start(context.Context, core.SandboxSpec) (core.SandboxHandle, error) {
	return core.SandboxHandle{}, core.ErrNotSupported
}
func (d *RunscDriver) Suspend(context.Context, core.SandboxHandle, core.CheckpointDir) (core.Snapshot, error) {
	return core.Snapshot{}, core.ErrNotSupported
}
func (d *RunscDriver) Restore(context.Context, core.Snapshot, core.SandboxSpec) (core.SandboxHandle, error) {
	return core.SandboxHandle{}, core.ErrNotSupported
}
func (d *RunscDriver) Fork(context.Context, core.Snapshot, []core.SandboxSpec) ([]core.SandboxHandle, error) {
	return nil, core.ErrNotSupported
}
func (d *RunscDriver) Destroy(context.Context, core.SandboxHandle) error { return core.ErrNotSupported }
func (d *RunscDriver) Exec(context.Context, core.SandboxHandle, core.ExecRequest) (core.ExecResult, error) {
	return core.ExecResult{}, core.ErrNotSupported
}
func (d *RunscDriver) List(context.Context) ([]ObservedSandbox, error) {
	return nil, core.ErrNotSupported
}
func (d *RunscDriver) Resume(context.Context, string) error { return core.ErrNotSupported }
