//go:build linux

package worker

import (
	"fmt"
	"syscall"
)

const minimumFreeBytes = 2 << 30

func checkFreeSpace(path string) error {
	var stat syscall.Statfs_t
	if err := syscall.Statfs(path, &stat); err != nil {
		return err
	}
	free := uint64(stat.Bavail) * uint64(stat.Bsize)
	if free < minimumFreeBytes {
		return fmt.Errorf("%w at %s (%d bytes available)", ErrInsufficientStorage, path, free)
	}
	return nil
}
