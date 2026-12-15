//go:build !linux

package egress

import (
	"net"
	"os"
	"path/filepath"
)

func ListenSandboxUDS(socketPath string, expectedUID uint32) (net.Listener, error) {
	if err := os.MkdirAll(filepath.Dir(socketPath), 0700); err != nil {
		return nil, err
	}
	return net.Listen("unix", socketPath)
}
