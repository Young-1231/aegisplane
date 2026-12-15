//go:build linux

package egress

import (
	"errors"
	"net"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

type peerCredListener struct {
	*net.UnixListener
	expectedUID uint32
}

func ListenSandboxUDS(socketPath string, expectedUID uint32) (net.Listener, error) {
	dir := filepath.Dir(socketPath)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	if os.Geteuid() == 0 {
		if err := os.Chown(dir, int(expectedUID), int(expectedUID)); err != nil {
			return nil, err
		}
	}
	addr := &net.UnixAddr{Name: socketPath, Net: "unix"}
	listener, err := net.ListenUnix("unix", addr)
	if errors.Is(err, unix.EADDRINUSE) {
		info, statErr := os.Lstat(socketPath)
		if statErr != nil {
			return nil, statErr
		}
		if info.Mode()&os.ModeSocket == 0 {
			return nil, err
		}
		conn, dialErr := net.DialUnix("unix", nil, addr)
		if dialErr == nil {
			conn.Close()
			return nil, err
		}
		if !errors.Is(dialErr, unix.ECONNREFUSED) {
			return nil, dialErr
		}
		if err := os.Remove(socketPath); err != nil {
			return nil, err
		}
		listener, err = net.ListenUnix("unix", addr)
	}
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(socketPath, 0600); err != nil {
		listener.Close()
		return nil, err
	}
	if os.Geteuid() == 0 {
		if err := os.Chown(socketPath, int(expectedUID), int(expectedUID)); err != nil {
			listener.Close()
			return nil, err
		}
	}
	return &peerCredListener{listener, expectedUID}, nil
}

func (l *peerCredListener) Accept() (net.Conn, error) {
	for {
		conn, err := l.AcceptUnix()
		if err != nil {
			return nil, err
		}
		raw, err := conn.SyscallConn()
		if err != nil {
			conn.Close()
			return nil, err
		}
		var cred *unix.Ucred
		var sockErr error
		err = raw.Control(func(fd uintptr) { cred, sockErr = unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED) })
		if err != nil || sockErr != nil {
			conn.Close()
			return nil, errors.Join(err, sockErr)
		}
		if cred.Uid == l.expectedUID {
			return conn, nil
		}
		conn.Close()
	}
}
