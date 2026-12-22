package main

import (
	"errors"
	"net"
	"os"
	"os/user"
	"path/filepath"
	"strconv"
	"syscall"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/fence"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
)

// fenceSocket is where Patroni's fence watchdog driver reaches the fence.
const fenceSocket = "/run/flux-fence/fence.sock"

// runFence serves the fence: PostgreSQL in this container is stopped when
// Patroni, while it holds the fence armed, stops renewing its deadline.
func runFence() {
	l, err := listenOwnerOnly(fenceSocket, "postgres")
	if err != nil {
		pkglog.Fatalf("fence: %v", err)
	}
	stop := func() (int, error) {
		return fence.StopPostgres(func() ([]fence.Process, error) { return fence.ListProcesses("/proc") },
			func(pid int, sig syscall.Signal) error { return syscall.Kill(pid, sig) },
			func() { time.Sleep(20 * time.Millisecond) })
	}
	pkglog.Infof("fence: listening on %s", fenceSocket)
	f := fence.New(stop)
	go f.WatchPauses(nil)
	if err := f.Serve(l); err != nil {
		pkglog.Fatalf("fence: %v", err)
	}
}

// listenOwnerOnly listens on a Unix socket at path that only owner can reach:
// its directory and the socket belong to owner with mode 0700 and 0600.
func listenOwnerOnly(path, owner string) (net.Listener, error) {
	u, err := user.Lookup(owner)
	if err != nil {
		return nil, err
	}
	uid, _ := strconv.Atoi(u.Uid)
	gid, _ := strconv.Atoi(u.Gid)
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		return nil, err
	}
	if err := os.Chown(dir, uid, gid); err != nil {
		return nil, err
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	l, err := net.Listen("unix", path)
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(path, 0o600); err == nil {
		err = os.Chown(path, uid, gid)
	}
	if err != nil {
		l.Close()
		return nil, err
	}
	return l, nil
}
