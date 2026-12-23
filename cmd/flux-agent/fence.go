package main

import (
	"syscall"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/fence"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
	"github.com/RunOnFlux/flux-pg-cluster/internal/proc"
)

// runFence serves the fence: PostgreSQL in this container is stopped when
// Patroni, while it holds the fence armed, stops renewing its deadline.
func runFence() {
	l, err := proc.ListenOwnerOnly(paths.FenceSocket, "postgres")
	if err != nil {
		pkglog.Fatalf("fence: %v", err)
	}
	stop := func() (int, error) {
		return fence.StopPostgres(func() ([]fence.Process, error) { return fence.ListProcesses("/proc") },
			func(pid int, sig syscall.Signal) error { return syscall.Kill(pid, sig) },
			func() { time.Sleep(20 * time.Millisecond) })
	}
	pkglog.Infof("fence: listening on %s", paths.FenceSocket)
	f := fence.New(stop)
	go f.WatchPauses(nil)
	if err := f.Serve(l); err != nil {
		pkglog.Fatalf("fence: %v", err)
	}
}
