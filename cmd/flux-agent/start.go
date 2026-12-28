package main

import (
	"os"
	"syscall"

	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdboot"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
)

// runStart is the container's first program: it runs init and becomes the
// supervisor. The kernel gives process 1 only the signals it handles. This
// program ends on SIGTERM, where a shell that waits for init would leave a
// container told to stop to be killed.
func runStart() {
	env := os.Environ()
	self, err := os.Executable()
	if err != nil {
		pkglog.Fatalf("find this program: %v", err)
	}
	etcdboot.RunInit(nil)
	pkglog.Fatalf("supervise: %v", syscall.Exec(self, []string{self, "supervise"}, env))
}
