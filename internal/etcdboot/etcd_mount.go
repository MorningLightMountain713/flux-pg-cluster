package etcdboot

import (
	"errors"
	"fmt"
	"os"

	"github.com/RunOnFlux/flux-pg-cluster/internal/files"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
)

// Without a mount for its directory, a member loses etcd's state with every
// container, and each update of the app gives it a new one. No new cluster is
// created like that; a member of an existing one starts and says so.

var errEtcdNotMounted = errors.New("etcd's directory " + paths.EtcdData + " is not a mount: this member loses etcd's state at every update; " +
	"add |ml:etcd:" + paths.EtcdData + " to the component's containerData")

// mountTable is where the kernel lists this container's mounts, a variable so
// that tests name another.
var mountTable = "/proc/self/mountinfo"

// checkEtcdMount is nil when etcd's directory outlasts the container.
func checkEtcdMount() error {
	table, err := os.ReadFile(mountTable)
	if err != nil {
		return fmt.Errorf("cannot tell whether etcd's directory is a mount: %w", err)
	}
	kept, err := files.KeptOutsideContainer(string(table), paths.EtcdData)
	if err != nil {
		return fmt.Errorf("cannot tell whether etcd's directory is a mount: %w", err)
	}
	if !kept {
		return errEtcdNotMounted
	}
	return nil
}

// warnOfEtcdMount tells the owner at a start. Whether this member joins an
// existing cluster is not known yet.
func warnOfEtcdMount() {
	if err := checkEtcdMount(); err != nil {
		pkglog.Warnf("%v. An existing cluster runs on; a new one is not created", err)
	}
}
