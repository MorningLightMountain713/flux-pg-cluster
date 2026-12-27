package etcdmgr

import (
	"context"
	"fmt"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// RestoreAlone writes, in into, the data of a new cluster of one member that
// holds the keys in dataDir. No etcd may be running on dataDir, which stays as
// it is. This is etcd's own way back from a lost quorum: the new cluster has an
// identity of its own, so nothing of the old one can join it, and it does not
// matter whether the member voted.
func RestoreAlone(ctx context.Context, dataDir, into, name, peerURL, token string) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	out, err := exec.CommandContext(ctx, "etcdutl", "snapshot", "restore", filepath.Join(dataDir, "member", "snap", "db"),
		"--skip-hash-check", // a database that is not a saved snapshot carries no hash
		"--data-dir="+into, "--name="+name, "--initial-cluster="+name+"="+peerURL,
		"--initial-advertise-peer-urls="+peerURL, "--initial-cluster-token="+token).CombinedOutput()
	if err != nil {
		return fmt.Errorf("etcdutl snapshot restore: %w (%s)", err, strings.TrimSpace(string(out)))
	}
	return nil
}
