package etcdboot

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/testkit"
)

// etcdMountTable gives this test's member a mount for etcd's directory, or none.
func etcdMountTable(t *testing.T, mounted bool) {
	t.Helper()
	table := "1 0 0:1 / / rw - overlay overlay rw\n"
	if mounted {
		table += "2 1 8:2 /v /var/lib/etcd rw - ext4 /dev/sda2 rw\n"
	}
	path := filepath.Join(t.TempDir(), "mountinfo")
	if err := os.WriteFile(path, []byte(table), 0o600); err != nil {
		t.Fatal(err)
	}
	before := mountTable
	mountTable = path
	t.Cleanup(func() { mountTable = before })
}

func TestNoClusterIsCreatedWithoutAMountForEtcd(t *testing.T) {
	cfg := testkit.BootstrapTestConfig()
	testkit.SpecAPI(t, cfg, true)
	token := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(token, []byte(strings.Repeat("x", 32)), 0o600); err != nil {
		t.Fatal(err)
	}
	mount := t.TempDir()
	create := func() error { return createCluster(cfg, mount, filepath.Join(mount, "pg18"), cfg.AppName, token) }

	etcdMountTable(t, false)
	if err := create(); !errors.Is(err, errEtcdNotMounted) {
		t.Fatalf("without a mount: %v", err)
	}
	mountTable = filepath.Join(t.TempDir(), "none")
	if err := create(); err == nil || !strings.Contains(err.Error(), "cannot tell") {
		t.Fatalf("with a mount table that cannot be read: %v", err)
	}
	if _, err := os.Stat(token + ".consumed"); err == nil {
		t.Fatal("token consumed by a refused creation")
	}
	etcdMountTable(t, true)
	if err := checkEtcdMount(); err != nil {
		t.Fatalf("with a mount: %v", err)
	}
}
