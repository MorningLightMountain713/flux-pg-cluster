package etcdboot

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/testkit"
)

func TestOnlyAnEmptyCandidateFormsAMovingCluster(t *testing.T) {
	ok := func() (mount, etcd string) { return t.TempDir(), t.TempDir() }
	cfg := testkit.BootstrapTestConfig()
	cfg.MoveFrom, cfg.MoveFromPorts = "source", "1,2,3"
	cfg.HostProxyPort = 5433
	cfg.ExpectedSystemID = testkit.TestSystemID // the source's: a move may pin it
	mount, etcd := ok()
	if reason := moveBootstrapBlocked(cfg, mount, etcd); reason != "" {
		t.Fatalf("an empty candidate was blocked: %s", reason)
	}

	mount, etcd = ok()
	_ = os.WriteFile(filepath.Join(mount, "PG_VERSION"), []byte("15\n"), 0o600)
	if moveBootstrapBlocked(cfg, mount, etcd) == "" {
		t.Error("a volume holding data formed a moving cluster")
	}

	mount, etcd = ok()
	_ = os.MkdirAll(filepath.Join(etcd, "member", "snap"), 0o700)
	_ = os.WriteFile(filepath.Join(etcd, "member", "snap", "db"), []byte("x"), 0o600)
	if moveBootstrapBlocked(cfg, mount, etcd) == "" {
		t.Error("a member with etcd state formed a moving cluster")
	}

	mount, etcd = ok()
	other := *cfg
	other.MemberName, other.MemberAddress = "node-10-0-0-2", "10.0.0.2"
	if moveBootstrapBlocked(&other, mount, etcd) == "" {
		t.Error("a member that is not the candidate formed a moving cluster")
	}

	nopass := *cfg
	nopass.PostgresReplicationPassword = ""
	if moveBootstrapBlocked(&nopass, mount, etcd) == "" {
		t.Error("a member that cannot probe its peers formed a moving cluster")
	}
}
