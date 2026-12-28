package etcdboot

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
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

func TestOnlyAMemberWithoutDataInAClusterWithoutADatabaseMayHaveToCopy(t *testing.T) {
	cfg := testkit.BootstrapTestConfig()
	cfg.EtcdHosts, cfg.HostEtcdClientPort = "10.0.0.1:2379,10.0.0.2:2379", 2379
	for _, c := range []struct {
		name       string
		initialize string
		hasData    bool
		want       bool
	}{
		{"empty, no database yet", "", false, true},
		{"empty, the cluster has one", testkit.TestSystemID, false, false},
		{"with data", "", true, false},
	} {
		dir := t.TempDir()
		testkit.WriteFakeEtcdctl(t, dir, "#!/bin/sh\necho '"+c.initialize+"'\n")
		t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
		if got := mayHaveToCopy(cfg, c.hasData); got != c.want {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
}

func TestAMemberThatNeedsNoSourceAsksForItOnce(t *testing.T) {
	var asked atomic.Int32
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		asked.Add(1)
		_, _ = w.Write([]byte(`{"status":"success","data":[]}`))
	}))
	defer api.Close()
	cfg := testkit.BootstrapTestConfig()
	cfg.FluxAPIURL = api.URL
	if ips, err := moveSourceMembers(cfg, "source", false); err != nil || len(ips) != 0 || asked.Load() != 1 {
		t.Fatalf("%v %v after %d requests, want none after one", ips, err, asked.Load())
	}
}
