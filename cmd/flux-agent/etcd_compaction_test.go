package main

import (
	"bytes"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
)

// etcdBinaries finds etcd and etcdctl on PATH. Without them the test is
// skipped, unless REQUIRE_ETCD is set (as in CI), where it fails.
func etcdBinaries(t *testing.T) (etcd, etcdctl string) {
	t.Helper()
	etcd, err1 := exec.LookPath("etcd")
	etcdctl, err2 := exec.LookPath("etcdctl")
	if err1 != nil || err2 != nil {
		if os.Getenv("REQUIRE_ETCD") != "" {
			t.Fatalf("etcd and etcdctl must be on PATH: %v %v", err1, err2)
		}
		t.Skip("etcd and etcdctl are not on PATH")
	}
	return etcd, etcdctl
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

// startEtcd runs etcd with the arguments the agent builds for a
// single-member control plane, and returns its client endpoint.
func startEtcd(t *testing.T, etcd string, retention string) string {
	t.Helper()
	client, peer := freePort(t), freePort(t)
	cfg := &config.Config{
		MyName:                      "node-test",
		MyIP:                        "127.0.0.1",
		EtcdClientPort:              client,
		HostEtcdClientPort:          client,
		EtcdPeerPort:                peer,
		HostEtcdPeerPort:            peer,
		EtcdInitialCluster:          fmt.Sprintf("node-test=http://127.0.0.1:%d", peer),
		EtcdAutoCompactionRetention: retention,
	}
	args := buildEtcdArgs(cfg, t.TempDir(), "compaction-test", "new", false, nil)
	cmd := exec.Command(etcd, args...)
	var logs bytes.Buffer
	cmd.Stdout, cmd.Stderr = &logs, &logs
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		if t.Failed() {
			t.Logf("etcd output:\n%s", logs.String())
		}
	})
	return fmt.Sprintf("http://127.0.0.1:%d", client)
}

func etcdctlRun(etcdctl, endpoint string, args ...string) (string, error) {
	cmd := exec.Command(etcdctl, append([]string{"--endpoints=" + endpoint, "--dial-timeout=2s"}, args...)...)
	cmd.Env = append(os.Environ(), "ETCDCTL_API=3")
	out, err := cmd.CombinedOutput()
	return strings.TrimSpace(string(out)), err
}

// The history Patroni's rewrites leave behind is removed: a revision older than
// the retention window can no longer be read.
func TestEtcdCompactsRewrittenKeyHistory(t *testing.T) {
	etcd, etcdctl := etcdBinaries(t)
	endpoint := startEtcd(t, etcd, "2s")

	deadline := time.Now().Add(20 * time.Second)
	for {
		if _, err := etcdctlRun(etcdctl, endpoint, "put", "/patroni/test/leader", "seed"); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("etcd did not accept writes")
		}
		time.Sleep(200 * time.Millisecond)
	}
	for i := 0; i < 50; i++ {
		if out, err := etcdctlRun(etcdctl, endpoint, "put", "/patroni/test/leader", fmt.Sprintf("v%d", i)); err != nil {
			t.Fatalf("put: %v: %s", err, out)
		}
	}
	// Revision 2 is the first write; the latest value stays readable throughout.
	deadline = time.Now().Add(30 * time.Second)
	for {
		// Writes keep the revision moving so each compaction pass has history to remove.
		if out, err := etcdctlRun(etcdctl, endpoint, "put", "/patroni/test/leader", "latest"); err != nil {
			t.Fatalf("put: %v: %s", err, out)
		}
		out, err := etcdctlRun(etcdctl, endpoint, "get", "/patroni/test/leader", "--rev=2")
		if err != nil && strings.Contains(out, "required revision has been compacted") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("revision 2 is still readable after 30s: err=%v out=%q", err, out)
		}
		time.Sleep(500 * time.Millisecond)
	}
	out, err := etcdctlRun(etcdctl, endpoint, "get", "/patroni/test/leader", "--print-value-only")
	if err != nil || out != "latest" {
		t.Fatalf("current value after compaction: err=%v out=%q", err, out)
	}
}

func TestEtcdCompactionRetentionFallsBackToDefault(t *testing.T) {
	for _, bad := range []string{"", "0s", "-1h", "1", "soon"} {
		got := etcdCompactionArgs(bad)
		want := "--auto-compaction-retention=" + config.DefaultEtcdAutoCompactionRetention
		if len(got) != 2 || got[1] != want {
			t.Errorf("etcdCompactionArgs(%q) = %v, want %s", bad, got, want)
		}
	}
	if got := etcdCompactionArgs("10m"); got[1] != "--auto-compaction-retention=10m" {
		t.Errorf("etcdCompactionArgs(10m) = %v", got)
	}
}
