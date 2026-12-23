package etcdboot

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"net"
	"os"
	"os/exec"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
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
	return freePorts(t, 1)[0]
}

// freePorts returns n distinct ports free on every address, as etcd's peer
// listener binds. They come from below every system's ephemeral range (macOS
// 49152+, Linux 32768+): a port from that range can be handed to an outgoing
// connection between this check and etcd's bind. Every listener stays open
// until all are chosen.
func freePorts(t *testing.T, n int) []int {
	t.Helper()
	ports := make([]int, 0, n)
	for tries := 0; len(ports) < n && tries < 1000; tries++ {
		port := 20000 + rand.Intn(10000)
		if containsInt(ports, port) {
			continue
		}
		l, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
		if err != nil {
			continue
		}
		defer l.Close()
		ports = append(ports, port)
	}
	if len(ports) < n {
		t.Fatalf("no %d free ports in 20000-29999", n)
	}
	return ports
}

func containsInt(xs []int, x int) bool {
	for _, v := range xs {
		if v == x {
			return true
		}
	}
	return false
}

// startEtcd runs etcd with the arguments the agent builds for a
// single-member control plane, and returns its client endpoint.
func startEtcd(t *testing.T, etcd string, retention string) string {
	t.Helper()
	ports := freePorts(t, 2)
	client, peer := ports[0], ports[1]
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
	endpoint := fmt.Sprintf("http://127.0.0.1:%d", client)
	// Every caller starts with etcd serving: wait for its health, not a guess.
	etcdctl, _ := exec.LookPath("etcdctl")
	deadline := time.Now().Add(30 * time.Second)
	for {
		if _, err := etcdctlRun(etcdctl, endpoint, "endpoint", "health"); err == nil {
			return endpoint
		}
		if time.Now().After(deadline) {
			t.Fatalf("etcd at %s did not become healthy within 30 s", endpoint)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func etcdctlRun(etcdctl, endpoint string, args ...string) (string, error) {
	cmd := exec.Command(etcdctl, append([]string{"--endpoints=" + endpoint, "--dial-timeout=2s"}, args...)...)
	cmd.Env = os.Environ()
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

func TestEtcdEnvironDropsSettingsTheAgentPassesAsFlags(t *testing.T) {
	env := etcdEnviron(
		[]string{"PATH=/bin", "ETCD_AUTO_COMPACTION_RETENTION=1m", "ETCD_QUOTA_BACKEND_BYTES=67108864", "ETCD_DATA_DIR=/x"},
		[]string{"--auto-compaction-retention=1m", "--data-dir=/var/lib/etcd", "--client-cert-auth"},
	)
	want := []string{"PATH=/bin", "ETCD_QUOTA_BACKEND_BYTES=67108864"}
	if strings.Join(env, " ") != strings.Join(want, " ") {
		t.Fatalf("got %v, want %v", env, want)
	}
}

// etcd refuses to start when a setting arrives both as a flag and in the
// environment; with the agent's environment it starts.
func TestEtcdStartsWithAFlagAlsoSetInTheSpec(t *testing.T) {
	etcd, _ := etcdBinaries(t)
	args := []string{"--data-dir=" + t.TempDir(), "--auto-compaction-mode=periodic", "--auto-compaction-retention=1h",
		fmt.Sprintf("--listen-client-urls=http://127.0.0.1:%d", freePort(t)), fmt.Sprintf("--advertise-client-urls=http://127.0.0.1:%d", freePort(t)),
		fmt.Sprintf("--listen-peer-urls=http://127.0.0.1:%d", freePort(t))}
	spec := append(os.Environ(), "ETCD_AUTO_COMPACTION_RETENTION=1m")
	run := func(env []string) string {
		cmd := exec.Command(etcd, args...)
		cmd.Env = env
		var out bytes.Buffer
		cmd.Stdout, cmd.Stderr = &out, &out
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{})
		go func() { _ = cmd.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			_ = cmd.Process.Kill()
			<-done
		}
		return out.String()
	}
	if out := run(spec); !strings.Contains(out, "conflicting environment variable") {
		t.Fatalf("etcd should refuse the raw environment; got %s", out)
	}
	if out := run(etcdEnviron(spec, args)); strings.Contains(out, "conflicting environment variable") {
		t.Fatalf("etcd refused the agent's environment: %s", out)
	}
}

func TestEtcdTimersFallBackToDefaultsWhereEtcdWouldRefuseThem(t *testing.T) {
	def := []string{
		fmt.Sprintf("--heartbeat-interval=%d", config.DefaultEtcdHeartbeatIntervalMS),
		fmt.Sprintf("--election-timeout=%d", config.DefaultEtcdElectionTimeoutMS),
	}
	for _, bad := range [][2]int{{0, 1000}, {100, 400}, {1000, 60000}, {-5, 2000}} {
		if got := etcdTimerArgs(bad[0], bad[1]); !reflect.DeepEqual(got, def) {
			t.Errorf("etcdTimerArgs(%v) = %v, want %v", bad, got, def)
		}
	}
	if got := etcdTimerArgs(300, 3000); !reflect.DeepEqual(got, []string{"--heartbeat-interval=300", "--election-timeout=3000"}) {
		t.Errorf("etcdTimerArgs(300, 3000) = %v", got)
	}
}

func TestTheLeaderKeysHistoryIsReplayedFromTheCompactionPoint(t *testing.T) {
	etcd, _ := etcdBinaries(t)
	endpoint := startEtcd(t, etcd, "1h")
	ec := etcdmgr.New(endpoint, nil)
	ctx := context.Background()
	key := "/patroni/s/leader"
	for _, holder := range []string{"node1", "node2"} {
		if err := ec.Set(ctx, key, holder); err != nil {
			t.Fatal(err)
		}
	}
	if err := ec.CreateIfAbsent(ctx, "/flux-pg/s/timeline/7/3", "node2"); err != nil {
		t.Fatal(err)
	}
	claims, err := ec.GetPrefixRevisions(ctx, "/flux-pg/s/timeline/7/")
	if err != nil || claims["/flux-pg/s/timeline/7/3"].Value != "node2" {
		t.Fatalf("claims %v (%v)", claims, err)
	}
	claimRev := claims["/flux-pg/s/timeline/7/3"].ModRev
	if err := ec.RM(ctx, key); err != nil {
		t.Fatal(err)
	}
	if err := ec.Set(ctx, key, "node3"); err != nil {
		t.Fatal(err)
	}
	// Everything before the claim is compacted away: a replay from revision 1 starts at the compaction point.
	if out, err := exec.Command("etcdctl", "--endpoints="+endpoint, "compaction", fmt.Sprint(claimRev)).CombinedOutput(); err != nil {
		t.Fatalf("compaction: %v %s", err, out)
	}
	events, err := ec.KeyHistory(ctx, key, 1)
	if err != nil {
		t.Fatal(err)
	}
	var seen []string
	for _, e := range events {
		if e.Delete {
			seen = append(seen, "delete")
		} else {
			seen = append(seen, e.Value)
		}
	}
	if !reflect.DeepEqual(seen, []string{"delete", "node3"}) {
		t.Fatalf("replayed %v, want the delete and node3 after the compaction point", seen)
	}
}
