package etcdboot

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	"github.com/RunOnFlux/flux-pg-cluster/internal/files"
	"github.com/RunOnFlux/flux-pg-cluster/internal/identity"
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
	"github.com/RunOnFlux/flux-pg-cluster/internal/testkit"
)

func TestEmptyDCSRecoveryHintBypassesPeerDiscoveryAfterRevalidation(t *testing.T) {
	cfg := testkit.RecoveryTestConfig()
	flagFile := filepath.Join(t.TempDir(), "form-etcd-anew")
	if err := os.WriteFile(flagFile, []byte("1"), 0o600); err != nil {
		t.Fatal(err)
	}
	calls := 0
	state, hinted := consumeEmptyDCSRecoveryHint(cfg, paths.EtcdData, flagFile,
		func(gotCfg *config.Config, dataDir string) string {
			calls++
			if gotCfg != cfg || dataDir != paths.EtcdData {
				t.Fatalf("unexpected recovery decision inputs: cfg=%p dataDir=%s", gotCfg, dataDir)
			}
			return "new"
		})
	if !hinted || state != "new" || calls != 1 {
		t.Fatalf("hinted=%v state=%q calls=%d, want true/new/1", hinted, state, calls)
	}
	if files.Exists(flagFile) {
		t.Fatal("empty-DCS recovery hint must be consumed before bootstrap")
	}
}

func TestRejectedEmptyDCSRecoveryHintIsOneShot(t *testing.T) {
	cfg := testkit.RecoveryTestConfig()
	flagFile := filepath.Join(t.TempDir(), "form-etcd-anew")
	if err := os.WriteFile(flagFile, []byte("1"), 0o600); err != nil {
		t.Fatal(err)
	}
	state, hinted := consumeEmptyDCSRecoveryHint(cfg, paths.EtcdData, flagFile,
		func(*config.Config, string) string { return "" })
	if !hinted || state != "" {
		t.Fatalf("hinted=%v state=%q, want true/empty", hinted, state)
	}
	if files.Exists(flagFile) {
		t.Fatal("rejected hint must not survive and later force a recovered cluster")
	}
}

func TestConfigureSingleMemberBootstrapUsesSelectedAuthority(t *testing.T) {
	cfg := testkit.RecoveryTestConfig()
	configureSingleMemberBootstrap(cfg)
	want := "node-192-0-2-11=https://192.0.2.11:12380"
	if cfg.EtcdInitialCluster != want {
		t.Fatalf("single-member topology = %q, want %q", cfg.EtcdInitialCluster, want)
	}
}

func TestJoinDiscoveryReloadsTopologyOnEveryAttempt(t *testing.T) {
	cfg := testkit.RecoveryTestConfig()
	cfg.EtcdInitialCluster = "node-192-0-2-11=https://192.0.2.11:12380"
	cfg.EtcdJoinRetryDelaySeconds = 0

	loads := 0
	_, _, err := tryJoinExistingWithLoader(cfg, nil, nil, false, 3, func(cfg *config.Config) error {
		loads++
		// Keep this as a self-only view so the test performs no network I/O. The
		// important regression is that an initially empty peer list no longer
		// returns before loading, and that all retry attempts refresh the input.
		cfg.EtcdInitialCluster = "node-192-0-2-11=https://192.0.2.11:12380"
		return nil
	}, noStep)
	if err == nil {
		t.Fatal("empty peer topology should still report no reachable peers")
	}
	if loads != 3 {
		t.Fatalf("cluster_env reloads = %d, want one for each of 3 attempts", loads)
	}
}

func TestJoinDiscoveryRetriesWhenReloadFailsWithNoTopology(t *testing.T) {
	cfg := testkit.RecoveryTestConfig()
	cfg.EtcdJoinRetryDelaySeconds = 0

	loads := 0
	_, _, err := tryJoinExistingWithLoader(cfg, nil, nil, false, 2, func(*config.Config) error {
		loads++
		return errors.New("temporary read failure")
	}, noStep)
	if err == nil {
		t.Fatal("unreachable fallback peers should report no reachable peers")
	}
	if loads != 2 {
		t.Fatalf("cluster_env reloads = %d, want 2", loads)
	}
}

func TestBootstrapRetryDelayOutlivesSupervisorStartupWindow(t *testing.T) {
	if got := bootstrapRetryDelay(0); got != 2*time.Second {
		t.Fatalf("minimum retry delay = %s, want 2s", got)
	}
	if got := bootstrapRetryDelay(10); got != 10*time.Second {
		t.Fatalf("configured retry delay = %s, want 10s", got)
	}
}

func TestNonCandidateCanOnlyEvaluateDataBearingRecovery(t *testing.T) {
	if !mayEvaluateBootstrap(false, true, true) {
		t.Fatal("a non-deterministic node with restored PGDATA must be allowed to prove recovery authority")
	}
	if mayEvaluateBootstrap(false, true, false) {
		t.Fatal("a fresh non-candidate must not reach bootstrap")
	}
	if mayEvaluateBootstrap(false, false, true) {
		t.Fatal("a non-candidate must not bypass disabled dead-cluster recovery")
	}
	if !mayEvaluateBootstrap(true, false, false) {
		t.Fatal("the deterministic candidate must still be able to evaluate fresh bootstrap")
	}
}

func TestEtcdTopologyUsesLoopbackOnlyForPatroniSelf(t *testing.T) {
	cfg := testkit.RecoveryTestConfig()
	ips := []string{"192.0.2.10", "192.0.2.11", "192.0.2.12"}
	publicHosts, initial := member.BuildEtcdTopology(cfg, ips)
	patroniHosts := PatroniEtcdHosts(cfg, ips)

	if publicHosts != "192.0.2.10:12379,192.0.2.11:12379,192.0.2.12:12379" {
		t.Fatalf("unexpected public hosts: %s", publicHosts)
	}
	if patroniHosts != "127.0.0.1:2379,192.0.2.12:12379,192.0.2.10:12379" {
		t.Fatalf("unexpected Patroni hosts: %s", patroniHosts)
	}
	if !strings.Contains(initial, "node-192-0-2-11=https://192.0.2.11:12380") {
		t.Fatalf("etcd peer advertisement must remain public: %s", initial)
	}
}

func TestPatroniEtcdHostsAreItsOwnAndTwoOthers(t *testing.T) {
	cfg := testkit.RecoveryTestConfig()
	for _, c := range []struct {
		me   string
		ips  []string
		want string
	}{
		{"192.0.2.11", []string{"192.0.2.11"}, "127.0.0.1:2379"},
		{"192.0.2.11", []string{"192.0.2.10", "192.0.2.11"}, "127.0.0.1:2379,192.0.2.10:12379"},
		{"192.0.2.12", []string{"192.0.2.12", "192.0.2.10", "192.0.2.11"}, "127.0.0.1:2379,192.0.2.10:12379,192.0.2.11:12379"},
		{"192.0.2.13", []string{"192.0.2.10", "192.0.2.11", "192.0.2.12", "192.0.2.13", "192.0.2.14"},
			"127.0.0.1:2379,192.0.2.14:12379,192.0.2.10:12379"},
		{"192.0.2.99", []string{"192.0.2.10", "192.0.2.11"}, "127.0.0.1:2379,192.0.2.10:12379,192.0.2.11:12379"},
	} {
		cfg.MemberAddress = c.me
		if got := PatroniEtcdHosts(cfg, c.ips); got != c.want {
			t.Errorf("%s of %v: got %s, want %s", c.me, c.ips, got, c.want)
		}
	}
}

func TestPatroniEtcdHostsComeFromStartedVoters(t *testing.T) {
	url := func(ip string) string { return "https://" + ip + ":12379" }
	members := []etcdmgr.Member{
		{ID: "1", Name: "node-192-0-2-11", ClientURLs: url("192.0.2.11")},
		{ID: "2", Name: "node-192-0-2-12", ClientURLs: url("192.0.2.12"), IsLearner: true},
		{ID: "3", Unstarted: true},
		{ID: "4", Name: "node-192-0-2-13", ClientURLs: url("192.0.2.13")},
		{ID: "5", Name: "node-192-0-2-14", ClientURLs: url("192.0.2.14"), Unstarted: true},
	}
	want := "127.0.0.1:2379,192.0.2.13:12379"
	if got := PatroniEtcdHosts(testkit.RecoveryTestConfig(), member.VoterIPs(members)); got != want {
		t.Fatalf("got %s, want %s", got, want)
	}
}

func TestAClusterIsNotCreatedWithAPublishedPassword(t *testing.T) {
	for _, c := range []struct {
		superuser, replication string
		named                  []string
	}{
		{"s", "r", nil},
		{"postgres", "r", []string{"POSTGRES_SUPERUSER_PASSWORD"}},
		{"s", "replication", []string{"POSTGRES_REPLICATION_PASSWORD"}},
		{"", "", []string{"POSTGRES_SUPERUSER_PASSWORD", "POSTGRES_REPLICATION_PASSWORD"}},
	} {
		cfg := testkit.RecoveryTestConfig()
		cfg.PostgresSuperuserPassword, cfg.PostgresReplicationPassword = c.superuser, c.replication
		err := identity.DefaultPasswordProblem(cfg)
		if (err != nil) != (c.named != nil) {
			t.Fatalf("%+v: %v", c, err)
		}
		mount := filepath.Join(t.TempDir(), "pgdata")
		if err != nil && initializePostgresCluster(cfg, mount, filepath.Join(mount, "pg18")).Error() != err.Error() {
			t.Errorf("%+v: the creation did not refuse for it", c)
		}
		for _, name := range c.named {
			if !strings.Contains(err.Error(), name) {
				t.Errorf("%+v: %v does not name %s", c, err, name)
			}
		}
	}
}
