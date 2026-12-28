package identity

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	"github.com/RunOnFlux/flux-pg-cluster/internal/testkit"
)

func TestAMovePinningItsSourcesIdentityIsConfirmedByItsPeers(t *testing.T) {
	cfg := testkit.BootstrapTestConfig()
	results := []peerIdentityResult{}
	for _, n := range []string{"node-10-0-0-2", "node-10-0-0-3"} {
		ip := "10.0.0." + n[len(n)-1:]
		id := emptyPeer(cfg, n)
		id.RememberedSystemID = testkit.TestSystemID
		results = append(results, peerIdentityResult{IP: ip, Identity: id})
	}
	if ok, reason := evaluateFreshPeerEvidence(cfg, results, testkit.TestSystemID); !ok {
		t.Fatalf("peers pinning the move's source were refused: %s", reason)
	}
	if ok, _ := evaluateFreshPeerEvidence(cfg, results, ""); ok {
		t.Fatal("a new cluster formed beside peers that remember an identity")
	}
	if ok, _ := evaluateFreshPeerEvidence(cfg, results, "7658016226426190000"); ok {
		t.Fatal("a move formed beside peers that remember another identity")
	}
}

func TestAMovingClustersCopyInProgressIsAPeerToJoin(t *testing.T) {
	pin := testkit.TestSystemID
	cases := []struct {
		name                string
		got                 string
		moving, copyRunning bool
		want                bool
	}{
		{"the pinned cluster", pin, false, false, true},
		{"another cluster", "7658016226426190000", true, true, false},
		{"empty, not moving", "", false, true, false},
		{"empty, moving, no copy running", "", true, false, false},
		{"empty, moving, its copy running", "", true, true, true},
	}
	for _, c := range cases {
		if got := peerIdentityAccepted(c.got, pin, c.moving, c.copyRunning); got != c.want {
			t.Errorf("%s: accepted %v, want %v", c.name, got, c.want)
		}
	}
}

func TestOnlyAMovingMemberThatKnowsItsSourceAwaitsACopy(t *testing.T) {
	_, unknown := ExpectedSystemIDAt(testkit.BootstrapTestConfig(), t.TempDir())
	moving := func(change func(*config.Config)) *config.Config {
		cfg := testkit.BootstrapTestConfig()
		cfg.MoveFrom, cfg.MoveFromPorts, cfg.MoveSourceSystemID = "source", "1,2,3", testkit.TestSystemID
		change(cfg)
		return cfg
	}
	cases := []struct {
		name string
		cfg  *config.Config
		err  error
		want bool
	}{
		{"moving, the source known", moving(func(*config.Config) {}), unknown, true},
		{"not moving", moving(func(c *config.Config) { c.MoveFrom = "" }), unknown, false},
		{"the source not read", moving(func(c *config.Config) { c.MoveSourceSystemID = "" }), unknown, false},
		{"an identity of its own", moving(func(*config.Config) {}), nil, false},
		{"a conflicting identity", moving(func(*config.Config) {}), errors.New("PGDATA identity differs"), false},
	}
	for _, c := range cases {
		if got := AwaitsCopy(c.cfg, c.err); got != c.want {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
}

// peerEtcd makes every etcd answer initialize for the cluster's identity, and
// the copier's lease when copying.
func peerEtcd(t *testing.T, initialize string, copying bool) {
	t.Helper()
	dir := t.TempDir()
	lease := `echo '{"header":{}}'`
	if copying {
		lease = `echo '{"header":{},"kvs":[{"key":"'$(printf %s "$last" | base64 | tr -d '\n')'","mod_revision":7,"value":"bm9kZQ=="}]}'`
	}
	testkit.WriteFakeEtcdctl(t, dir, `#!/bin/sh
for last; do :; done
case "$*" in
  *"get -w json "*) `+lease+`;;
  *"get "*initialize*) echo "`+initialize+`";;
  *) exit 1;;
esac
`)
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
}

func TestAnUnpinnedMemberJoinsItsClustersCopyAndNothingElseWithoutProof(t *testing.T) {
	cases := []struct {
		name       string
		initialize string
		copying    bool
		noted      string
		want       string // in the refusal; empty: the member joins
	}{
		{"a copy in progress", "", true, testkit.TestSystemID, ""},
		{"no copy begun", "", false, testkit.TestSystemID, "invalid replacement seed"},
		{"a copy, its source not read", "", true, "", "invalid replacement seed"},
		{"a database, which has to be proven", testkit.TestSystemID, true, testkit.TestSystemID, "invalid replacement seed"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			peerEtcd(t, c.initialize, c.copying)
			cfg := testkit.BootstrapTestConfig()
			cfg.MoveFrom, cfg.MoveFromPorts, cfg.MoveSourceSystemID = "source", "1,2,3", c.noted
			// An endpoint without an address: the proof a database needs fails at once.
			err := ValidatePeerCluster(context.Background(), cfg, etcdmgr.New("http://peer:2379", nil))
			if c.want == "" && err != nil || c.want != "" && (err == nil || !strings.Contains(err.Error(), c.want)) {
				t.Fatalf("got %v, want %q", err, c.want)
			}
		})
	}
}

func TestAClusterHasADatabaseWhenAnotherMembersEtcdNamesOne(t *testing.T) {
	cfg := testkit.BootstrapTestConfig()
	cfg.EtcdHosts, cfg.HostEtcdClientPort = "10.0.0.1:2379,10.0.0.2:2379", 2379
	for initialize, want := range map[string]bool{testkit.TestSystemID: true, "": false} {
		peerEtcd(t, initialize, false)
		if got := ClusterHasDatabase(cfg); got != want {
			t.Errorf("initialize %q: %v, want %v", initialize, got, want)
		}
	}
	peerEtcd(t, testkit.TestSystemID, false)
	cfg.EtcdHosts = "10.0.0.1:2379"
	if ClusterHasDatabase(cfg) {
		t.Error("this member's own etcd was asked")
	}
}
