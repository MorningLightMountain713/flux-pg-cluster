package etcdboot

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	"github.com/RunOnFlux/flux-pg-cluster/internal/patroni"
	"github.com/RunOnFlux/flux-pg-cluster/internal/testkit"
)

// noStep stands for a step before joining that has nothing to do.
func noStep(context.Context, *config.Config, *etcdmgr.Client) error { return nil }

func TestTheClustersMajorIsTheOneItsLeaderRuns(t *testing.T) {
	const id = testkit.TestSystemID
	silent := errors.New("no answer")
	cases := []struct {
		name  string
		nodes map[string]*patroni.NodeInfo
		want  string
	}{
		{"a primary", map[string]*patroni.NodeInfo{"10.0.0.2": {Role: "primary", DatabaseSystemIdentifier: id, ServerVersion: 150012}}, "15"},
		{"an earlier Patroni's primary", map[string]*patroni.NodeInfo{"10.0.0.2": {Role: "master", DatabaseSystemIdentifier: id, ServerVersion: 140025}}, "14"},
		{"the leader of a following cluster", map[string]*patroni.NodeInfo{"10.0.0.2": {Role: "standby_leader", DatabaseSystemIdentifier: id, ServerVersion: 160001}}, "16"},
		{"the leader, not a replica", map[string]*patroni.NodeInfo{
			"10.0.0.2": {Role: "replica", DatabaseSystemIdentifier: id, ServerVersion: 180001},
			"10.0.0.3": {Role: "primary", DatabaseSystemIdentifier: id, ServerVersion: 150012}}, "15"},
		{"another cluster's primary", map[string]*patroni.NodeInfo{"10.0.0.2": {Role: "primary", DatabaseSystemIdentifier: testkit.UpgradedSystemID, ServerVersion: 150012}}, ""},
		{"a primary that does not run", map[string]*patroni.NodeInfo{"10.0.0.2": {Role: "primary", DatabaseSystemIdentifier: id}}, ""},
		{"nobody", nil, ""},
	}
	for _, c := range cases {
		got := leaderMajor([]string{"10.0.0.2", "10.0.0.3"}, id, func(ip string) (*patroni.NodeInfo, error) {
			if n := c.nodes[ip]; n != nil {
				return n, nil
			}
			return nil, silent
		})
		if got != c.want {
			t.Errorf("%s: %q, want %q", c.name, got, c.want)
		}
	}
}

func TestAMemberJoinsOnlyItsOwnClusterAndNotBeforeItsMajorIsKnown(t *testing.T) {
	refused := errors.New("another cluster")
	cases := []struct {
		name       string
		initialize string
		validate   error
		want       string
	}{
		{"a cluster without a database", "", nil, ""},
		{"a database, no leader", testkit.TestSystemID, nil, "no leader says"},
		{"another cluster", "", refused, "another cluster"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			dir := t.TempDir()
			testkit.WriteFakeEtcdctl(t, dir, "#!/bin/sh\necho '"+c.initialize+"'\n")
			t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
			cfg := testkit.BootstrapTestConfig() // it lists no other member: nobody answers for the leader
			err := beforeJoining(cfg, etcdmgr.New("http://10.0.0.2:2379", nil),
				func(context.Context, *config.Config, *etcdmgr.Client) error { return c.validate }, adoptClusterMajor)
			if c.want == "" && err != nil || c.want != "" && (err == nil || !strings.Contains(err.Error(), c.want)) {
				t.Fatalf("got %v, want %q", err, c.want)
			}
		})
	}
}

func TestAMemberIsNotAddedWhileItsMajorIsUnknown(t *testing.T) {
	cfg := testkit.BootstrapTestConfig()
	cfg.ExpectedSystemID = testkit.TestSystemID
	cfg.HostEtcdPeerPort, cfg.HostEtcdClientPort = 2380, 2379
	dir := t.TempDir()
	calls := filepath.Join(dir, "calls")
	testkit.WriteFakeEtcdctl(t, dir, `#!/bin/sh
printf '%s\n' "$*" >> "`+calls+`"
case "$*" in
 *'member list'*) echo 'abc, started, node-10-0-0-2, http://10.0.0.2:2380, http://10.0.0.2:2379, false';;
 *'get --print-value-only'*) echo '`+testkit.TestSystemID+`';;
 *'member add'*) exit 0;;
 *) exit 1;;
esac
`)
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	unknown := func(context.Context, *config.Config, *etcdmgr.Client) error { return errors.New("no leader says") }
	for _, c := range []struct {
		name  string
		step  joinStep
		added bool
	}{{"unknown", unknown, false}, {"known", noStep, true}} {
		if err := os.WriteFile(calls, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		_, _, err := tryJoinExistingWithLoader(cfg, nil, nil, true, 1, func(*config.Config) error { return nil }, c.step)
		b, _ := os.ReadFile(calls)
		if added := strings.Contains(string(b), "member add"); added != c.added || (err == nil) != c.added {
			t.Errorf("%s: added %v (%v), want %v", c.name, added, err, c.added)
		}
	}
}
