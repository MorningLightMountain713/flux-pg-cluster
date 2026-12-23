package identity

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/files"
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
	"github.com/RunOnFlux/flux-pg-cluster/internal/testkit"
)

// Five members, .10 to .14; .12 to .14 are lost and .20 to .22 replace them.
var fiveVoters = []string{"192.0.2.10", "192.0.2.11", "192.0.2.12", "192.0.2.13", "192.0.2.14"}

func survivorCase(t *testing.T, active []string, edit func(map[string]*NodeIdentity)) (recoveryAuthority, bool, string) {
	t.Helper()
	cfg := testkit.RecoveryTestConfig()
	cfg.ExpectedSystemID = "id"
	_, cfg.EtcdInitialCluster = member.BuildEtcdTopology(cfg, active)
	nodes := map[string]*NodeIdentity{}
	for _, ip := range active {
		n := recoveryIdentity(cfg, ip, true, "")
		if slices.Contains(fiveVoters, ip) {
			n = recoveryIdentity(cfg, ip, false, "id")
			n.EtcdVoters, n.PostgresDurableRole = fiveVoters, "replica"
			n.PostgresTimeline, n.PostgresWALPosition = 3, "0/5000000"
		}
		nodes[ip] = &n
	}
	if edit != nil {
		edit(nodes)
	}
	var results []peerIdentityResult
	for _, ip := range active {
		if ip != cfg.MemberAddress {
			results = append(results, peerIdentityResult{IP: ip, Identity: *nodes[ip]})
		}
	}
	return evaluateRecoveryAuthority(cfg, *nodes[cfg.MemberAddress], results)
}

func TestSurvivorsOfALostMajorityAgreeOnTheNewestData(t *testing.T) {
	active := []string{"192.0.2.10", "192.0.2.11", "192.0.2.20", "192.0.2.21", "192.0.2.22"}
	const a, b = "192.0.2.10", "192.0.2.11"
	for _, c := range []struct {
		name string
		edit func(map[string]*NodeIdentity)
		want string // "" when recovery must be refused
	}{
		{"the same position: by name", nil, a},
		{"further on the same timeline", func(n map[string]*NodeIdentity) { n[b].PostgresWALPosition = "0/5000001" }, b},
		{"a newer timeline before a longer log", func(n map[string]*NodeIdentity) {
			n[a].PostgresWALPosition, n[a].PostgresDurableRole = "0/9000000", "primary"
			n[b].PostgresTimeline = 4
		}, b},
		{"a newer timeline, on the other one", func(n map[string]*NodeIdentity) {
			n[a].PostgresTimeline, n[b].PostgresWALPosition = 4, "0/9000000"
		}, a},
		{"the old primary, furthest", func(n map[string]*NodeIdentity) {
			n[b].PostgresWALPosition, n[b].PostgresDurableRole = "0/6000000", "primary"
		}, b},
		{"a crashed primary before a replica that looks further", func(n map[string]*NodeIdentity) {
			n[a].PostgresWALPosition = "0/9000000"
			n[b].PostgresDurableRole = "primary"
		}, b},
		{"two primaries, the one of the newer timeline", func(n map[string]*NodeIdentity) {
			n[a].PostgresDurableRole, n[b].PostgresDurableRole = "primary", "primary"
			n[a].PostgresWALPosition, n[b].PostgresTimeline = "0/9000000", 4
		}, b},
		{"no role", func(n map[string]*NodeIdentity) { n[b].PostgresDurableRole = "" }, ""},
		{"two primaries on one timeline", func(n map[string]*NodeIdentity) {
			n[a].PostgresDurableRole, n[b].PostgresDurableRole = "primary", "primary"
		}, ""},
		{"an unreadable position", func(n map[string]*NodeIdentity) { n[b].PostgresWALPosition = "" }, ""},
		{"no record of the last quorum", func(n map[string]*NodeIdentity) { n[b].EtcdVoters = nil }, ""},
		{"records that differ", func(n map[string]*NodeIdentity) { n[b].EtcdVoters = fiveVoters[:4] }, ""},
		{"another database", func(n map[string]*NodeIdentity) { n[b].PostgresSystemIdentifier = "other" }, ""},
	} {
		got, ok, why := survivorCase(t, active, c.edit)
		if ok != (c.want != "") || got.IP != c.want {
			t.Errorf("%s: %q %v (%s), want %q", c.name, got.IP, ok, why, c.want)
		}
	}
}

// Three of five voters are a majority: their etcd can regain its quorum, and a
// rebuilt one beside it would be a second control plane.
func TestSurvivorsThatAreAMajorityRebuildNothing(t *testing.T) {
	_, ok, why := survivorCase(t, []string{"192.0.2.10", "192.0.2.11", "192.0.2.12", "192.0.2.21", "192.0.2.22"}, nil)
	if ok || !strings.Contains(why, "3 of its 5 voters remain") {
		t.Fatalf("ok=%v: %s", ok, why)
	}
}

func TestThisMembersOwnRecordsAreNoEtcdState(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{paths.PatroniTTL, paths.EtcdVoters} {
		if err := os.WriteFile(filepath.Join(dir, filepath.Base(name)), []byte("{}"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if !etcdRecoveryDataEmpty(dir) {
		t.Fatal("the agent's own records block the recovery of a cluster that lost its etcd")
	}
	if err := os.Mkdir(filepath.Join(dir, "member"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := ArchiveEtcdData(dir); err != nil {
		t.Fatal(err)
	}
	if !files.Exists(filepath.Join(dir, filepath.Base(paths.PatroniTTL))) {
		t.Fatal("the longest promise was archived with etcd's state")
	}
}

func TestTheVotersOfTheLastQuorumAreKept(t *testing.T) {
	path := filepath.Join(t.TempDir(), "voters.json")
	WriteVoterRecord(path, fiveVoters)
	WriteVoterRecord(path, nil) // no quorum seen: nothing to record
	if got := readVoterRecord(path); !slices.Equal(got, fiveVoters) {
		t.Fatalf("got %v", got)
	}
}
