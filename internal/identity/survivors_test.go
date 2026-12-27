package identity

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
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
		{"an etcd that does not say who votes", func(n map[string]*NodeIdentity) { n[b].EtcdVoters = nil }, ""},
		{"different voters, no majority of either", func(n map[string]*NodeIdentity) { n[b].EtcdVoters = fiveVoters[:4] }, a},
		{"different voters, a majority of one", func(n map[string]*NodeIdentity) { n[b].EtcdVoters = fiveVoters[:3] }, ""},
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
	if ok || !strings.Contains(why, "3 of the 5 voters") {
		t.Fatalf("ok=%v: %s", ok, why)
	}
}

func TestThisMembersOwnRecordsAreNoEtcdState(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{paths.PatroniTTL, paths.PlacementCohort} {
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

// Three members, .10 to .12, each with its data. An update recreated them one
// after another without a mount for etcd's directory.
func TestMembersThatLostTheirEtcdStateOneAfterAnother(t *testing.T) {
	const a, b, c = "192.0.2.10", "192.0.2.11", "192.0.2.12"
	cfg := testkit.RecoveryTestConfig()
	cfg.ExpectedSystemID = "id"
	_, cfg.EtcdInitialCluster = member.BuildEtcdTopology(cfg, []string{a, b, c})
	for _, tc := range []struct {
		name   string
		counts map[string][]string // whom each member that holds etcd state counts
		refuse string              // "" when etcd may be formed anew
	}{
		{"nobody holds state", nil, ""},
		{"a learner is left, both voters lost theirs", map[string][]string{c: {a, b}}, ""},
		{"a voter and a learner, the other voter lost its state", map[string][]string{c: {b, c}, a: {b, c}}, ""},
		{"a voter alone of three", map[string][]string{c: {a, b, c}}, ""},
		{"a learner, and a voter that has not seen it join", map[string][]string{c: {a, b}, b: {a, b, c}}, "2 of the 3 voters node " + b},
		{"two voters of three", map[string][]string{c: {a, b, c}, b: {a, b, c}}, "2 of the 3 voters"},
		{"two voters of two", map[string][]string{c: {b, c}, b: {b, c}}, "2 of the 2 voters"},
		{"the only voter", map[string][]string{c: {c}}, "1 of the 1 voters"},
		{"a member just promoted, known to the other voter", map[string][]string{c: {a, b}, b: {b, c}}, "2 of the 2 voters node " + b},
		{"state, and no answer about it", map[string][]string{c: nil}, "node " + c + " does not say who votes"},
	} {
		var nodes []peerIdentityResult
		for _, ip := range []string{a, b, c} {
			n := recoveryIdentity(cfg, ip, false, "id")
			n.PostgresDurableRole, n.PostgresTimeline, n.PostgresWALPosition = "replica", 3, "0/5000000"
			n.EtcdVoters, n.EtcdDataEmpty = tc.counts[ip], true
			if _, holds := tc.counts[ip]; holds {
				n.EtcdDataEmpty = false
			}
			nodes = append(nodes, peerIdentityResult{IP: ip, Identity: n})
		}
		local, others := NodeIdentity{}, []peerIdentityResult(nil)
		for _, n := range nodes {
			if n.IP == cfg.MemberAddress {
				local = n.Identity
			} else {
				others = append(others, n)
			}
		}
		_, ok, why := evaluateRecoveryAuthority(cfg, local, others)
		if ok != (tc.refuse == "") || !strings.Contains(why, tc.refuse) {
			t.Errorf("%s: allowed %v (%s), want refused by %q", tc.name, ok, why, tc.refuse)
		}
	}
}

// etcd formed anew has a member of the same name; its ID tells the two apart.
func TestAMemberIsListedByItsIDNotItsName(t *testing.T) {
	members := []etcdmgr.Member{{ID: "a1", Name: "node-a"}, {ID: "b1", Name: "node-b"}}
	for _, c := range []struct {
		what, name, id string
		want           bool
	}{
		{"this very member", "node-b", "b1", true},
		{"its state is from before", "node-b", "b0", false},
		{"not a member", "node-c", "b1", false},
		{"its etcd does not answer: by its name", "node-b", "", true},
		{"its etcd does not answer, not a member", "node-c", "", false},
	} {
		if got := lists(members, c.name, c.id); got != c.want {
			t.Errorf("%s: %v", c.what, got)
		}
	}
}

func TestWhatAMembersEtcdSaysInARecovery(t *testing.T) {
	applied := []etcdmgr.Member{
		{ID: "a1", PeerURLs: "https://192.0.2.10:2380", ClientURLs: "https://192.0.2.10:2379"},
		{ID: "b1", PeerURLs: "https://192.0.2.11:2380", ClientURLs: "https://192.0.2.11:2379", IsLearner: true},
	}
	fromItsStart := []etcdmgr.Member{{ID: "a1", PeerURLs: "https://192.0.2.10:2380"}, {ID: "b1", PeerURLs: "https://192.0.2.11:2380"}}
	for _, c := range []struct {
		what    string
		members []etcdmgr.Member
		err     error
		empty   bool
		voters  []string
	}{
		{"it applied a membership", applied, nil, false, []string{"192.0.2.10"}},
		{"it received nothing: everyone is listed as a voter", fromItsStart, nil, true, nil},
		{"it does not answer", nil, errors.New("connection refused"), false, nil},
	} {
		if empty, voters := etcdEvidence(c.members, c.err); empty != c.empty || !slices.Equal(voters, c.voters) {
			t.Errorf("%s: empty %v, voters %v", c.what, empty, voters)
		}
	}
}
