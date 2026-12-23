package identity

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
	"github.com/RunOnFlux/flux-pg-cluster/internal/patroni"
	"github.com/RunOnFlux/flux-pg-cluster/internal/testkit"
)

// .10, .11 (this member) and .12 are the cluster; .20 was replaced.
const replaced = "192.0.2.20"

// formerCase loses every etcd: .10 is the primary, .11 and .12 its replicas,
// all remember .20 as a member the cluster replaced, and .20 does not answer.
func formerCase(edit func(cfg *config.Config, nodes map[string]*peerIdentityResult)) (recoveryAuthority, bool, string) {
	cfg := testkit.RecoveryTestConfig()
	all := []string{"192.0.2.10", "192.0.2.11", "192.0.2.12", replaced}
	_, cfg.EtcdInitialCluster = member.BuildEtcdTopology(cfg, all)
	nodes := map[string]*peerIdentityResult{replaced: {IP: replaced, Err: errors.New("no answer")}}
	for _, ip := range all[:3] {
		role := "replica"
		if ip == "192.0.2.10" {
			role = "primary"
		}
		id := recoveryDataIdentity(cfg, ip, "id", role, true)
		id.FormerMembers = []string{replaced}
		nodes[ip] = &peerIdentityResult{IP: ip, Identity: id}
	}
	if edit != nil {
		edit(cfg, nodes)
	}
	var results []peerIdentityResult
	for _, ip := range member.OtherIPsFromInitialCluster(cfg.EtcdInitialCluster, cfg.MemberName) {
		results = append(results, *nodes[ip])
	}
	return evaluateRecoveryAuthority(cfg, nodes[cfg.MemberAddress].Identity, results)
}

func TestARecoveryDoesNotWaitForAReplacedMember(t *testing.T) {
	const a, me, b = "192.0.2.10", "192.0.2.11", "192.0.2.12"
	type nodes = map[string]*peerIdentityResult
	for _, c := range []struct {
		name string
		edit func(*config.Config, nodes)
		ok   bool
	}{
		{"every holder records it as former", nil, true},
		{"this member does not", func(_ *config.Config, n nodes) { n[me].Identity.FormerMembers = nil }, false},
		{"another holder remembers it as a member", func(_ *config.Config, n nodes) { n[b].Identity.FormerMembers = nil }, false},
		{"another holder never knew it", func(_ *config.Config, n nodes) {
			n[b].Identity.FormerMembers, n[b].Identity.MembershipView = nil, nodeNames([]string{a, me, b})
		}, true},
		{"another holder also replaced one this member never knew", func(_ *config.Config, n nodes) {
			n[b].Identity.FormerMembers = []string{replaced, "192.0.2.21"}
			n[b].Identity.MembershipView = nodeNames([]string{a, me, b, replaced, "192.0.2.21"})
		}, true},
		{"another holder remembers a member this one never knew", func(_ *config.Config, n nodes) {
			n[b].Identity.MembershipView = nodeNames([]string{a, me, b, replaced, "192.0.2.21"})
		}, false},
		{"an empty replacement never knew it", func(cfg *config.Config, n nodes) {
			n[b].Identity = recoveryIdentity(cfg, b, true, "")
			n[b].Identity.MembershipView = nodeNames([]string{a, me, b})
		}, true},
		{"a present member does not answer", func(_ *config.Config, n nodes) { n[b].Err = errors.New("no answer") }, false},
		{"the address answers as a new, empty member", func(cfg *config.Config, n nodes) {
			n[replaced] = &peerIdentityResult{IP: replaced, Identity: recoveryIdentity(cfg, replaced, true, "")}
		}, true},
		{"the address answers for another app", func(cfg *config.Config, n nodes) {
			id := recoveryIdentity(cfg, replaced, true, "")
			id.AppName = "another"
			n[replaced] = &peerIdentityResult{IP: replaced, Identity: id}
		}, false},
		{"the address answers with a primary's data", func(cfg *config.Config, n nodes) {
			n[replaced] = &peerIdentityResult{IP: replaced, Identity: recoveryDataIdentity(cfg, replaced, "id", "primary", true)}
		}, false},
	} {
		authority, ok, reason := formerCase(c.edit)
		if ok != c.ok || ok && authority.IP != a {
			t.Errorf("%s: authority %q, allowed %v (%s)", c.name, authority.IP, ok, reason)
		}
	}
}

func voter(ip string) etcdmgr.Member {
	return etcdmgr.Member{ID: ip, Name: member.NodeNameFromIP(ip), PeerURLs: "https://" + ip + ":12380", ClientURLs: "https://" + ip + ":12379"}
}

func TestAnAddressIsAbsentWhenNeitherEtcdNorFluxNamesIt(t *testing.T) {
	remembered := []string{"192.0.2.10", "192.0.2.11", replaced}
	present := []etcdmgr.Member{voter("192.0.2.10"), voter("192.0.2.11")}
	learner, unstarted := voter(replaced), etcdmgr.Member{ID: "x", PeerURLs: "https://" + replaced + ":12380", Unstarted: true}
	learner.IsLearner = true
	for _, c := range []struct {
		name    string
		members []etcdmgr.Member
		listed  []string
		want    []string
	}{
		{"replaced", present, nil, []string{replaced}},
		{"back as a learner", append([]etcdmgr.Member{learner}, present...), nil, nil},
		{"registered and not started", append([]etcdmgr.Member{unstarted}, present...), nil, nil},
		{"listed by Flux", present, []string{replaced}, nil},
		{"etcd has a member without an address", append([]etcdmgr.Member{{ID: "x"}}, present...), nil, nil},
	} {
		if got := absentMembers(remembered, c.members, c.listed); !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
}

func TestOnlyAStartedVoterIsTheLeader(t *testing.T) {
	learner, unstarted := voter("192.0.2.11"), voter("192.0.2.12")
	learner.IsLearner, unstarted.Unstarted = true, true
	members := []etcdmgr.Member{{ID: "x", PeerURLs: "https://192.0.2.13:12380"}, voter("192.0.2.10"), learner, unstarted}
	for name, want := range map[string]string{
		"node-192-0-2-10": "192.0.2.10", "node-192-0-2-11": "", "node-192-0-2-12": "", "node-192-0-2-20": "", "": "",
	} {
		if got := voterAddress(members, name); got != want {
			t.Errorf("%q: %q, want %q", name, got, want)
		}
	}
}

func nodeAt(role string, timeline int, lsn uint64) *patroni.NodeInfo {
	n := &patroni.NodeInfo{Role: role, State: "running", Timeline: timeline, DatabaseSystemIdentifier: testkit.TestSystemID}
	if role == "primary" {
		n.Xlog.Location = &lsn
	} else {
		n.Xlog.ReplayedLocation = &lsn
	}
	return n
}

func TestARunningPrimaryOfThisDatabase(t *testing.T) {
	starting, foreign := nodeAt("primary", 4, 500), nodeAt("primary", 4, 500)
	starting.State, foreign.DatabaseSystemIdentifier = "starting", "other"
	for name, c := range map[string]struct {
		node *patroni.NodeInfo
		want bool
	}{
		"primary": {nodeAt("primary", 4, 500), true}, "replica": {nodeAt("replica", 4, 500), false},
		"starting": {starting, false}, "another database": {foreign, false},
	} {
		if got := isRunningPrimary(c.node, testkit.TestSystemID); got != c.want {
			t.Errorf("%s: %v", name, got)
		}
	}
}

func TestAReplicaHasReachedThePrimaryOnItsTimelineOnly(t *testing.T) {
	stopped, foreign := &patroni.NodeInfo{Timeline: 4, DatabaseSystemIdentifier: testkit.TestSystemID}, nodeAt("replica", 4, 500)
	foreign.DatabaseSystemIdentifier = "other"
	for name, c := range map[string]struct {
		replica *patroni.NodeInfo
		want    bool
	}{
		"at its position": {nodeAt("replica", 4, 500), true}, "behind": {nodeAt("replica", 4, 499), false},
		"further, on an older timeline": {nodeAt("replica", 3, 900), false},
		"PostgreSQL does not run":       {stopped, false}, "another database": {foreign, false},
	} {
		if got := hasReached(c.replica, nodeAt("primary", 4, 500)); got != c.want {
			t.Errorf("%s: %v", name, got)
		}
	}
}

// The members 127.0.0.1 (this one) and 127.0.0.2 remember .20, which is gone.
func TestAMemberRecordsAFormerOneOnceItHoldsWhatThePrimaryDoes(t *testing.T) {
	const me, other = "127.0.0.1", "127.0.0.2"
	const staysBehind = "a replica that stays behind"
	bin := t.TempDir()
	// The endpoint names the leader etcd answers with; $MEMBERS is its member list.
	testkit.WriteFakeEtcdctl(t, bin, `#!/bin/sh
case "$*" in
  *"member list"*) echo "$MEMBERS"; exit 0;;
esac
for a in "$@"; do case $a in --endpoints=*) echo "${a#--endpoints=}";; esac; done
`)
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	line := func(ip string) string {
		return "a, started, " + member.NodeNameFromIP(ip) + ", http://" + ip + ":2380, http://" + ip + ":2379, false\n"
	}
	for _, c := range []struct {
		name   string
		leader string
		mine   []*patroni.NodeInfo // this member's answers in turn, the last one for good
		theirs *patroni.NodeInfo
		back   bool // .20 is a member again by the time this one has caught up
		want   []string
	}{
		{"this member leads", member.NodeNameFromIP(me), []*patroni.NodeInfo{nodeAt("primary", 4, 500)}, nodeAt("replica", 4, 500), false, []string{replaced}},
		{"a replica that catches up", member.NodeNameFromIP(other), []*patroni.NodeInfo{nodeAt("replica", 4, 400), nodeAt("replica", 4, 500)}, nodeAt("primary", 4, 500), false, []string{replaced}},
		{staysBehind, member.NodeNameFromIP(other), []*patroni.NodeInfo{nodeAt("replica", 4, 400)}, nodeAt("primary", 4, 500), false, nil},
		{"the key's holder is no primary", member.NodeNameFromIP(other), []*patroni.NodeInfo{nodeAt("replica", 4, 500)}, nodeAt("replica", 4, 500), false, nil},
		{"back meanwhile", member.NodeNameFromIP(me), []*patroni.NodeInfo{nodeAt("primary", 4, 500)}, nodeAt("replica", 4, 500), true, nil},
		{"nobody leads", "", []*patroni.NodeInfo{nodeAt("replica", 4, 500)}, nodeAt("replica", 4, 500), false, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			cfg, dir := testkit.BootstrapTestConfig(), t.TempDir()
			cfg.MemberAddress, cfg.ExpectedSystemID = me, testkit.TestSystemID
			cfg.PatroniAPIPort = servePatroni(t, c.mine)
			cfg.HostPatroniAPIPort = servePatroni(t, []*patroni.NodeInfo{c.theirs})
			writeTestHistory(t, dir, cfg, []string{me, other, replaced})
			members := []etcdmgr.Member{voter(me), voter(other)}
			members[1].PeerURLs = "http://localhost:2380" // answered by this host on every platform
			now := line(me) + line(other)
			if c.back {
				now += line(replaced)
			}
			t.Setenv("MEMBERS", now)
			limit := time.Minute
			if c.name == staysBehind {
				limit = time.Second // the one case that waits it out
			}
			ctx, cancel := context.WithTimeout(context.Background(), limit)
			defer cancel()
			if err := RecordFormerMembers(ctx, cfg, etcdmgr.New(c.leader, nil), dir, members, []string{other}); err != nil {
				t.Fatal(err)
			}
			if got := formerMembers(dir); !reflect.DeepEqual(got, c.want) {
				t.Fatalf("recorded %v, want %v", got, c.want)
			}
		})
	}
}

func servePatroni(t *testing.T, answers []*patroni.NodeInfo) int {
	t.Helper()
	var asked atomic.Int64
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := int(asked.Add(1)) - 1
		_ = json.NewEncoder(w).Encode(answers[min(n, len(answers)-1)])
	})}
	go func() { _ = s.Serve(l) }()
	t.Cleanup(func() { _ = s.Close() })
	return l.Addr().(*net.TCPAddr).Port
}

func TestAnAddressFluxListsIsNoLongerFormer(t *testing.T) {
	cfg, dir := testkit.RecoveryTestConfig(), t.TempDir()
	writeTestHistory(t, dir, cfg, []string{"192.0.2.11", "192.0.2.12", replaced})
	if err := UpdateHistory(dir, func(h *ClusterHistory) { h.Former = []string{"192.0.2.12", replaced} }); err != nil {
		t.Fatal(err)
	}
	if err := DropReturnedMembers(dir, []string{"192.0.2.11", replaced}); err != nil {
		t.Fatal(err)
	}
	h, err := ReadHistory(dir)
	if err != nil || !reflect.DeepEqual(h.Former, []string{"192.0.2.12"}) || len(h.Members) != 3 || h.SystemID != testkit.TestSystemID {
		t.Fatalf("%+v %v", h, err)
	}
	if got := rememberedHistory(cfg, h, testkit.TestSystemID, []string{"192.0.2.13"}).Former; !reflect.DeepEqual(got, h.Former) {
		t.Fatalf("remembering another member changed the record: %v", got)
	}
	if err := DropReturnedMembers(t.TempDir(), []string{replaced}); err != nil {
		t.Fatalf("a member without a history: %v", err)
	}
}
