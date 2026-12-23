package placement

import (
	"errors"
	"reflect"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	"github.com/RunOnFlux/flux-pg-cluster/internal/patroni"
)

var leaderTestMembers = []etcdmgr.Member{
	{ID: "a1", Name: "node1", PeerURLs: "https://10.0.0.1:2380"},
	{ID: "b2", Name: "node2", PeerURLs: "https://10.0.0.2:2380"},
	{ID: "c3", Name: "node3", PeerURLs: "https://10.0.0.3:2380"},
}

// allFollow is every test member answering with this member as its leader.
var allFollow = map[string]bool{"a1": true, "b2": true, "c3": true}

func leaderTestCluster(roles ...string) []patroni.ClusterMember {
	out := []patroni.ClusterMember{}
	for i, r := range roles {
		name := []string{"pg1", "pg2", "pg3"}[i]
		host := []string{"10.0.0.1", "10.0.0.2", "10.0.0.3"}[i]
		state := "streaming"
		if r == "leader" {
			state = "running"
		}
		out = append(out, patroni.ClusterMember{Name: name, Host: host, Role: r, State: state})
	}
	return out
}

func TestEtcdLeadershipLeavesAMemberThatIsAlsoThePrimary(t *testing.T) {
	st := etcdmgr.Status{MemberID: "a1", LeaderID: "a1"}
	// Listed in reverse: the order follows names, not etcd's listing.
	members := []etcdmgr.Member{leaderTestMembers[2], leaderTestMembers[1], leaderTestMembers[0]}
	ids, why := etcdLeaderTransferees(st, members, allFollow, leaderTestCluster("leader", "quorum_standby", "replica"), "10.0.0.1")
	if !reflect.DeepEqual(ids, []string{"b2", "c3"}) {
		t.Fatalf("transferees %q (%s), want b2 then c3", ids, why)
	}
}

func TestEtcdLeadershipGoesToAnyStartedVoterWhileNoReplicaStreams(t *testing.T) {
	// Just after a promotion: the other replicas are still reconnecting.
	st := etcdmgr.Status{MemberID: "a1", LeaderID: "a1"}
	cluster := []patroni.ClusterMember{
		{Name: "pg1", Host: "10.0.0.1", Role: "leader", State: "running"},
		{Name: "pg2", Host: "10.0.0.2", Role: "replica", State: "starting"},
		{Name: "pg3", Host: "10.0.0.3", Role: "replica", State: "streaming"},
	}
	ids, why := etcdLeaderTransferees(st, leaderTestMembers, allFollow, cluster, "10.0.0.1")
	if !reflect.DeepEqual(ids, []string{"c3", "b2"}) {
		t.Fatalf("transferees %q (%s), want the streaming replica's c3, then b2", ids, why)
	}
	ids, _ = etcdLeaderTransferees(st, leaderTestMembers, allFollow, cluster[:1], "10.0.0.1")
	if !reflect.DeepEqual(ids, []string{"b2", "c3"}) {
		t.Fatalf("transferees %q with no replica listed, want every other started voter", ids)
	}
}

func TestEtcdLeadershipStaysWhereThereIsNothingToFix(t *testing.T) {
	cases := map[string]struct {
		st      etcdmgr.Status
		members []etcdmgr.Member
		cluster []patroni.ClusterMember
	}{
		"another member's etcd leads": {etcdmgr.Status{MemberID: "a1", LeaderID: "b2"}, leaderTestMembers,
			leaderTestCluster("leader", "replica", "replica")},
		"this member is a replica": {etcdmgr.Status{MemberID: "a1", LeaderID: "a1"}, leaderTestMembers,
			leaderTestCluster("replica", "leader", "replica")},
		"the only replicas are learners or unstarted": {etcdmgr.Status{MemberID: "a1", LeaderID: "a1"},
			[]etcdmgr.Member{leaderTestMembers[0],
				{ID: "b2", Name: "node2", PeerURLs: "https://10.0.0.2:2380", IsLearner: true},
				{ID: "c3", PeerURLs: "https://10.0.0.3:2380", Unstarted: true}},
			leaderTestCluster("leader", "replica", "replica")},
		"no status": {etcdmgr.Status{}, leaderTestMembers, leaderTestCluster("leader", "replica", "replica")},
	}
	for name, c := range cases {
		if ids, _ := etcdLeaderTransferees(c.st, c.members, allFollow, c.cluster, "10.0.0.1"); len(ids) != 0 {
			t.Errorf("%s: transferees %q, want none", name, ids)
		}
	}
}

func TestEtcdStatusIsReadInMemberListForm(t *testing.T) {
	st, err := etcdmgr.ParseStatus(`[{"Endpoint":"https://127.0.0.1:2379","Status":{"header":{"cluster_id":1,"member_id":11141120,"revision":9},"leader":200,"raftTerm":3}}]`)
	if err != nil || st.MemberID != "aa0000" || st.LeaderID != "c8" {
		t.Fatalf("status %+v, %v; want member aa0000, leader c8", st, err)
	}
	if _, err := etcdmgr.ParseStatus(`[]`); err == nil {
		t.Fatal("a status without a member was accepted")
	}
}

func TestPeerHostReadsTheFirstPeerURL(t *testing.T) {
	for in, want := range map[string]string{
		"https://10.0.0.2:2380":                       "10.0.0.2",
		"https://10.0.0.2:2380,https://10.9.0.2:2380": "10.0.0.2",
		"http://[fd00::2]:2380":                       "fd00::2",
		"":                                            "",
	} {
		if got := peerHost(in); got != want {
			t.Errorf("peerHost(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestEtcdLeadershipGoesToTheFirstMemberThatTakesIt(t *testing.T) {
	var offered []string
	got := moveToFirstTaker([]string{"b2", "c3", "d4"}, func(id string) error {
		offered = append(offered, id)
		if id == "b2" {
			return errors.New("etcdserver: bad leader transferee")
		}
		return nil
	})
	if got != "c3" || !reflect.DeepEqual(offered, []string{"b2", "c3"}) {
		t.Fatalf("moved to %q after offering %q, want c3 after b2 refused", got, offered)
	}
	if got := moveToFirstTaker([]string{"b2"}, func(string) error { return errors.New("down") }); got != "" {
		t.Fatalf("moved to %q although every member refused", got)
	}
}

func TestEtcdLeadershipGoesOnlyToAMemberSeenFollowingThisOne(t *testing.T) {
	// Just after a promotion: the old primary's member is dead, the other
	// replica is still reconnecting, so neither is a healthy Patroni replica.
	st := etcdmgr.Status{MemberID: "b2", LeaderID: "b2"}
	cluster := []patroni.ClusterMember{
		{Name: "pg2", Host: "10.0.0.2", Role: "leader", State: "running"},
		{Name: "pg3", Host: "10.0.0.3", Role: "replica", State: "starting"},
	}
	ids, why := etcdLeaderTransferees(st, leaderTestMembers, map[string]bool{"c3": true}, cluster, "10.0.0.2")
	if !reflect.DeepEqual(ids, []string{"c3"}) {
		t.Fatalf("transferees %q (%s), want only c3, the member seen following", ids, why)
	}
	if ids, why := etcdLeaderTransferees(st, leaderTestMembers, nil, cluster, "10.0.0.2"); len(ids) != 0 || why == "" {
		t.Fatalf("transferees %q (%q) with no member seen following, want none and a reason", ids, why)
	}
}

// Values read from a running cluster: Patroni's /sync key and the primary's
// pg_stat_replication rows as `psql -At` prints them.
const (
	syncSettledFixture = `{"leader":"node-172-21-0-11","quorum":1,"sync_standby":"node-172-21-0-10,node-172-21-0-12"}`
	replicationFixture = "node-172-21-0-12|streaming|quorum\nnode-172-21-0-10|streaming|quorum"
)

func TestEtcdLeadershipWaitsForPatronisQuorumToSettle(t *testing.T) {
	cases := []struct {
		name, sync, leader, rows string
		settled                  bool
	}{
		{"every listed member streams", syncSettledFixture, "node-172-21-0-11", replicationFixture, true},
		{"a listed member does not stream", syncSettledFixture, "node-172-21-0-11",
			"node-172-21-0-12|streaming|quorum\nnode-172-21-0-10|catchup|potential", false},
		{"a listed member is gone", syncSettledFixture, "node-172-21-0-11", "node-172-21-0-12|streaming|quorum", false},
		{"/sync still names the old leader", `{"leader":"node-172-21-0-10","quorum":1,"sync_standby":"node-172-21-0-12"}`,
			"node-172-21-0-11", replicationFixture, false},
		{"quorum reduced to none", `{"leader":"node-172-21-0-11","quorum":0,"sync_standby":null}`, "node-172-21-0-11", "", true},
		{"no synchronous mode", "", "node-172-21-0-11", "", true},
	}
	for _, c := range cases {
		if got, why := quorumSettled(c.sync, c.leader, c.rows); got != c.settled {
			t.Errorf("%s: settled %v (%s), want %v", c.name, got, why, c.settled)
		}
	}
}
