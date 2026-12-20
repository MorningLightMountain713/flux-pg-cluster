package main

import (
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	"github.com/RunOnFlux/flux-pg-cluster/internal/patroni"
)

var leaderTestMembers = []etcdmgr.Member{
	{ID: "a1", Name: "node1", PeerURLs: "https://10.0.0.1:2380"},
	{ID: "b2", Name: "node2", PeerURLs: "https://10.0.0.2:2380"},
	{ID: "c3", Name: "node3", PeerURLs: "https://10.0.0.3:2380"},
}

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
	// Listed in reverse: the choice follows Patroni's member names, not etcd's order.
	members := []etcdmgr.Member{leaderTestMembers[2], leaderTestMembers[1], leaderTestMembers[0]}
	id, why := etcdLeaderTransferee(st, members, leaderTestCluster("leader", "quorum_standby", "replica"), "10.0.0.1")
	if id != "b2" {
		t.Fatalf("transferee %q (%s), want b2, the first healthy replica by name", id, why)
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
		"no member runs a healthy replica": {etcdmgr.Status{MemberID: "a1", LeaderID: "a1"}, leaderTestMembers,
			[]patroni.ClusterMember{
				{Name: "pg1", Host: "10.0.0.1", Role: "leader", State: "running"},
				{Name: "pg2", Host: "10.0.0.2", Role: "replica", State: "starting"},
				{Name: "pg3", Host: "10.0.0.3", Role: "replica", State: "stopped"},
			}},
		"the only replicas are learners or unstarted": {etcdmgr.Status{MemberID: "a1", LeaderID: "a1"},
			[]etcdmgr.Member{leaderTestMembers[0],
				{ID: "b2", Name: "node2", PeerURLs: "https://10.0.0.2:2380", IsLearner: true},
				{ID: "c3", PeerURLs: "https://10.0.0.3:2380", Unstarted: true}},
			leaderTestCluster("leader", "replica", "replica")},
		"no status": {etcdmgr.Status{}, leaderTestMembers, leaderTestCluster("leader", "replica", "replica")},
	}
	for name, c := range cases {
		if id, _ := etcdLeaderTransferee(c.st, c.members, c.cluster, "10.0.0.1"); id != "" {
			t.Errorf("%s: transferee %q, want none", name, id)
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
