package main

import (
	"testing"
	"time"
)

func TestAReplicaIsStuckOnlyAfterItsWindowWhileItsLeaderRuns(t *testing.T) {
	base := replicaView{Role: "replica", ReplicationState: "", SystemID: "7", LeaderUp: true, LeaderSID: "7"}
	t0 := time.Unix(1_000_000, 0)
	stuck, since := replicaStuck(base, time.Time{}, t0)
	if stuck || !since.Equal(t0) {
		t.Fatalf("the first sighting only starts the clock: %v %v", stuck, since)
	}
	if stuck, _ := replicaStuck(base, since, t0.Add(stuckReplicaAfter-time.Second)); stuck {
		t.Fatal("stuck before its window")
	}
	if stuck, _ := replicaStuck(base, since, t0.Add(stuckReplicaAfter)); !stuck {
		t.Fatal("not stuck after its window")
	}
	catching := base
	catching.ReplicationState = "catchup"
	if stuck, _ := replicaStuck(catching, since, t0.Add(stuckReplicaAfter)); !stuck {
		t.Fatal("a receiver that never reaches streaming is stuck after its window")
	}
	for name, v := range map[string]replicaView{
		"streaming":      {Role: "replica", ReplicationState: "streaming", SystemID: "7", LeaderUp: true, LeaderSID: "7"},
		"primary":        {Role: "primary", SystemID: "7", LeaderUp: true, LeaderSID: "7"},
		"no leader":      {Role: "replica", SystemID: "7"},
		"other cluster":  {Role: "replica", SystemID: "8", LeaderUp: true, LeaderSID: "7"},
		"unknown system": {Role: "replica", LeaderUp: true, LeaderSID: "7"},
	} {
		stuck, since := replicaStuck(v, t0, t0.Add(time.Hour))
		if stuck || !since.IsZero() {
			t.Errorf("%s: a member that is not a waiting replica of a running leader's cluster is never stuck (%v %v)", name, stuck, since)
		}
	}
}
