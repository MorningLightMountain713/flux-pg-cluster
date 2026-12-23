package cycle

import (
	"testing"
	"time"
)

// behind is a replica of the running leader's cluster that has replayed less than the leader holds.
func behind(replay uint64, state string) replicaView {
	return replicaView{Role: "replica", ReplicationState: state, SystemID: "7", LeaderUp: true, LeaderSID: "7",
		Replay: replay, ReplayKnown: true, LeaderLSN: 1000, LeaderLSNKnown: true}
}

func TestAReplicaIsStuckOnlyAfterItsWindowWithoutReplaying(t *testing.T) {
	t0 := time.Unix(1_000_000, 0)
	v := behind(500, "")
	stuck, st := replicaStuck(v, stuckState{}, t0)
	if stuck || !st.Since.Equal(t0) {
		t.Fatalf("the first sighting only starts the clock: %v %+v", stuck, st)
	}
	if stuck, _ := replicaStuck(v, st, t0.Add(stuckReplicaAfter-time.Second)); stuck {
		t.Fatal("stuck before its window")
	}
	if stuck, _ := replicaStuck(v, st, t0.Add(stuckReplicaAfter)); !stuck {
		t.Fatal("not stuck after its window")
	}
}

func TestAReplicaStreamingWithoutReplayingIsStuck(t *testing.T) {
	// Its WAL receiver reconnects and reports streaming, but replay never moves (a timeline its leader does not have).
	t0 := time.Unix(1_000_000, 0)
	_, st := replicaStuck(behind(500, "streaming"), stuckState{}, t0)
	for i := 1; i <= 15; i++ {
		state := "streaming"
		if i%2 == 0 {
			state = "catchup"
		}
		var stuck bool
		stuck, st = replicaStuck(behind(500, state), st, t0.Add(time.Duration(i)*time.Minute))
		if stuck != (i == 15) {
			t.Fatalf("minute %d (%s): stuck %v", i, state, stuck)
		}
	}
}

func TestAReplicaThatReplaysStartsItsWindowAgain(t *testing.T) {
	t0 := time.Unix(1_000_000, 0)
	_, st := replicaStuck(behind(500, ""), stuckState{}, t0)
	stuck, st := replicaStuck(behind(600, ""), st, t0.Add(10*time.Minute))
	if stuck || !st.Since.Equal(t0.Add(10*time.Minute)) {
		t.Fatalf("replay moved: the window starts again (%v %+v)", stuck, st)
	}
	if stuck, _ := replicaStuck(behind(600, ""), st, t0.Add(20*time.Minute)); stuck {
		t.Fatal("stuck 10 minutes after it last replayed")
	}
}

func TestAReplicaWhosePostgresCannotStartIsStuckAfterItsWindow(t *testing.T) {
	// start failed: no position is known, so nothing moves.
	t0 := time.Unix(1_000_000, 0)
	v := replicaView{Role: "replica", SystemID: "7", LeaderUp: true, LeaderSID: "7", LeaderLSN: 1000, LeaderLSNKnown: true}
	_, st := replicaStuck(v, stuckState{}, t0)
	if stuck, _ := replicaStuck(v, st, t0.Add(stuckReplicaAfter)); !stuck {
		t.Fatal("a replica that cannot start is not stuck after its window")
	}
}

func TestOnlyAReplicaBehindARunningLeadersClusterIsStuck(t *testing.T) {
	t0 := time.Unix(1_000_000, 0)
	for name, v := range map[string]replicaView{
		"caught up":      behind(1000, ""),
		"primary":        {Role: "primary", SystemID: "7", LeaderUp: true, LeaderSID: "7"},
		"no leader":      {Role: "replica", SystemID: "7"},
		"other cluster":  {Role: "replica", SystemID: "8", LeaderUp: true, LeaderSID: "7"},
		"unknown system": {Role: "replica", LeaderUp: true, LeaderSID: "7"},
	} {
		stuck, st := replicaStuck(v, stuckState{Since: t0, Replay: 1000}, t0.Add(time.Hour))
		if stuck || !st.Since.IsZero() {
			t.Errorf("%s: never stuck, and the clock is cleared (%v %+v)", name, stuck, st)
		}
	}
}

func TestStuckStateSurvivesTheFile(t *testing.T) {
	st := stuckState{Since: time.Unix(1_000_000, 0), Replay: 123456}
	if got := parseStuckState(formatStuckState(st)); got != st {
		t.Fatalf("read back %+v, want %+v", got, st)
	}
	if got := parseStuckState("1000000\n"); !got.Since.Equal(time.Unix(1_000_000, 0)) || got.Replay != 0 {
		t.Fatalf("a file an earlier agent wrote: %+v", got)
	}
}
