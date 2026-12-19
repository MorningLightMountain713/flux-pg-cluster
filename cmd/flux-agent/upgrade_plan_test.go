package main

import "testing"

var trio = []string{"node-a", "node-b", "node-c"}

func readyView(me string, primary bool) upgradeView {
	adverts := map[string]memberAdvert{}
	for _, m := range trio {
		adverts[m] = memberAdvert{Majors: []string{"15", "18"}, DataMajor: "15", Target: "18"}
	}
	return upgradeView{Me: me, Plan: postgresMajorPlan{Run: "15", UpgradeTo: "18"}, Primary: primary,
		Healthy: true, Members: trio, Adverts: adverts, Acks: map[string]string{}}
}

func TestUpgradeBeginsOnlyOnAHealthyPrimaryWhoseMembersAllCarryTheTarget(t *testing.T) {
	if a, _ := decideUpgrade(readyView("node-a", true)); a != actBegin {
		t.Fatalf("a ready primary must begin, got %q", a)
	}
	if a, _ := decideUpgrade(readyView("node-b", false)); a != actNone {
		t.Fatalf("a replica never begins, got %q", a)
	}
	v := readyView("node-a", true)
	v.Healthy = false
	if a, why := decideUpgrade(v); a != actNone || why == "" {
		t.Fatalf("an unhealthy cluster must wait, got %q", a)
	}
	v = readyView("node-a", true)
	v.Adverts["node-c"] = memberAdvert{Majors: []string{"15"}, DataMajor: "15"}
	if a, _ := decideUpgrade(v); a != actNone {
		t.Fatalf("a member without the target major must hold the upgrade, got %q", a)
	}
	v = readyView("node-a", true)
	v.Adverts["node-c"] = memberAdvert{Majors: []string{"15", "18"}, DataMajor: "15"}
	if a, why := decideUpgrade(v); a != actNone || why == "" {
		t.Fatalf("a member whose spec does not yet name the target must hold the upgrade, got %q", a)
	}
	v = readyView("node-a", true)
	delete(v.Adverts, "node-b")
	if a, _ := decideUpgrade(v); a != actNone {
		t.Fatalf("a silent member must hold the upgrade, got %q", a)
	}
	v = readyView("node-a", true)
	v.Members, v.Adverts = []string{"node-a"}, map[string]memberAdvert{"node-a": {Majors: []string{"18"}, DataMajor: "15"}}
	if a, _ := decideUpgrade(v); a != actNone {
		t.Fatalf("a single member has no replica to keep the old data, got %q", a)
	}
	v = readyView("node-a", true)
	v.Plan.UpgradeTo = ""
	if a, _ := decideUpgrade(v); a != actNone {
		t.Fatalf("no requested upgrade, got %q", a)
	}
}

func TestTheLeaderShutsDownFirstAndReplicasStopOnceTheyHoldItsLastWrite(t *testing.T) {
	rec := &upgradeRecord{From: "15", To: "18", Leader: "node-a", Keep: "node-b", Step: stepStopping, Updated: 1000}
	lead := readyView("node-a", true)
	lead.Record, lead.Now = rec, 1001
	if a, _ := decideUpgrade(lead); a != actPause {
		t.Fatalf("the leader first pauses failover, got %q", a)
	}
	lead.DCSPaused = true
	if a, _ := decideUpgrade(lead); a != actNone {
		t.Fatalf("the leader shuts down only once every replica reports the pause, got %q", a)
	}
	for _, m := range []string{"node-b", "node-c"} {
		v := readyView(m, false)
		v.Record = rec
		if a, _ := decideUpgrade(v); a != actNone {
			t.Fatalf("%s acknowledges the pause only once its Patroni reports it, got %q", m, a)
		}
		v.FailoverHeld = true
		if a, _ := decideUpgrade(v); a != actAckPaused {
			t.Fatalf("%s: got %q", m, a)
		}
		v.Acks[m] = "paused"
		if a, _ := decideUpgrade(v); a != actNone {
			t.Fatalf("%s keeps streaming until the leader records StopLSN, got %q", m, a)
		}
		lead.Acks[m] = "paused"
	}
	if a, _ := decideUpgrade(lead); a != actSeal {
		t.Fatalf("got %q", a)
	}
	sealed := *rec
	sealed.StopLSN = "0/3000028"
	replica := readyView("node-c", false)
	replica.Record, replica.Acks["node-c"] = &sealed, "paused"
	if a, _ := decideUpgrade(replica); a != actStopSelf {
		t.Fatalf("a replica stops once the leader recorded StopLSN, got %q", a)
	}
	lead.Record = &sealed
	lead.Acks["node-b"] = "stopped"
	if a, _ := decideUpgrade(lead); a != actNone {
		t.Fatalf("the leader links only once every replica stopped, got %q", a)
	}
	lead.Now = sealed.Updated + stopTimeout + 1
	if a, _ := decideUpgrade(lead); a != actAbort {
		t.Fatalf("a replica that never stops aborts the upgrade, got %q", a)
	}
	lead.Now = sealed.Updated + 1
	lead.Acks["node-c"] = "behind"
	if a, _ := decideUpgrade(lead); a != actAbort {
		t.Fatalf("a replica that cannot replay StopLSN aborts the upgrade at once, got %q", a)
	}
	lead.Acks["node-c"] = "stopped"
	if a, _ := decideUpgrade(lead); a != actUpgrade {
		t.Fatalf("got %q", a)
	}
}

func TestTheKeptReplicaReclonesLast(t *testing.T) {
	rec := &upgradeRecord{From: "15", To: "18", Leader: "node-a", Keep: "node-b", Step: stepRecloning}
	keep := readyView("node-b", false)
	keep.Record = rec
	if a, why := decideUpgrade(keep); a != actNone || why == "" {
		t.Fatalf("the kept replica holds the old data while another replica has not recloned, got %q", a)
	}
	other := readyView("node-c", false)
	other.Record = rec
	if a, _ := decideUpgrade(other); a != actRecloneSelf {
		t.Fatalf("got %q", a)
	}
	keep.Acks["node-c"] = "recloned"
	if a, _ := decideUpgrade(keep); a != actRecloneSelf {
		t.Fatalf("got %q", a)
	}
	lead := readyView("node-a", true)
	lead.Record = rec
	lead.Acks = map[string]string{"node-b": "recloned"}
	if a, _ := decideUpgrade(lead); a != actNone {
		t.Fatalf("the leader finishes only once every replica recloned, got %q", a)
	}
	lead.Acks["node-c"] = "recloned"
	if a, _ := decideUpgrade(lead); a != actFinish {
		t.Fatalf("got %q", a)
	}
}

func TestAnAbortedUpgradeRestartsTheOldMajorAndAFailedOneStartsNothing(t *testing.T) {
	for _, m := range trio {
		v := readyView(m, m == "node-a")
		v.Record = &upgradeRecord{Leader: "node-a", Step: stepAborted}
		if a, _ := decideUpgrade(v); a != actStartOld {
			t.Fatalf("%s: got %q", m, a)
		}
		v.Acks[m] = "aborted"
		if a, _ := decideUpgrade(v); a != actNone {
			t.Fatalf("%s restarts once, got %q", m, a)
		}
		v.Record = &upgradeRecord{Leader: "node-a", Step: stepFailed, Error: "link interrupted"}
		if a, why := decideUpgrade(v); a != actNone || why == "" {
			t.Fatalf("%s: a failed upgrade starts nothing, got %q", m, a)
		}
	}
}

func TestKeptReplicaIsAgreed(t *testing.T) {
	if got := keptReplica([]string{"node-c", "node-a", "node-b"}, "node-a"); got != "node-b" {
		t.Fatalf("got %q", got)
	}
	if got := keptReplica([]string{"node-a"}, "node-a"); got != "" {
		t.Fatalf("got %q", got)
	}
}

func TestAnAbortedUpgradeIsRetriedAfterItsBackoff(t *testing.T) {
	v := readyView("node-a", true)
	v.Record = &upgradeRecord{Leader: "node-a", Step: stepAborted, Updated: 1000}
	for _, m := range trio {
		v.Acks[m] = "aborted"
	}
	v.Now = 1000 + abortedRetryAfter - 1
	if a, _ := decideUpgrade(v); a != actNone {
		t.Fatalf("too soon, got %q", a)
	}
	v.Now = 1000 + abortedRetryAfter + 1
	if a, _ := decideUpgrade(v); a != actBegin {
		t.Fatalf("after the backoff the primary begins again, got %q", a)
	}
}

func TestPatroniIsHeldWhileTheLeaderUpgrades(t *testing.T) {
	for step, want := range map[upgradeStep][2]bool{ // leader, replica
		stepStopping:  {false, false},
		stepUpgrading: {false, false},
		stepStarting:  {true, false},
		stepRecloning: {true, true},
		stepDone:      {true, true},
		stepAborted:   {true, true},
		stepFailed:    {false, false},
	} {
		r := &upgradeRecord{Leader: "node-a", Step: step}
		if got := patroniMayStart(r, "node-a"); got != want[0] {
			t.Errorf("%s leader: %v", step, got)
		}
		if got := patroniMayStart(r, "node-b"); got != want[1] {
			t.Errorf("%s replica: %v", step, got)
		}
	}
	if !patroniMayStart(nil, "node-a") {
		t.Error("no upgrade holds nothing")
	}
}

func TestLSNsCompareAcrossTheirHighWord(t *testing.T) {
	for _, c := range []struct {
		lsn, target string
		want        bool
	}{
		{"0/3000028", "0/3000028", true},
		{"0/30000A0", "0/3000028", true},
		{"0/2FFFFFF", "0/3000028", false},
		{"1/0", "0/FFFFFFFF", true},
		{"0/FFFFFFFF", "1/0", false},
	} {
		got, err := lsnAtLeast(c.lsn, c.target)
		if err != nil || got != c.want {
			t.Errorf("%s >= %s: %v %v", c.lsn, c.target, got, err)
		}
	}
	if _, err := lsnAtLeast("", "0/1"); err == nil {
		t.Error("an empty LSN must not compare")
	}
}

func TestUpgradeWaitsForEveryMemberToLeaveTheRoot(t *testing.T) {
	v := readyView("node-a", true)
	a := v.Adverts["node-c"]
	a.RootLayout = true
	v.Adverts["node-c"] = a
	if act, why := decideUpgrade(v); act != actNone || why == "" {
		t.Fatalf("began while node-c's data is at the root, got %q", act)
	}
}
