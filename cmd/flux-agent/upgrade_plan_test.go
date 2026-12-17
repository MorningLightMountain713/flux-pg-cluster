package main

import "testing"

var trio = []string{"node-a", "node-b", "node-c"}

func readyView(me string, primary bool) upgradeView {
	adverts := map[string]memberAdvert{}
	for _, m := range trio {
		adverts[m] = memberAdvert{Majors: []string{"15", "18"}, DataMajor: "15"}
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

func TestUpgradeStopsReplicasBeforeTheLeaderLinks(t *testing.T) {
	rec := &upgradeRecord{From: "15", To: "18", Leader: "node-a", Keep: "node-b", Step: stepStopping}
	for _, m := range []string{"node-b", "node-c"} {
		v := readyView(m, false)
		v.Record = rec
		if a, _ := decideUpgrade(v); a != actStopSelf {
			t.Fatalf("%s must stop, got %q", m, a)
		}
	}
	v := readyView("node-a", true)
	v.Record = rec
	v.Acks["node-b"] = "stopped"
	if a, _ := decideUpgrade(v); a != actNone {
		t.Fatalf("the leader links only once every replica stopped, got %q", a)
	}
	v.Acks["node-c"] = "stopped"
	if a, _ := decideUpgrade(v); a != actUpgrade {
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
