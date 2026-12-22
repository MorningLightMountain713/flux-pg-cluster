package main

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestTheSourceIsDemotedToFollowTheTargetAndAnAbortUndoesIt(t *testing.T) {
	raw := `{"ttl":30,"pause":false,"postgresql":{"use_pg_rewind":true}}`
	demoted, changed, err := withStandbyCluster(raw, []string{"10.0.1.1", "10.0.1.2"}, 31000, "flux-moved-source")
	if err != nil || !changed {
		t.Fatalf("demotion %v %v", changed, err)
	}
	var root map[string]any
	_ = json.Unmarshal([]byte(demoted), &root)
	sc, _ := root["standby_cluster"].(map[string]any)
	if sc["host"] != "10.0.1.1,10.0.1.2" || sc["port"] != float64(31000) || sc["application_name"] != "flux-moved-source" ||
		root["ttl"] != float64(30) {
		t.Fatalf("demoted config %s", demoted)
	}
	if _, changed, _ := withStandbyCluster(demoted, []string{"10.0.1.1", "10.0.1.2"}, 31000, "flux-moved-source"); changed {
		t.Fatal("a second identical demotion must write nothing")
	}
	undone, changed, err := withoutStandbyCluster(demoted)
	if err != nil || !changed {
		t.Fatalf("abort %v %v", changed, err)
	}
	root = nil
	_ = json.Unmarshal([]byte(undone), &root)
	if _, ok := root["standby_cluster"]; ok || root["ttl"] != float64(30) {
		t.Fatalf("aborted config %s", undone)
	}
	if _, changed, _ := withoutStandbyCluster(undone); changed {
		t.Fatal("removing an absent standby_cluster must write nothing")
	}
}

func TestATargetIsPinnedToTheSourcesPrimaryAlone(t *testing.T) {
	raw := `{"standby_cluster":{"host":"10.0.0.1,10.0.0.2,10.0.0.3","port":5432,"application_name":"flux-move-t","create_replica_methods":["flux_move"]}}`
	pinned, changed, err := withStandbyHost(raw, "10.0.0.2")
	if err != nil || !changed {
		t.Fatalf("%v %v", changed, err)
	}
	var root map[string]any
	_ = json.Unmarshal([]byte(pinned), &root)
	sc := root["standby_cluster"].(map[string]any)
	if sc["host"] != "10.0.0.2" || sc["application_name"] != "flux-move-t" {
		t.Fatalf("pinned %s", pinned)
	}
	if _, _, err := withStandbyHost(`{"ttl":30}`, "10.0.0.2"); err == nil {
		t.Fatal("a cluster that is not a standby cannot be pinned")
	}
}

func TestLSNsCompareAsPositions(t *testing.T) {
	for _, c := range []struct {
		a, b string
		ge   bool
	}{{"0/5000060", "0/5000060", true}, {"1/0", "0/FFFFFFFF", true}, {"0/A0", "0/1A0", false}, {"2/10", "10/0", false}} {
		if got, err := lsnAtLeast(c.a, c.b); err != nil || got != c.ge {
			t.Errorf("%s >= %s: %v %v", c.a, c.b, got, err)
		}
	}
	if _, err := lsnAtLeast("x", "0/0"); err == nil {
		t.Fatal("a malformed LSN must fail")
	}
}

func TestACutoverResumesAfterItsLastRecordedStep(t *testing.T) {
	rec := moveRecord{Step: moveStepClaimed}
	for step, want := range map[string]bool{moveStepPinned: true, moveStepClaimed: true, moveStepDemoted: false, moveStepDone: false} {
		if got := moveStepReached(rec, step); got != want {
			t.Errorf("at %s, %s reached: %v", rec.Step, step, got)
		}
	}
	if moveStepReached(moveRecord{}, moveStepPinned) {
		t.Error("a cutover never started has reached nothing")
	}
	if moveStepReached(moveRecord{Step: moveStepPinning}, moveStepPinned) {
		t.Error("a cutover that stopped before the pin was followed pins again")
	}
	if moveStepReached(moveRecord{Step: moveStepAborted}, moveStepPinned) {
		t.Error("an aborted cutover starts again from the beginning")
	}
}

func TestTheSourcesScopeIsReadFromItsEtcd(t *testing.T) {
	scope, err := sourceScopeFromKeys(map[string]string{"/patroni/src-scope/config": "{}", "/patroni/src-scope/leader": "n",
		"/flux-pg/src-scope/upgrade": "{}"})
	if err != nil || scope != "src-scope" {
		t.Fatalf("%q %v", scope, err)
	}
	if _, err := sourceScopeFromKeys(map[string]string{"/patroni/a/config": "{}", "/patroni/b/config": "{}"}); err == nil {
		t.Fatal("two Patroni clusters must not be guessed between")
	}
}

func TestAStandbyClusterNeitherConvertsNorUpgrades(t *testing.T) {
	v := convertingView()
	v.StandbyCluster = true
	if act, _ := decideLayout(v); act != layoutNone {
		t.Fatalf("a standby cluster converted its layout: %q", act)
	}
	u := readyView("node-a", true)
	u.StandbyCluster = true
	if a, why := decideUpgrade(u); a != actNone || why == "" {
		t.Fatalf("a standby cluster began an upgrade: %q %q", a, why)
	}
}

func TestTheStandbyClusterIsReadFromPatronisConfig(t *testing.T) {
	for raw, want := range map[string]bool{
		`{"standby_cluster":{"host":"10.0.0.1","port":5432}}`: true,
		`{"ttl":30}`: false,
		``:           false,
	} {
		if got, err := standbyClusterIn(raw); err != nil || got != want {
			t.Errorf("%q: %v %v", raw, got, err)
		}
	}
	if _, err := standbyClusterIn("{"); err == nil {
		t.Fatal("an unreadable config must fail")
	}
}

func TestAFollowingTargetTracksTheSourcesMembers(t *testing.T) {
	raw := `{"standby_cluster":{"host":"10.0.0.1,10.0.0.2,10.0.0.3","port":5432}}`
	out, changed, err := followSourceHosts(raw, []string{"10.0.0.3", "10.0.0.1", "10.0.0.9"}, moveRecord{})
	if err != nil || !changed {
		t.Fatalf("%v %v", changed, err)
	}
	var root map[string]any
	_ = json.Unmarshal([]byte(out), &root)
	if root["standby_cluster"].(map[string]any)["host"] != "10.0.0.1,10.0.0.3,10.0.0.9" {
		t.Fatalf("hosts %s", out)
	}
	if _, changed, _ := followSourceHosts(out, []string{"10.0.0.9", "10.0.0.3", "10.0.0.1"}, moveRecord{}); changed {
		t.Fatal("the same members in another order must write nothing")
	}
	if _, changed, _ := followSourceHosts(raw, []string{"10.0.0.9"}, moveRecord{Step: moveStepPinned}); changed {
		t.Fatal("once the cutover pinned the host the agent leaves it")
	}
	if _, changed, _ := followSourceHosts(`{"ttl":30}`, []string{"10.0.0.9"}, moveRecord{}); changed {
		t.Fatal("a cluster no longer a standby is left alone")
	}
	if _, changed, _ := followSourceHosts(raw, nil, moveRecord{}); changed {
		t.Fatal("no source member known is no reason to drop them all")
	}
}

func TestAMovedSourceLearnsItsTargetFromItsOwnEtcd(t *testing.T) {
	raw := movedToValue("pg-target", 31000, 31001, 31002)
	to, ok, err := parseMovedTo(raw)
	if err != nil || !ok || to.App != "pg-target" || to.PGPort != 31000 || to.APIPort != 31001 || to.EtcdPort != 31002 {
		t.Fatalf("%+v %v %v", to, ok, err)
	}
	if _, ok, err := parseMovedTo(""); ok || err != nil {
		t.Fatalf("no move: %v %v", ok, err)
	}
	if _, _, err := parseMovedTo("{"); err == nil {
		t.Fatal("an unreadable record must fail")
	}
}

func TestAFollowerKeepsTheHostsItFollowsCurrent(t *testing.T) {
	raw := `{"standby_cluster":{"host":"10.1.0.1","port":31000}}`
	out, changed, err := withStandbyHosts(raw, []string{"10.1.0.2", "10.1.0.1"})
	if err != nil || !changed || !strings.Contains(out, `"host":"10.1.0.1,10.1.0.2"`) {
		t.Fatalf("%s %v %v", out, changed, err)
	}
	if _, changed, _ := withStandbyHosts(`{"ttl":30}`, []string{"10.1.0.2"}); changed {
		t.Fatal("a cluster that follows nothing is left alone")
	}
}
