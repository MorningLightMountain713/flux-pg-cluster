package main

import (
	"strings"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
)

func leaderPuts(holders ...string) []etcdmgr.KeyEvent {
	var events []etcdmgr.KeyEvent
	for i, h := range holders {
		if h == "-" {
			events = append(events, etcdmgr.KeyEvent{Rev: int64(i + 1), Delete: true})
			continue
		}
		events = append(events, etcdmgr.KeyEvent{Rev: int64(i + 1), Value: h})
	}
	return events
}

// The events are the leader key's versions since /sync was last written.
func TestWhoTookTheLeaderKeyAfterSyncWasWritten(t *testing.T) {
	for _, c := range []struct {
		holders []string
		want    string
	}{
		{[]string{"-", "b", "-", "a"}, "b"},           // b took it, then this member's present hold
		{[]string{"-", "b", "-", "a", "-", "a"}, "b"}, // a hold of this member's own in between changes nothing: a refused attempt
		{[]string{"-", "b", "-", "c", "-", "a"}, "c"}, // the last other member to take it
		{[]string{"-", "a"}, ""},                      // this member alone
		{[]string{"a", "-", "a", "-", "a"}, ""},
		{nil, ""},            // no version since: etcd has none, or none was written
		{[]string{"-"}, ""},  // only the key's end
		{[]string{"b"}, "b"}, // the key is another's now
	} {
		if got := tookKeySince(leaderPuts(c.holders...), "a"); got != c.want {
			t.Errorf("holders %v: %q took it since, want %q", c.holders, got, c.want)
		}
	}
}

func TestThePatroniSyncKeyIsRead(t *testing.T) {
	state, ok := parseSyncState(`{"leader":"a","sync_standby":"b, c","quorum":1}`)
	if !ok || state.Leader != "a" || strings.Join(state.Voters, " ") != "b c" || state.Quorum != 1 {
		t.Fatalf("%+v %v", state, ok)
	}
	state, ok = parseSyncState(`{"leader":"a","sync_standby":null,"quorum":0}`)
	if !ok || len(state.Voters) != 0 {
		t.Fatalf("no members: %+v %v", state, ok)
	}
	for _, raw := range []string{"", "  ", "not json"} {
		if _, ok := parseSyncState(raw); ok {
			t.Errorf("%q was read as a sync key", raw)
		}
	}
}

func TestAMemberAfterWhoseSyncAnotherTookTheKeyDoesNotPromoteOnItsOwnWord(t *testing.T) {
	sync := syncState{Leader: "a", Voters: []string{"b", "c"}, Quorum: 1}
	mine := walAt{Timeline: 2, LSN: 0x4035FD0}
	level := walAt{Timeline: 2, LSN: 0x4035FD0}
	behind := walAt{Timeline: 2, LSN: 0x4000000}
	ahead := walAt{Timeline: 3, LSN: 0x403BA80}
	for _, c := range []struct {
		name      string
		state     syncState
		held      string
		mineKnown bool
		answers   []peerAnswer
		refused   string // a part of the reason; "" for a promotion that goes on
	}{
		{"nobody took the key since: the leader /sync means", sync, "", true, nil, ""},
		{"/sync names another leader: Patroni asked for the votes", syncState{Leader: "b", Voters: []string{"a", "c"}, Quorum: 1}, "b", true, nil, ""},
		{"b took the key since and nobody answers", sync, "b", true, nil, "needs the answer of b or of 1 of b, c, and has 0"},
		{"b took the key since and answers from further on", sync, "b", true, []peerAnswer{{"b", ahead}}, "b is further on"},
		{"b took the key since and c answers from further on", sync, "b", true, []peerAnswer{{"c", ahead}}, "c is further on"},
		{"b took the key since and answers with nothing later", sync, "b", true, []peerAnswer{{"b", level}}, ""},
		{"b took the key since, c answers with nothing later", sync, "b", true, []peerAnswer{{"c", behind}}, ""},
		{"b took the key since, a member outside /sync answers", sync, "b", true, []peerAnswer{{"d", behind}}, "has 0"},
		{"own position unreadable", sync, "b", false, []peerAnswer{{"c", behind}}, "own WAL position is unreadable"},
		{"a quorum of two, one answer", syncState{Leader: "a", Voters: []string{"b", "c", "d"}, Quorum: 2}, "b", true, []peerAnswer{{"c", level}}, "of 2 of b, c, d, and has 1"},
		{"a quorum of two, two answers", syncState{Leader: "a", Voters: []string{"b", "c", "d"}, Quorum: 2}, "b", true, []peerAnswer{{"c", level}, {"d", behind}}, ""},
		{"a quorum of two, the member that led answers", syncState{Leader: "a", Voters: []string{"b", "c", "d"}, Quorum: 2}, "b", true, []peerAnswer{{"b", level}}, ""},
		{"/sync has no members: one answer is still needed", syncState{Leader: "a"}, "b", true, nil, "has 0"},
		{"/sync has no members, the member that led answers", syncState{Leader: "a"}, "b", true, []peerAnswer{{"b", level}}, ""},
	} {
		got := promotionAloneRefused("a", c.state, c.held, mine, c.mineKnown, c.answers)
		if (got == "") != (c.refused == "") || !strings.Contains(got, c.refused) {
			t.Errorf("%s: %q, want %q", c.name, got, c.refused)
		}
	}
}
