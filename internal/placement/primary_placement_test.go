package placement

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	"github.com/RunOnFlux/flux-pg-cluster/internal/patroni"
)

// cluster is a view from primary me with every link measured by both ends.
func cluster(me string, links map[[2]string]int) primaryView {
	v := primaryView{Me: me, NodeCount: 1, RTT: map[string]map[string]int{}, Clients: map[string]int{}}
	seen := map[string]bool{}
	for l := range links {
		for _, m := range l {
			if !seen[m] {
				seen[m] = true
				v.Members = append(v.Members, m)
				v.RTT[m] = map[string]int{}
			}
		}
	}
	for l, ms := range links {
		v.RTT[l[0]][l[1]], v.RTT[l[1]][l[0]] = ms, ms
	}
	return v
}

// betterPlaced is one view's verdict: the commit gain, and clients that do not keep the primary.
func (v primaryView) betterPlaced() (better bool, here, there int) {
	gain, here, there := v.commitGain()
	if !gain || v.clientsKeep() != "" {
		return false, here, 0
	}
	return true, here, there
}

func overseas(me string) primaryView {
	return cluster(me, map[[2]string]int{{"a", "b"}: 20, {"a", "c"}: 165, {"b", "c"}: 180})
}

func TestAPrimaryFarFromTheOthersIsWorsePlaced(t *testing.T) {
	better, here, there := overseas("c").betterPlaced()
	if !better || here != 165 || there != 20 {
		t.Fatalf("better %v, here %d, there %d; want true, 165, 20", better, here, there)
	}
	for _, me := range []string{"a", "b"} {
		if better, _, _ := overseas(me).betterPlaced(); better {
			t.Errorf("%s would hand over", me)
		}
	}
}

func TestWhatKeepsAPrimary(t *testing.T) {
	for name, change := range map[string]func(v *primaryView){
		"a gain under 50 ms": func(v *primaryView) {
			*v = cluster("c", map[[2]string]int{{"a", "b"}: 5, {"a", "c"}: 54, {"b", "c"}: 60})
		},
		"a gain under twice": func(v *primaryView) {
			*v = cluster("c", map[[2]string]int{{"a", "b"}: 90, {"a", "c"}: 165, {"b", "c"}: 180})
		},
		"one other member as far": func(v *primaryView) {
			*v = cluster("c", map[[2]string]int{{"a", "b"}: 20, {"a", "c"}: 165, {"b", "c"}: 180, {"a", "d"}: 160,
				{"b", "d"}: 170, {"c", "d"}: 200})
		},
		// It could be this primary's near neighbour.
		"a link nobody measured": func(v *primaryView) { delete(v.RTT["a"], "c"); delete(v.RTT["c"], "a") },
		"its clients are here":   func(v *primaryView) { v.Clients["c"] = 2; v.Clients["a"] = 1 },
		"unknown clients":        func(v *primaryView) { v.Elsewhere = 1 },
		"two replicas needed":    func(v *primaryView) { v.NodeCount = 2 },
		"two members": func(v *primaryView) {
			*v = cluster("c", map[[2]string]int{{"a", "c"}: 165})
		},
	} {
		v := overseas("c")
		change(&v)
		if better, _, _ := v.betterPlaced(); better {
			t.Errorf("%s: would hand over", name)
		}
	}
}

func TestWhatDoesNotKeepAPrimary(t *testing.T) {
	for name, change := range map[string]func(v *primaryView){
		"a client beside every member": func(v *primaryView) { v.Clients = map[string]int{"a": 5, "b": 5, "c": 5} },
		"clients near the others":      func(v *primaryView) { v.Clients = map[string]int{"a": 1}; v.Elsewhere = 1 },
		"one end measured a link":      func(v *primaryView) { delete(v.RTT["a"], "b") },
		"a busy uplink at one end":     func(v *primaryView) { v.RTT["a"]["b"] = 400 },
	} {
		v := overseas("c")
		change(&v)
		if better, here, there := v.betterPlaced(); !better || here != 165 || there != 20 {
			t.Errorf("%s: better %v, here %d, there %d; want true, 165, 20", name, better, here, there)
		}
	}
}

func TestTheHold(t *testing.T) {
	const hold, gap = time.Hour, 4 * time.Minute
	start := time.Unix(1_800_000_000, 0)
	with := func(clients map[string]int) placementCheck {
		v := overseas("c")
		v.Clients = clients
		return placementCheck{known: true, gain: true, here: 165, there: 20, view: v}
	}
	yes, no, unknown := with(nil), placementCheck{known: true}, placementCheck{}
	// One client beside the primary and one near the others, the second there with a third or without.
	thin, full := with(map[string]int{"c": 1, "a": 1}), with(map[string]int{"c": 1, "a": 2})
	if thin.view.clientsKeep() == "" || full.view.clientsKeep() != "" {
		t.Fatal("the two client checks do not differ: the cases below prove nothing")
	}
	pick := func(first bool, a, b placementCheck) placementCheck {
		if first {
			return a
		}
		return b
	}
	for name, c := range map[string]struct {
		at   func(minute int) placementCheck
		want int
	}{
		"always":                      {func(int) placementCheck { return yes }, 60},
		"never":                       {func(int) placementCheck { return no }, -1},
		"one check without the gain":  {func(m int) placementCheck { return pick(m == 30, no, yes) }, 91},
		"every fourth could not tell": {func(m int) placementCheck { return pick(m%4 == 3, unknown, yes) }, 60},
		"not due on one that can't":   {func(m int) placementCheck { return pick(m == 60, unknown, yes) }, 61},
		"ten minutes without an answer": {func(m int) placementCheck {
			return pick(m >= 30 && m < 40, unknown, yes)
		}, 100},
		"a client there at every second check":  {func(m int) placementCheck { return pick(m%2 == 0, thin, full) }, 60},
		"that client there at one check in ten": {func(m int) placementCheck { return pick(m%10 == 0, full, thin) }, -1},
		"its clients here, then gone":           {func(m int) placementCheck { return pick(m <= 60, thin, yes) }, 121},
	} {
		var h PlacementHold
		got := -1
		for m := range 200 {
			if h.observe(start.Add(time.Duration(m)*time.Minute), c.at(m), hold, gap) {
				got = m
				break
			}
		}
		if got != c.want {
			t.Errorf("%s: due after %d minutes, want %d", name, got, c.want)
		}
	}
}

func TestTheLookAfterTheSegmentIsFilled(t *testing.T) {
	yes, no, unknown := placementCheck{known: true, gain: true, here: 165, there: 20}, placementCheck{known: true}, placementCheck{}
	for name, c := range map[string]struct {
		checks []placementCheck
		goes   bool
		asked  int
	}{
		"the gain is still there":          {[]placementCheck{yes}, true, 1},
		"the gain is gone":                 {[]placementCheck{no, yes}, false, 1},
		"two checks cannot tell, then yes": {[]placementCheck{unknown, unknown, yes}, true, 3},
		"cannot tell, then gone":           {[]placementCheck{unknown, no}, false, 2},
		"never readable":                   {[]placementCheck{unknown}, false, 4},
	} {
		asked, pauses := 0, 0
		got, why := confirmGain(func() placementCheck {
			asked++
			return c.checks[min(asked, len(c.checks))-1]
		}, func(time.Duration) { pauses++ }, 4)
		if (why == "") != c.goes || asked != c.asked || (c.goes && !got.gain) {
			t.Errorf("%s: goes %v (%q) after %d checks, want %v after %d", name, why == "", why, asked, c.goes, c.asked)
		}
	}
}

// walSegment is a primary's current segment and its slowest replica, moved by fillSegment's queries.
type walSegment struct {
	at, flushed, size int64
	perSleep          int64 // what the replica receives while fillSegment waits
	most              int64 // the furthest the replica was behind when more was written
	err               error
}

func (w *walSegment) sql(q string) (string, error) {
	if w.err != nil {
		return "", w.err
	}
	if n, ok := strings.CutPrefix(q, "SELECT pg_logical_emit_message(true, 'flux-agent', repeat('x', "); ok {
		w.most = max(w.most, w.at-w.flushed)
		size, _ := strconv.ParseInt(strings.TrimSuffix(n, "))"), 10, 64)
		w.at += size + 56 // the record's own header
		return "", nil
	}
	return fmt.Sprintf("%d|%d", w.size-w.at%w.size, w.at-w.flushed), nil
}

func (w *walSegment) sleep(time.Duration) { w.flushed = min(w.at, w.flushed+w.perSleep) }

func TestFillSegmentUsesTheSegmentUpAtTheReplicasPace(t *testing.T) {
	const size = 16 << 20
	for _, start := range []int64{5 * size, 5*size + size/2, 6*size - segmentLeft - 1, 6*size - segmentLeft, 6*size - 10} {
		w := &walSegment{at: start, flushed: start, size: size, perSleep: 20 << 10}
		if err := fillSegment(context.Background(), w.sql, w.sleep); err != nil {
			t.Fatal(err)
		}
		if w.at/size != start/size {
			t.Errorf("from %d: ran into the next segment, whose whole rest would be sent", start%size)
		}
		if left := size - w.at%size; left > segmentLeft {
			t.Errorf("from %d: %d bytes left", start%size, left)
		}
		if behind := max(w.most, w.at-w.flushed); behind > 2*segmentPiece+200 {
			t.Errorf("from %d: the replica was %d bytes behind", start%size, behind)
		}
	}
	w := &walSegment{at: 5 * size, size: size, err: errors.New("gone")}
	if err := fillSegment(context.Background(), w.sql, w.sleep); err == nil {
		t.Error("a query that fails is not reported")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := fillSegment(ctx, (&walSegment{size: size}).sql, w.sleep); err == nil {
		t.Error("goes on after its time")
	}
}

func TestAHandOverIsDueOncePerInterval(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	for record, want := range map[string]bool{
		"": true, "c@1799913600": true, "c@1799913601": false, "c@1800000000": false, "c@1800003600": false,
		"c@1900000000": true, "garbage": true,
	} {
		if got := placementDue(record, now, 24*time.Hour); got != want {
			t.Errorf("%q: %v, want %v", record, got, want)
		}
	}
}

// A primary handed over never comes back while the links only vary, however
// long they do.
func TestNoisyLinksDoNotMoveThePrimaryBack(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	noisy := func(ms int) int { return max(1, ms+int(float64(ms)*0.4*(2*r.Float64()-1))) }
	me, moves := "c", 0
	var h PlacementHold
	start := time.Unix(1_800_000_000, 0)
	last := ""
	for i := range 30 * 24 * 60 {
		now := start.Add(time.Duration(i) * time.Minute)
		v := cluster(me, map[[2]string]int{{"a", "b"}: noisy(20), {"a", "c"}: noisy(165), {"b", "c"}: noisy(180)})
		gain, here, there := v.commitGain()
		if h.observe(now, placementCheck{known: true, gain: gain, here: here, there: there, view: v}, time.Hour, 4*time.Minute) && placementDue(last, now, 24*time.Hour) {
			last = fmt.Sprintf("%s@%d", me, now.Unix())
			me, h = []string{"a", "b"}[r.IntN(2)], PlacementHold{}
			moves++
		}
	}
	if moves != 1 || me == "c" {
		t.Fatalf("%d hand-overs in 30 days, primary %s; want one, away from c", moves, me)
	}
}

func TestEveryMemberServes(t *testing.T) {
	etcd := []etcdmgr.Member{{Name: "a"}, {Name: "b"}, {Name: "c"}}
	healthy := func() []patroni.ClusterMember {
		return []patroni.ClusterMember{{Name: "a", Role: "quorum_standby", State: "streaming"},
			{Name: "b", Role: "quorum_standby", State: "streaming"}, {Name: "c", Role: "leader", State: "running"}}
	}
	if !everyMemberServes("c", healthy(), etcd) {
		t.Fatal("a healthy cluster was refused")
	}
	for name, change := range map[string]func(m []patroni.ClusterMember) []patroni.ClusterMember{
		"a replica not streaming":     func(m []patroni.ClusterMember) []patroni.ClusterMember { m[0].State = "running"; return m },
		"a replica not in the quorum": func(m []patroni.ClusterMember) []patroni.ClusterMember { m[0].Role = "replica"; return m },
		"this member not the leader":  func(m []patroni.ClusterMember) []patroni.ClusterMember { m[2].Role = "standby_leader"; return m },
		"a member missing":            func(m []patroni.ClusterMember) []patroni.ClusterMember { return m[1:] },
	} {
		if everyMemberServes("c", change(healthy()), etcd) {
			t.Errorf("%s: accepted", name)
		}
	}
	for name, m := range map[string]etcdmgr.Member{"a learner": {Name: "a", IsLearner: true}, "an unstarted member": {Unstarted: true}} {
		if everyMemberServes("c", healthy(), []etcdmgr.Member{m, etcd[1], etcd[2]}) {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestLocateClients(t *testing.T) {
	clients, elsewhere := locateClients("203.0.113.5|3\n127.0.0.1|2\n172.23.0.4|4\n::1|1\n198.51.100.7|6\n172.23.0.10|1\n\n", "c",
		map[string]string{"203.0.113.5": "a", "172.23.0.10": "b"}, nil)
	if want := map[string]int{"a": 3, "b": 1, "c": 7}; !reflect.DeepEqual(clients, want) || elsewhere != 6 {
		t.Fatalf("clients %v, elsewhere %d; want %v, 6", clients, elsewhere, want)
	}
}

func TestATunnelledClientIsCountedAtTheMemberItComesFrom(t *testing.T) {
	members := map[string]string{"203.0.113.5": "a", "203.0.113.6": "b", "203.0.113.7": "c"}
	path := filepath.Join(t.TempDir(), "tunnels.json")
	if err := os.WriteFile(path, []byte(`{"203.0.113.5":4,"192.0.2.9":2}`), 0o600); err != nil {
		t.Fatal(err)
	}
	clients, elsewhere := locateClients("127.0.0.1|5\n203.0.113.6|1\n", "c", members, readTunnels(path))
	if want := map[string]int{"a": 4, "b": 1, "c": 1}; !reflect.DeepEqual(clients, want) || elsewhere != 0 {
		t.Fatalf("clients %v, elsewhere %d; want %v", clients, elsewhere, want)
	}
	if clients, _ := locateClients("127.0.0.1|3\n", "c", members, readTunnels(path)); clients["a"] != 3 || clients["c"] != 0 {
		t.Fatalf("a count older than the connections: %v", clients)
	}
	if got := readTunnels(filepath.Join(t.TempDir(), "none")); len(got) != 0 {
		t.Fatalf("%v", got)
	}
}

func TestRoundTripsForgetALinkThatStopsAnswering(t *testing.T) {
	w := linkWatch{}
	feed(w, "b", 20, linkSamples-1)
	if got := w.roundTrips(); len(got) != 0 {
		t.Fatalf("known after %d samples: %v", linkSamples-1, got)
	}
	feed(w, "b", 20, 1)
	if got := w.roundTrips(); got["b"] != 20 {
		t.Fatalf("round trips %v, want b 20", got)
	}
	for range linkSamples - 1 {
		w.observe([]string{"b"}, nil, testLimit)
	}
	if got := w.roundTrips(); got["b"] != 20 {
		t.Fatalf("forgotten too early: %v", got)
	}
	w.observe([]string{"b"}, nil, testLimit)
	if got := w.roundTrips(); len(got) != 0 {
		t.Fatalf("a link without an answer for %d rounds is still known: %v", linkSamples, got)
	}
}
