package placement

import (
	"context"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	"github.com/RunOnFlux/flux-pg-cluster/internal/settings"
)

const testLimit = 200 * time.Millisecond

// feed observes the same round trip n times and returns every edge.
func feed(w linkWatch, peer string, ms, n int) []linkEdge {
	var edges []linkEdge
	for range n {
		edges = append(edges, w.observe([]string{peer}, map[string]time.Duration{peer: time.Duration(ms) * time.Millisecond}, testLimit)...)
	}
	return edges
}

func TestSlowLinkIsReportedOnceEachWay(t *testing.T) {
	w := linkWatch{}
	if got := feed(w, "b", 40, 20); got != nil {
		t.Fatalf("a 40 ms link was reported: %v", got)
	}
	if got, want := feed(w, "b", 300, 50), []linkEdge{{"b", 300 * time.Millisecond, true}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("becoming slow and staying so: %v, want %v", got, want)
	}
	if got, want := feed(w, "b", 40, 50), []linkEdge{{"b", 40 * time.Millisecond, false}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("becoming fast and staying so: %v, want %v", got, want)
	}
}

func TestLinkAlreadySlowAtTheStartIsReported(t *testing.T) {
	w := linkWatch{}
	if got := feed(w, "b", 300, linkSamples-1); got != nil {
		t.Fatalf("judged on fewer than %d samples: %v", linkSamples, got)
	}
	if got := feed(w, "b", 300, 1); len(got) != 1 || !got[0].slow {
		t.Fatalf("not reported at %d samples: %v", linkSamples, got)
	}
}

func TestLinkAtTheLimitIsNotReportedBackAndForth(t *testing.T) {
	w := linkWatch{}
	edges := feed(w, "b", 210, linkSamples)
	for range 10 {
		edges = append(edges, feed(w, "b", 190, linkSamples)...)
		edges = append(edges, feed(w, "b", 210, linkSamples)...)
	}
	if len(edges) != 1 {
		t.Fatalf("190 to 210 ms around a 200 ms limit gave %d reports, want 1: %v", len(edges), edges)
	}
}

func TestLostPacketsDoNotMakeALinkSlow(t *testing.T) {
	w := linkWatch{}
	for range 10 {
		// three connects in nine lose a packet: a retransmission after 1 s
		edges := append(feed(w, "b", 1100, 1), feed(w, "b", 100, 2)...)
		if edges != nil {
			t.Fatalf("a 100 ms link with loss was reported: %v", edges)
		}
	}
}

func TestPeerWithoutAnAnswerKeepsItsStateAndARemovedOneLosesIt(t *testing.T) {
	w := linkWatch{}
	feed(w, "b", 300, linkSamples)
	for range 20 {
		if got := w.observe([]string{"b"}, nil, testLimit); got != nil {
			t.Fatalf("an unanswered measurement was reported: %v", got)
		}
	}
	if got := feed(w, "b", 300, linkSamples); got != nil {
		t.Fatalf("a link still slow after an outage was reported again: %v", got)
	}
	w.observe([]string{"c"}, nil, testLimit)
	if len(w) != 0 {
		t.Fatalf("a removed member is still watched: %v", w)
	}
}

func TestSlowLinkMessageNamesTimersThatFit(t *testing.T) {
	for _, c := range []struct {
		ms                  int
		heartbeat, election string
	}{{260, "at least 300 and", "at least 3000 in"}, {300, "at least 300 and", "at least 3000 in"}, {6000, "at least 6000 and", "at least 50000 in"}} {
		got := linkEdge{"node-b", time.Duration(c.ms) * time.Millisecond, true}.message(2000)
		if !strings.Contains(got, c.heartbeat) || !strings.Contains(got, c.election) || !strings.Contains(got, "link to node-b") {
			t.Errorf("%d ms: %s", c.ms, got)
		}
		if c.ms <= 5000 {
			if h, e := timersForRTT(time.Duration(c.ms) * time.Millisecond); !reflect.DeepEqual([]int{h, e}, func() []int { a, b := settings.EtcdTimers(h, e); return []int{a, b} }()) {
				t.Errorf("%d ms: etcd would not run with the timers named, %d/%d", c.ms, h, e)
			}
		}
	}
}

func TestConnectRTTIsTheConnectNotTheRequest(t *testing.T) {
	path := ""
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path = r.URL.Path
		time.Sleep(300 * time.Millisecond)
	}))
	defer srv.Close()
	rtt, err := connectRTT(context.Background(), &config.Config{}, srv.URL)
	if err != nil || rtt <= 0 || rtt > 100*time.Millisecond {
		t.Fatalf("rtt %v, err %v: want the connect alone", rtt, err)
	}
	if path != "/version" {
		t.Fatalf("asked %q: the request must be completed", path)
	}
	srv.Close()
	if _, err := connectRTT(context.Background(), &config.Config{}, srv.URL); err == nil {
		t.Fatal("a peer that refuses has no round trip")
	}
}

func TestPeerEndpointsAreTheOtherStartedMembers(t *testing.T) {
	got := peerEndpoints([]etcdmgr.Member{
		{Name: "me", ClientURLs: "https://10.0.0.1:2379"},
		{Name: "b", ClientURLs: "https://10.0.0.2:2379, https://10.0.0.9:2379"},
		{Unstarted: true, PeerURLs: "https://10.0.0.3:2380"},
	}, "me")
	if want := map[string]string{"b": "https://10.0.0.2:2379"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("%v, want %v", got, want)
	}
}
