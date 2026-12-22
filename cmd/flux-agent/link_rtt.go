package main

import (
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptrace"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
)

const (
	// electionRoundTrips is how many round trips between members etcd's
	// election timeout should cover (etcd's tuning guide).
	electionRoundTrips = 10
	// linkSamples is how many round trips a link is judged on, by their median:
	// a lost packet adds a retransmission timeout to one of them.
	linkSamples = 9
	// linkClear is the share of the limit a slow link must fall to before it is
	// reported within it, so a link at the limit is not reported back and forth.
	linkClear = 0.80
)

type linkState struct {
	samples []time.Duration
	slow    bool
}

// linkWatch holds what this member saw of its link to each peer, by peer name.
type linkWatch map[string]*linkState

// linkEdge is a link that crossed the limit.
type linkEdge struct {
	peer string
	rtt  time.Duration
	slow bool
}

// observe adds one round trip per peer that answered, forgets peers no longer
// members, and returns the links that crossed limit with it, by name.
func (w linkWatch) observe(members []string, rtts map[string]time.Duration, limit time.Duration) []linkEdge {
	for peer := range w {
		if !slices.Contains(members, peer) {
			delete(w, peer)
		}
	}
	var edges []linkEdge
	for peer, rtt := range rtts {
		st := w[peer]
		if st == nil {
			st = &linkState{}
			w[peer] = st
		}
		st.samples = append(st.samples, rtt)
		if len(st.samples) < linkSamples {
			continue
		}
		st.samples = st.samples[len(st.samples)-linkSamples:]
		sorted := slices.Sorted(slices.Values(st.samples))
		median := sorted[linkSamples/2]
		if (!st.slow && median > limit) || (st.slow && float64(median) <= linkClear*float64(limit)) {
			st.slow = !st.slow
			edges = append(edges, linkEdge{peer: peer, rtt: median, slow: st.slow})
		}
	}
	slices.SortFunc(edges, func(a, b linkEdge) int { return strings.Compare(a.peer, b.peer) })
	return edges
}

// timersForRTT are the etcd timers, in milliseconds, that fit a round trip: a
// heartbeat of about one, an election timeout of ten.
func timersForRTT(rtt time.Duration) (heartbeat, election int) {
	heartbeat = int(math.Ceil(float64(rtt)/float64(50*time.Millisecond))) * 50
	return heartbeat, min(heartbeat*electionRoundTrips, maxEtcdElectionTimeoutMS)
}

func (e linkEdge) message(electionMS int) string {
	if !e.slow {
		return fmt.Sprintf("link to %s: round trip %d ms, within a tenth of etcd's election timeout (%d ms) again",
			e.peer, e.rtt.Milliseconds(), electionMS)
	}
	heartbeat, election := timersForRTT(e.rtt)
	return fmt.Sprintf("link to %s: round trip %d ms is over a tenth of etcd's election timeout (%d ms), so etcd "+
		"may change leaders under loss and delay a failover; set ETCD_HEARTBEAT_INTERVAL to at least %d and "+
		"ETCD_ELECTION_TIMEOUT to at least %d in the app's spec, the same on every member",
		e.peer, e.rtt.Milliseconds(), electionMS, heartbeat, election)
}

// watchMemberLinks logs each of this member's links once when its round trip
// becomes too long for etcd's election timeout, and once when it fits again. It
// runs beside the reconcile loop, which an unreachable peer must not hold up.
func watchMemberLinks(cfg *config.Config, sslOpts []string) {
	_, electionMS := etcdTimers(cfg.EtcdHeartbeatIntervalMS, cfg.EtcdElectionTimeoutMS)
	limit := time.Duration(electionMS) * time.Millisecond / electionRoundTrips
	ec := etcdmgr.New(fmt.Sprintf("%s://127.0.0.1:%d", cfg.EtcdProtocol(), cfg.EtcdClientPort), sslOpts)
	links := linkWatch{}
	for ; ; time.Sleep(time.Duration(cfg.UpdateIntervalSeconds) * time.Second) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		members, err := ec.MemberList(ctx)
		if err != nil {
			cancel()
			continue // the reconcile loop reports etcd's state
		}
		peers := peerEndpoints(members, cfg.MyName)
		names := make([]string, 0, len(peers))
		for name := range peers {
			names = append(names, name)
		}
		for _, e := range links.observe(names, measureRTTs(ctx, cfg, peers), limit) {
			if e.slow {
				pkglog.Warnf("%s", e.message(electionMS))
			} else {
				pkglog.Infof("%s", e.message(electionMS))
			}
		}
		cancel()
	}
}

// peerEndpoints are the other started members' client URLs, by name.
func peerEndpoints(members []etcdmgr.Member, myName string) map[string]string {
	peers := map[string]string{}
	for _, m := range members {
		endpoint := strings.TrimSpace(strings.Split(m.ClientURLs, ",")[0])
		if m.Name != myName && !m.Unstarted && endpoint != "" {
			peers[m.Name] = endpoint
		}
	}
	return peers
}

// measureRTTs measures every peer at once; one that does not answer has none.
func measureRTTs(ctx context.Context, cfg *config.Config, peers map[string]string) map[string]time.Duration {
	rtts := map[string]time.Duration{}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for name, endpoint := range peers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if rtt, err := connectRTT(ctx, cfg, endpoint); err == nil {
				mu.Lock()
				rtts[name] = rtt
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	return rtts
}

// connectRTT is the time TCP took to connect to a peer's etcd, one round trip.
// The request is completed, because etcd logs a connection closed before its TLS
// handshake.
func connectRTT(ctx context.Context, cfg *config.Config, endpoint string) (time.Duration, error) {
	var start time.Time
	var rtt time.Duration
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		ConnectStart: func(_, _ string) { start = time.Now() },
		ConnectDone:  func(_, _ string, _ error) { rtt = time.Since(start) },
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(endpoint, "/")+"/version", nil)
	if err != nil {
		return 0, err
	}
	tr := &http.Transport{TLSClientConfig: etcdClientTLS(cfg), DisableKeepAlives: true}
	resp, err := (&http.Client{Transport: tr}).Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	_, err = io.Copy(io.Discard, resp.Body)
	return rtt, err
}
