package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	"github.com/RunOnFlux/flux-pg-cluster/internal/keys"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/patroni"
	"github.com/RunOnFlux/flux-pg-cluster/internal/pg"
)

// A newly elected etcd leader renews every lease to its full TTL, so a
// Patroni primary that dies while its own etcd member leads keeps its leader
// key an election and a TTL past its death, not a TTL past its last renewal.
// The member that is both hands etcd's leadership to another started voter.

// healthyReplicaRoles and healthyReplicaStates are the Patroni /cluster values
// of a member offered etcd's leadership first.
var (
	healthyReplicaRoles  = map[string]bool{"replica": true, "sync_standby": true, "quorum_standby": true}
	healthyReplicaStates = map[string]bool{"streaming": true, "running": true}
)

// etcdLeaderTransferees are the etcd members to offer leadership to, in
// order, or none with the reason: this member's etcd must lead and its Patroni
// must be the primary. Another started voting member may lead etcd only when
// following holds it: its own etcd answered naming this member as its leader.
// etcd accepts a transfer to a member that is down and drops every proposal
// until the transfer times out an election later. Leading etcd needs a healthy
// etcd member, not a streaming replica: those whose Patroni runs as a healthy
// replica come first, then the rest, each group by name, so every reconcile
// offers the same order.
func etcdLeaderTransferees(st etcdmgr.Status, members []etcdmgr.Member, following map[string]bool, cluster []patroni.ClusterMember, myIP string) ([]string, string) {
	if st.MemberID == "" || st.MemberID != st.LeaderID {
		return nil, "this member's etcd does not lead"
	}
	primaryHere := false
	healthy := map[string]bool{} // hosts of healthy replicas
	for _, m := range cluster {
		switch {
		case m.Host == myIP && m.Role == "leader":
			primaryHere = true
		case m.Host != myIP && healthyReplicaRoles[m.Role] && healthyReplicaStates[m.State]:
			healthy[m.Host] = true
		}
	}
	if !primaryHere {
		return nil, "this member's Patroni is not the primary"
	}
	type candidate struct {
		id, name string
		healthy  bool
	}
	var candidates []candidate
	for _, m := range members {
		if m.ID == st.MemberID || m.IsLearner || m.Unstarted || !following[m.ID] {
			continue
		}
		candidates = append(candidates, candidate{m.ID, m.Name, healthy[peerHost(m.PeerURLs)]})
	}
	if len(candidates) == 0 {
		return nil, "no other started voting member answers as this member's follower"
	}
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].healthy != candidates[j].healthy {
			return candidates[i].healthy
		}
		return candidates[i].name < candidates[j].name
	})
	ids := make([]string, len(candidates))
	for i, c := range candidates {
		ids[i] = c.id
	}
	return ids, ""
}

// peerHost is the host of a member's first peer URL.
func peerHost(peerURLs string) string {
	first := strings.TrimSpace(strings.Split(peerURLs, ",")[0])
	u, err := url.Parse(first)
	if err != nil {
		return ""
	}
	host, _, err := net.SplitHostPort(u.Host)
	if err != nil {
		return u.Host
	}
	return host
}

// moveEtcdLeaderOffPrimary hands etcd's leadership away from this member when
// it is also the Patroni primary.
func moveEtcdLeaderOffPrimary(cfg *config.Config, ec *etcdmgr.Client) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	st, err := ec.Status(ctx)
	if err != nil {
		pkglog.Warnf("etcd leader: status: %v", err)
		return
	}
	if st.MemberID != st.LeaderID {
		return
	}
	members, err := ec.MemberList(ctx)
	if err != nil {
		pkglog.Warnf("etcd leader: member list: %v", err)
		return
	}
	pc := patroni.New(cfg.SSLEnabled, cfg.PatroniAPIPort)
	defer pc.Close()
	c, err := pc.Cluster(ctx, "127.0.0.1")
	if err != nil {
		pkglog.Warnf("etcd leader: Patroni cluster: %v", err)
		return
	}
	ids, why := etcdLeaderTransferees(st, members, etcdFollowers(ctx, cfg, st, members), c.Members, cfg.MyIP)
	if len(ids) == 0 {
		if why != "this member's Patroni is not the primary" {
			pkglog.Infof("etcd leader stays on this member: %s", why)
		}
		return
	}
	leaderName := ""
	for _, m := range c.Members {
		if m.Host == cfg.MyIP && m.Role == "leader" {
			leaderName = m.Name
		}
	}
	syncRaw, err := ec.Get(ctx, keys.PatroniSync(cfg.PatroniScope))
	if err != nil {
		pkglog.Warnf("etcd leader: read Patroni's /sync: %v", err)
		return
	}
	rows, err := pg.LocalQuery(cfg.PostgresPort, "SELECT application_name, state FROM pg_stat_replication")
	if err != nil {
		pkglog.Warnf("etcd leader: read pg_stat_replication: %v", err)
		return
	}
	if settled, why := quorumSettled(syncRaw, leaderName, rows); !settled {
		pkglog.Infof("etcd leader stays on this member until Patroni's quorum settles: %s", why)
		return
	}
	if id := moveToFirstTaker(ids, func(id string) error { return ec.MoveLeader(ctx, id) }); id != "" {
		pkglog.Infof("etcd leader moved off the Patroni primary to member %s", id)
	}
}

// etcdFollowers are the other started voting members whose own etcd answers a
// status request naming this member as its leader, asked all at once.
func etcdFollowers(ctx context.Context, cfg *config.Config, st etcdmgr.Status, members []etcdmgr.Member) map[string]bool {
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	following := map[string]bool{}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, m := range members {
		endpoint := strings.TrimSpace(strings.Split(m.ClientURLs, ",")[0])
		if m.ID == st.MemberID || m.IsLearner || m.Unstarted || endpoint == "" {
			continue
		}
		wg.Add(1)
		go func(id, endpoint string) {
			defer wg.Done()
			got, err := etcdmgr.New(endpoint, etcdSSLOpts(cfg)).Status(ctx)
			if err != nil || got.MemberID != id || got.LeaderID != st.MemberID {
				return
			}
			mu.Lock()
			following[id] = true
			mu.Unlock()
		}(m.ID, endpoint)
	}
	wg.Wait()
	return following
}

// moveToFirstTaker offers leadership to each id in turn and returns the first
// that took it, or "" when none did.
func moveToFirstTaker(ids []string, move func(id string) error) string {
	for _, id := range ids {
		if err := move(id); err != nil {
			pkglog.Warnf("etcd leader: move to %s: %v", id, err)
			continue
		}
		return id
	}
	return ""
}

// localEtcd is this member's etcd client endpoint.
func localEtcd(cfg *config.Config) *etcdmgr.Client {
	return etcdmgr.New(fmt.Sprintf("%s://127.0.0.1:%d", cfg.EtcdProtocol(), cfg.EtcdClientPort), etcdSSLOpts(cfg))
}

// quorumSettled reports whether Patroni's synchronous replication state needs
// no further write: its /sync key names this member as leader and every member
// it lists streams from this primary. A listed member that does not stream is
// one Patroni removes on its next cycle, and an etcd leadership transfer drops
// every proposal while it runs, that write's included. No /sync key means no
// synchronous mode. replicationRows are pg_stat_replication's application_name
// and state, one row per line, fields separated by "|".
func quorumSettled(syncRaw, leaderName, replicationRows string) (bool, string) {
	if strings.TrimSpace(syncRaw) == "" {
		return true, ""
	}
	var sync struct {
		Leader      string  `json:"leader"`
		SyncStandby *string `json:"sync_standby"`
	}
	if err := json.Unmarshal([]byte(syncRaw), &sync); err != nil {
		return false, fmt.Sprintf("Patroni's /sync is not readable: %v", err)
	}
	if sync.Leader != leaderName {
		return false, fmt.Sprintf("Patroni's /sync names %q as leader", sync.Leader)
	}
	streaming := map[string]bool{}
	for _, row := range strings.Split(replicationRows, "\n") {
		if f := strings.Split(strings.TrimSpace(row), "|"); len(f) >= 2 && f[1] == "streaming" {
			streaming[f[0]] = true
		}
	}
	if sync.SyncStandby != nil {
		for _, name := range strings.Split(*sync.SyncStandby, ",") {
			if name = strings.TrimSpace(name); name != "" && !streaming[name] {
				return false, fmt.Sprintf("%s, in Patroni's /sync, does not stream from this primary", name)
			}
		}
	}
	return true, ""
}
