package main

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/patroni"
)

// A newly elected etcd leader renews every lease to its full TTL, so a
// Patroni primary that dies while its own etcd member leads keeps its leader
// key an election and a TTL past its death, not a TTL past its last renewal.
// The member that is both hands etcd's leadership to a member whose Patroni
// runs as a healthy replica.

// healthyReplicaRoles and healthyReplicaStates are the Patroni /cluster values
// of a member that can take etcd's leadership.
var (
	healthyReplicaRoles  = map[string]bool{"replica": true, "sync_standby": true, "quorum_standby": true}
	healthyReplicaStates = map[string]bool{"streaming": true, "running": true}
)

// etcdLeaderTransferee is the etcd member to hand leadership to, or "" with
// the reason none is: this member's etcd must lead, its Patroni must be the
// primary, and the transferee is a started voting member whose Patroni runs as
// a healthy replica (the first by name, so every reconcile picks the same).
func etcdLeaderTransferee(st etcdmgr.Status, members []etcdmgr.Member, cluster []patroni.ClusterMember, myIP string) (string, string) {
	if st.MemberID == "" || st.MemberID != st.LeaderID {
		return "", "this member's etcd does not lead"
	}
	primaryHere := false
	replicas := map[string]string{} // host -> Patroni member name
	for _, m := range cluster {
		switch {
		case m.Host == myIP && m.Role == "leader":
			primaryHere = true
		case m.Host != myIP && healthyReplicaRoles[m.Role] && healthyReplicaStates[m.State]:
			replicas[m.Host] = m.Name
		}
	}
	if !primaryHere {
		return "", "this member's Patroni is not the primary"
	}
	type candidate struct{ id, name string }
	var candidates []candidate
	for _, m := range members {
		if m.IsLearner || m.Unstarted {
			continue
		}
		if name, ok := replicas[peerHost(m.PeerURLs)]; ok {
			candidates = append(candidates, candidate{m.ID, name})
		}
	}
	if len(candidates) == 0 {
		return "", "no voting member runs a healthy replica"
	}
	sort.Slice(candidates, func(i, j int) bool { return candidates[i].name < candidates[j].name })
	return candidates[0].id, ""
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
	id, why := etcdLeaderTransferee(st, members, c.Members, cfg.MyIP)
	if id == "" {
		if why != "this member's Patroni is not the primary" {
			pkglog.Infof("etcd leader stays on this member: %s", why)
		}
		return
	}
	if err := ec.MoveLeader(ctx, id); err != nil {
		pkglog.Warnf("etcd leader: move to %s: %v", id, err)
		return
	}
	pkglog.Infof("etcd leader moved off the Patroni primary to member %s", id)
}

// localEtcd is this member's etcd client endpoint.
func localEtcd(cfg *config.Config) *etcdmgr.Client {
	return etcdmgr.New(fmt.Sprintf("%s://127.0.0.1:%d", cfg.EtcdProtocol(), cfg.EtcdClientPort), etcdSSLOpts(cfg))
}
