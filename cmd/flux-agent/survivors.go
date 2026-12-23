package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	"github.com/RunOnFlux/flux-pg-cluster/internal/files"
	"github.com/RunOnFlux/flux-pg-cluster/internal/keys"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
)

// A cluster that lost a majority for good can have several survivors: two of
// five. Each still holds a database and an etcd that waits for its quorum. Once
// the lost members are accounted for (retired by the operator, or cut off by
// the placement guard) the survivors agree on the one with the newest data. It
// rebuilds etcd as a single member, and the others leave their old etcd state
// for the rebuilt cluster and rejoin with their data.

// voterRecordFile keeps etcd's voting members of when this member last saw its
// write quorum. It is on the volume: a survivor is recreated when the operator
// changes its spec.
const voterRecordFile = "/var/lib/etcd/.flux-etcd-voters.json"

func readVoterRecord(path string) []string {
	var ips []string
	if b, err := os.ReadFile(path); err != nil || json.Unmarshal(b, &ips) != nil {
		return nil
	}
	return ips
}

func writeVoterRecord(path string, ips []string) {
	if len(ips) == 0 || slices.Equal(readVoterRecord(path), ips) {
		return
	}
	b, err := json.Marshal(ips)
	if err == nil {
		err = files.WriteAtomic(path, b)
	}
	if err != nil {
		pkglog.Warnf("record etcd's voters: %v", err)
	}
}

// majorityGone says why the survivors' etcd could still regain its quorum, or
// "" when it cannot: they agree on who voted last, and at most half of those
// are among the members that recovery counts on. Every other one is accounted
// for, or it would be counted on and its silence block recovery.
func majorityGone(survivors, active []peerIdentityResult) string {
	present := map[string]bool{}
	for _, node := range active {
		present[node.IP] = true
	}
	voters := survivors[0].Identity.EtcdVoters
	for _, node := range survivors {
		if len(node.Identity.EtcdVoters) == 0 {
			return fmt.Sprintf("node %s has no record of its last quorum", node.IP)
		}
		if !slices.Equal(node.Identity.EtcdVoters, voters) {
			return fmt.Sprintf("nodes %s and %s last voted in different memberships", survivors[0].IP, node.IP)
		}
	}
	left := 0
	for _, ip := range voters {
		if present[ip] {
			left++
		}
	}
	if 2*left > len(voters) {
		return fmt.Sprintf("%d of its %d voters remain, a majority", left, len(voters))
	}
	return ""
}

// rebuiltWithoutUs is a peer whose etcd has a quorum this member is no part of,
// for the database it is pinned to, or "".
func rebuiltWithoutUs(cfg *config.Config) string {
	for _, ip := range candidateIPs(cfg) {
		if ip == cfg.MyIP {
			continue
		}
		ec := etcdmgr.New(fmt.Sprintf("%s://%s:%d", cfg.EtcdProtocol(), ip, cfg.HostEtcdClientPort), etcdSSLOpts(cfg))
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, err := ec.Get(ctx, keys.QuorumProbe) // linearizable: answered by a quorum only
		var members []etcdmgr.Member
		if err == nil {
			members, err = ec.MemberList(ctx)
		}
		cancel()
		if err != nil || len(members) == 0 || etcdmgr.FindByName(members, cfg.MyName) != nil {
			continue
		}
		ctx, cancel = context.WithTimeout(context.Background(), 20*time.Second)
		err = validatePeerCluster(ctx, cfg, ec)
		cancel()
		if err == nil {
			return ip
		}
	}
	return ""
}
