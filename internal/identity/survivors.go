package identity

import (
	"context"
	"fmt"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	"github.com/RunOnFlux/flux-pg-cluster/internal/keys"
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
)

// A cluster that lost a majority for good can have several survivors: two of
// five. Each still holds a database and an etcd that waits for its quorum. Once
// the lost members are accounted for (retired by the operator, or cut off by
// the placement guard) the survivors agree on the one with the newest data. It
// rebuilds etcd as a single member, and the others leave their old etcd state
// for the rebuilt cluster and rejoin with their data.

// etcdEvidence is what a member that has etcd data on disk says of it in a
// recovery: whether it counts as empty, and the voters its etcd counts. An etcd
// that has applied nothing has no log to be elected by and no voter's place, so
// its member is one without etcd state. One that does not answer leaves both
// open, which blocks the recovery.
func etcdEvidence(members []etcdmgr.Member, err error) (empty bool, voters []string) {
	switch {
	case err != nil:
		return false, nil
	case !member.Applied(members):
		return true, nil
	}
	return false, member.VotingIPs(members)
}

// quorumMayReturn says why the etcd state that is left could still give a
// quorum, or "" when it cannot. A member stands for election with the voters
// its own etcd counts and needs a majority of them; a member without etcd state
// has no vote until a quorum adds it. So no election can succeed when no member
// with state counts a majority of voters with state. Members may count
// different voters: one has applied a change the other has not. A voter that is
// not among the nodes is accounted for, or its silence would block recovery.
func quorumMayReturn(nodes []peerIdentityResult) string {
	holdsState := map[string]bool{}
	for _, node := range nodes {
		holdsState[node.IP] = !node.Identity.EtcdDataEmpty
	}
	for _, node := range nodes {
		if !holdsState[node.IP] {
			continue
		}
		voters := node.Identity.EtcdVoters
		if len(voters) == 0 {
			return fmt.Sprintf("the etcd of node %s does not say who votes", node.IP)
		}
		left := 0
		for _, ip := range voters {
			if holdsState[ip] {
				left++
			}
		}
		if 2*left > len(voters) {
			return fmt.Sprintf("%d of the %d voters node %s counts hold etcd state, a majority", left, len(voters), node.IP)
		}
	}
	return ""
}

// RebuiltWithoutUs is a peer whose etcd has a quorum that this member's etcd is
// no part of, for the database it is pinned to, or "". A member is known by its
// ID: it keeps its name when etcd is formed anew, and state from before then
// belongs to a cluster that is gone.
func RebuiltWithoutUs(cfg *config.Config) string {
	own := ""
	if members, err := member.OwnEtcdMembers(cfg); err == nil {
		if self := member.OwnEtcdEntry(cfg, members); self != nil {
			own = self.ID
		}
	}
	for _, ip := range member.CandidateIPs(cfg) {
		if ip == cfg.MemberAddress {
			continue
		}
		ec := member.EtcdAt(cfg, ip, cfg.HostEtcdClientPort)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, err := ec.Get(ctx, keys.QuorumProbe) // linearizable: answered by a quorum only
		var members []etcdmgr.Member
		if err == nil {
			members, err = ec.MemberList(ctx)
		}
		cancel()
		if err != nil || len(members) == 0 || lists(members, cfg.MemberName, own) {
			continue
		}
		ctx, cancel = context.WithTimeout(context.Background(), 20*time.Second)
		err = ValidatePeerCluster(ctx, cfg, ec)
		cancel()
		if err == nil {
			return ip
		}
	}
	return ""
}

// lists reports whether members holds the etcd member with this ID under this
// name. With no ID, of an etcd that does not answer, the name decides.
func lists(members []etcdmgr.Member, name, id string) bool {
	listed := etcdmgr.FindByName(members, name)
	return listed != nil && (id == "" || listed.ID == id)
}
