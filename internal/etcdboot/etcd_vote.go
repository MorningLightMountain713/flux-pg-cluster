package etcdboot

import (
	"context"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
)

// RunEtcdVote asks for this member's vote until it has one. A member joins as a
// learner; until it is promoted, the loss of one voter more can leave etcd
// without a quorum. The voters' cycles promote the learners that do not ask:
// members on an earlier image.
func RunEtcdVote() {
	cfg, err := member.Load()
	if err != nil {
		pkglog.Fatalf("cannot read %s: %v", config.ClusterEnvFile, err)
	}
	refused := ""
	for ; ; time.Sleep(time.Second) {
		members, err := member.OwnEtcdMembers(cfg)
		if err != nil || !member.Applied(members) {
			continue // etcd is starting, or has received nothing yet
		}
		self := member.OwnEtcdEntry(cfg, members)
		if self == nil {
			continue
		}
		if !self.IsLearner {
			pkglog.Infof("this member votes in etcd")
			return
		}
		if err := askForVote(cfg, members, self.ID); err != nil && err.Error() != refused {
			refused = err.Error()
			pkglog.Infof("no vote in etcd yet: %v", err)
		}
	}
}

// askForVote has the first voter that takes the request promote member id. etcd
// refuses while the learner is behind its leader.
func askForVote(cfg *config.Config, members []etcdmgr.Member, id string) error {
	var err error
	for _, ip := range member.VotingIPs(members) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		err = member.EtcdAt(cfg, ip, cfg.HostEtcdClientPort).MemberPromote(ctx, id)
		cancel()
		if err == nil {
			return nil
		}
	}
	return err
}
