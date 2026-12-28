package etcdboot

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	"github.com/RunOnFlux/flux-pg-cluster/internal/keys"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
	"github.com/RunOnFlux/flux-pg-cluster/internal/patroni"
	"github.com/RunOnFlux/flux-pg-cluster/internal/pgdata"
)

// adoptClusterMajor has a member without data run the PostgreSQL major of the
// cluster behind ec, whose data it will clone, whatever its spec or its image
// would create a cluster at. A cluster without a database yet has no major to
// take. It fails while no leader says which: a clone at another major never
// starts. Patroni waits for this member's etcd, so its configuration can still
// be rendered again.
func adoptClusterMajor(ctx context.Context, cfg *config.Config, ec *etcdmgr.Client) error {
	if _, hasData, err := pgdata.LocateDataDir(paths.PostgresMount); err != nil || hasData {
		return err
	}
	systemID, err := ec.Get(ctx, keys.PatroniInitialize(cfg.PatroniScope))
	if err != nil || systemID == "" {
		return err
	}
	pc := member.PeerPatroni(cfg)
	defer pc.Close()
	others := slices.DeleteFunc(member.CandidateIPs(cfg), func(ip string) bool { return ip == cfg.MemberAddress })
	major := leaderMajor(others, systemID, func(ip string) (*patroni.NodeInfo, error) { return pc.GetInfo(ctx, ip) })
	if major == "" {
		return errors.New("no leader says which PostgreSQL major the cluster runs")
	}
	plan, err := pgdata.CurrentPostgresPlan()
	if err == nil && plan.Run == major {
		return nil
	}
	if err := pgdata.RecordMajorToClone(major); err != nil {
		return fmt.Errorf("record the cluster's major: %w", err)
	}
	pkglog.Infof("the cluster runs PostgreSQL %s: this member runs it to clone its data", major)
	initPatroniConfig(cfg)
	return nil
}

// leaderMajor is the major the leader of the cluster systemID runs, "" while
// no member answers as one.
func leaderMajor(ips []string, systemID string, info func(ip string) (*patroni.NodeInfo, error)) string {
	for _, n := range member.Answering(ips, info) {
		if n.DatabaseSystemIdentifier == systemID && n.ServerVersion >= 100000 &&
			slices.Contains([]string{"primary", "master", "standby_leader"}, n.Role) {
			return strconv.Itoa(n.ServerVersion / 10000)
		}
	}
	return ""
}

// joinStep is something a member settles with the cluster behind ec before it
// becomes one of its members.
type joinStep func(ctx context.Context, cfg *config.Config, ec *etcdmgr.Client) error

// beforeJoining takes the steps in order, up to the first that fails.
func beforeJoining(cfg *config.Config, ec *etcdmgr.Client, steps ...joinStep) error {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for _, step := range steps {
		if err := step(ctx, cfg, ec); err != nil {
			return err
		}
	}
	return nil
}
