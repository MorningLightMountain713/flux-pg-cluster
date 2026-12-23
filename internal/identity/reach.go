package identity

import (
	"context"
	"fmt"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
)

func ClusterMemberReachable(cfg *config.Config, ip string) bool {
	host := ip
	port := cfg.HostEtcdClientPort
	if ip == cfg.MemberAddress {
		host = "127.0.0.1"
		port = cfg.EtcdClientPort
	}
	if member.EtcdHealthReachable(fmt.Sprintf("%s://%s:%d", cfg.EtcdProtocol(), host, port), cfg) {
		return true
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := ProbePeerIdentity(ctx, cfg, ip)
	if err == nil {
		return true
	}
	// Positive legacy Patroni liveness also prevents eviction during rollout;
	// an unsigned response can never authorize recovery or identity adoption.
	pc := member.PeerPatroni(cfg)
	defer pc.Close()
	return pc.IsAlive(ctx, ip)
}
