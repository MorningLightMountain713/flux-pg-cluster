package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	"github.com/RunOnFlux/flux-pg-cluster/internal/patroni"
)

// memberHealth is what the image's HEALTHCHECK observes about this member.
type memberHealth struct {
	EtcdHealthy   bool // the local etcd answers a linearizable health check
	EtcdVoter     bool // this member is a started, voting etcd member (not a learner)
	PatroniReady  bool // Patroni's /readiness answers 200
	PatroniDetail string
}

// healthVerdict is nil when the member has rejoined the cluster: its etcd is a
// healthy voter and Patroni reports it ready (a running leader, or a replica
// that is streaming within its lag limit). FluxOS waits for this before it
// lets the next member of the app go down.
func healthVerdict(h memberHealth) error {
	switch {
	case !h.EtcdHealthy:
		return errors.New("etcd is not healthy")
	case !h.EtcdVoter:
		return errors.New("etcd member is not a started voter")
	case !h.PatroniReady:
		return fmt.Errorf("patroni is not ready: %s", h.PatroniDetail)
	}
	return nil
}

func runHealthcheck() {
	cfg := config.FromEnv()
	if err := config.LoadClusterEnv(cfg); err != nil {
		fmt.Fprintf(os.Stderr, "unhealthy: %s not loaded: %v\n", config.ClusterEnvFile, err)
		os.Exit(1)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	if err := healthVerdict(observeMemberHealth(ctx, cfg)); err != nil {
		fmt.Fprintf(os.Stderr, "unhealthy: %v\n", err)
		os.Exit(1)
	}
	fmt.Println("healthy")
}

func observeMemberHealth(ctx context.Context, cfg *config.Config) memberHealth {
	var h memberHealth
	ec := etcdmgr.New(fmt.Sprintf("%s://127.0.0.1:%d", cfg.EtcdProtocol(), cfg.EtcdClientPort), etcdSSLOpts(cfg))
	h.EtcdHealthy = ec.EndpointHealthy(ctx)
	if members, err := ec.MemberList(ctx); err == nil {
		if m := etcdmgr.FindByName(members, cfg.MyName); m != nil {
			h.EtcdVoter = !m.IsLearner && !m.Unstarted
		}
	}
	pc := patroni.New(cfg.SSLEnabled, cfg.PatroniAPIPort)
	defer pc.Close()
	status, err := pc.Status(ctx, "127.0.0.1", "/readiness")
	switch {
	case err != nil:
		h.PatroniDetail = err.Error()
	case status != http.StatusOK:
		h.PatroniDetail = fmt.Sprintf("/readiness answered %d", status)
	default:
		h.PatroniReady = true
	}
	return h
}
