package main

import (
	"context"
	"net"
	"strconv"
	"sync"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/fluxapi"
	"github.com/RunOnFlux/flux-pg-cluster/internal/patroni"
)

// forwardTarget is where a proxy sends new connections when its own cluster,
// most of whose members answer, has no primary because it moved away: the
// target's one primary of this cluster's identity, on the target's port.
func forwardTarget(majority bool, ownPrimary string, moved bool, to movedTo, id string, targetPrimaries map[string]string) string {
	if !majority || ownPrimary != "" || !moved {
		return ""
	}
	ip := selectPinnedPrimary(id, targetPrimaries)
	if ip == "" {
		return ""
	}
	return net.JoinHostPort(ip, strconv.Itoa(to.PGPort))
}

// movedToTargetIPs caches the target's members between Flux API reads.
var movedToTargetIPs struct {
	sync.Mutex
	app  string
	ips  []string
	read time.Time
}

const movedToTargetRefresh = 30 * time.Second

// movedToPrimary is the target's primary for a proxy whose cluster moved
// away and runs no primary of its own, or "". Called with a majority of the
// proxy's own members answering.
func movedToPrimary(ctx context.Context, cfg *config.Config, id string) string {
	raw, err := localEtcd(cfg).Get(ctx, movedToKey(cfg.PatroniScope))
	if err != nil {
		return ""
	}
	to, moved, err := parseMovedTo(raw)
	if err != nil || !moved || to.APIPort <= 0 {
		return ""
	}
	movedToTargetIPs.Lock()
	if movedToTargetIPs.app != to.App || time.Since(movedToTargetIPs.read) > movedToTargetRefresh {
		if ips, err := fluxapi.New(cfg.FluxAPIURL).ListIPs(ctx, to.App); err == nil && len(ips) > 0 {
			movedToTargetIPs.app, movedToTargetIPs.ips, movedToTargetIPs.read = to.App, ips, time.Now()
		}
	}
	ips := append([]string(nil), movedToTargetIPs.ips...)
	movedToTargetIPs.Unlock()
	pc := patroni.New(cfg.SSLEnabled, to.APIPort)
	defer pc.Close()
	primaries := map[string]string{}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, ip := range ips {
		wg.Add(1)
		go func(ip string) {
			defer wg.Done()
			info, err := pc.GetInfo(ctx, ip)
			if err != nil || info.State != "running" {
				return
			}
			if role, err := pc.CheckRole(ctx, ip); err != nil || role != patroni.RolePrimary {
				return
			}
			mu.Lock()
			primaries[ip] = info.DatabaseSystemIdentifier
			mu.Unlock()
		}(ip)
	}
	wg.Wait()
	return forwardTarget(true, "", true, to, id, primaries)
}
