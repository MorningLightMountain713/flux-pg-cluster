package proxy

import (
	"context"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/fluxapi"
	"github.com/RunOnFlux/flux-pg-cluster/internal/keys"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
	"github.com/RunOnFlux/flux-pg-cluster/internal/move"
	"github.com/RunOnFlux/flux-pg-cluster/internal/patroni"
)

// forwardTarget is where a proxy sends new connections when its own cluster,
// most of whose members answer, has no primary because it moved away: the
// target's one primary of this cluster's identity, on the target's port, and
// after a comma its proxy's, where the target gave one.
func forwardTarget(majority bool, ownPrimary string, moved bool, to move.MovedTo, id string, targetPrimaries map[string]string) string {
	if !majority || ownPrimary != "" || !moved {
		return ""
	}
	ip := SelectPinnedPrimary(id, targetPrimaries)
	if ip == "" {
		return ""
	}
	target := net.JoinHostPort(ip, strconv.Itoa(to.PGPort))
	if to.ProxyPort > 0 {
		target += "," + net.JoinHostPort(ip, strconv.Itoa(to.ProxyPort))
	}
	return target
}

// movedPrimary reads forwardTarget's answer: PostgreSQL's address and port, and
// the proxy's where the target said it. ok is false for a primary of this
// cluster, which is an address alone.
func movedPrimary(primary string) (postgres, proxy string, ok bool) {
	postgres, proxy, _ = strings.Cut(primary, ",")
	_, _, err := net.SplitHostPort(postgres)
	return postgres, proxy, err == nil
}

// movedToTargetIPs caches the target's members between Flux API reads.
var movedToTargetIPs struct {
	sync.Mutex
	app  string
	ips  []string
	read time.Time
}

const movedToTargetRefresh = 30 * time.Second

// movedToLookupBudget bounds one look for the target's primary: an etcd read,
// a Flux API read every movedToTargetRefresh, and a probe of each target member.
const movedToLookupBudget = 6 * time.Second

// movedToPrimary is the target's primary for a proxy whose cluster moved
// away and runs no primary of its own, or "". Called with a majority of the
// proxy's own members answering.
func movedToPrimary(ctx context.Context, cfg *config.Config, id string) string {
	raw, err := member.Etcd(cfg).Get(ctx, keys.MovedTo(cfg.PatroniScope))
	if err != nil {
		pkglog.Warnf("proxy: read moved_to: %v", err)
		return ""
	}
	to, moved, err := move.ParseMovedTo(raw)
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
	pc := patroni.NewForeign(cfg.TLSEnabled, to.APIPort)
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
	target := forwardTarget(true, "", true, to, id, primaries)
	if target == "" {
		pkglog.Warnf("proxy: %s, which this cluster moved to, shows no primary of %s among %v (primaries seen %v)",
			to.App, id, ips, primaries)
	}
	return target
}
