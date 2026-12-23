package main

import (
	"net"
	"net/netip"
	"sync"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/keys"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
)

// proxyAccess decides who may use this member's proxy. The proxy's port is
// published like PostgreSQL's, and the primary takes what comes from a proxy
// for a member's: so the proxy itself holds its clients to the cluster's
// CLIENT_ACCESS.
type proxyAccess struct {
	mu      sync.Mutex
	read    time.Time
	members bool // CLIENT_ACCESS=members
	tls     bool
	nets    []netip.Prefix
	listed  []netip.Prefix
	outside outsideLogins
	cfg     *config.Config
	load    func() (*config.Config, error)
	dataDir func() string
	// store keeps the reported logins in etcd without holding up the client.
	store func(cfg *config.Config, seen []outsideLogin)
}

// proxyAccessRefresh bounds how long a changed member list or spec takes to count.
const proxyAccessRefresh = 5 * time.Second

func newProxyAccess() *proxyAccess {
	return &proxyAccess{
		outside: outsideLogins{seen: map[string]*outsideLogin{}, logged: map[string]time.Time{}},
		load: func() (*config.Config, error) {
			return member.Load()
		},
		dataDir: pgDataDir,
		store: func(cfg *config.Config, seen []outsideLogin) {
			go putOutsideLogins(cfg, keys.ProxyOutsideLogins(cfg.PatroniScope, cfg.MyName), seen)
		},
	}
}

// admits reports whether the client at addr may go on. Under CLIENT_ACCESS=any
// everybody may, and one that CLIENT_ACCESS=members would refuse is reported.
func (a *proxyAccess) admits(addr net.Addr, clientTLS bool, now time.Time) bool {
	from, err := netip.ParseAddrPort(addr.String())
	if err != nil {
		return true // no TCP client: a test's pipe
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if now.Sub(a.read) > proxyAccessRefresh {
		if cfg, err := a.load(); err == nil {
			a.members, a.tls = clientAccessMode(cfg, a.dataDir()) == accessMembers, cfg.SSLEnabled
			a.nets, a.listed, a.read, a.cfg = ownNetworks(), accessAddresses(cfg), now, cfg
		} else if a.read.IsZero() {
			pkglog.Warnf("proxy: the cluster's settings: %v", err)
			return false
		}
	}
	l := loginSeen{addr: from.Addr().Unmap(), role: "a client of the proxy", tls: clientTLS}
	if !refusedUnderMembers(l, a.tls, a.nets, a.listed) {
		return true
	}
	if a.members {
		return false
	}
	if a.outside.note(l, now) {
		logOutsideLogin(l)
		a.store(a.cfg, a.outside.list())
	}
	return true
}
