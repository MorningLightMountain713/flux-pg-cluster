package proxy

import (
	"net"
	"net/netip"
	"sync"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/access"
	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/keys"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
	"github.com/RunOnFlux/flux-pg-cluster/internal/pgdata"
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
	own     access.OwnNetwork
	listed  []netip.Prefix
	outside access.OutsideLogins
	cfg     *config.Config
	load    func() (*config.Config, error)
	dataDir func() string
	// store keeps the reported logins in etcd without holding up the client.
	store func(cfg *config.Config, seen []access.OutsideLogin)
}

// proxyAccessRefresh bounds how long a changed member list or spec takes to count.
const proxyAccessRefresh = 5 * time.Second

func newProxyAccess() *proxyAccess {
	return &proxyAccess{
		outside: access.OutsideLogins{Seen: map[string]*access.OutsideLogin{}, Logged: map[string]time.Time{}},
		load: func() (*config.Config, error) {
			return member.Load()
		},
		dataDir: pgdata.DataDir,
		store: func(cfg *config.Config, seen []access.OutsideLogin) {
			go access.PutOutsideLogins(cfg, keys.ProxyOutsideLogins(cfg.PatroniScope, cfg.MemberName), seen)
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
			a.members, a.tls = access.ClientAccessMode(cfg, a.dataDir()) == access.AccessMembers, cfg.TLSEnabled
			a.own, a.listed, a.read, a.cfg = access.ReadOwnNetwork(), access.ProxyAddresses(cfg), now, cfg
		} else if a.read.IsZero() {
			pkglog.Warnf("proxy: the cluster's settings: %v", err)
			return false
		}
	}
	l := access.LoginSeen{Addr: from.Addr().Unmap(), Role: "a client of the proxy", TLS: clientTLS}
	if !access.RefusedUnderMembers(l, a.tls, a.own, a.listed) {
		return true
	}
	if a.members {
		return false
	}
	if a.outside.Note(l, now) {
		access.LogOutsideLogin(l)
		a.store(a.cfg, a.outside.List())
	}
	return true
}

// certificatesOnly reports whether the primary knows a member by its
// certificate alone, so that a client's own TLS has to come in a tunnel.
func (a *proxyAccess) certificatesOnly() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.members && a.tls
}
