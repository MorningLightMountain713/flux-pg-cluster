package access

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/netip"
	"slices"
	"strings"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/keys"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
	"github.com/RunOnFlux/flux-pg-cluster/internal/pg"
	"github.com/RunOnFlux/flux-pg-cluster/internal/pgdata"
)

// Under CLIENT_ACCESS=any this names the logins that CLIENT_ACCESS=members
// would refuse, so that an owner can tell whether anything relies on them. It
// looks at the open connections once a second: a login shorter than that is
// seen only if it comes often. Clients of the proxy are proxy_access.go's: here
// they are a member's.

const (
	outsideLoginEvery  = time.Hour
	outsideLoginForget = 30 * 24 * time.Hour
	outsideLoginMax    = 100
	// outsideLoginLook is how long one psql looks before the members and the mode are read again.
	outsideLoginLook = time.Minute
)

// OutsideLogin is one kind of login that would be refused.
type OutsideLogin struct {
	Address string `json:"address"`
	Role    string `json:"role"`
	TLS     bool   `json:"tls"`
	First   int64  `json:"first"`
	Last    int64  `json:"last"`
}

// LoginSeen is an open connection, as PostgreSQL shows it.
type LoginSeen struct {
	Addr netip.Addr
	Role string
	TLS  bool
	cert bool
}

const outsideLoginQuery = `SELECT host(a.client_addr), a.usename, coalesce(s.ssl, false), s.client_dn IS NOT NULL
FROM pg_stat_activity a LEFT JOIN pg_stat_ssl s USING (pid)
WHERE a.backend_type = 'client backend' AND a.client_addr IS NOT NULL AND a.usename IS NOT NULL
GROUP BY 1, 2, 3, 4 \watch 1
`

func parseLoginSeen(line string) (LoginSeen, bool) {
	fields := strings.Split(strings.TrimSpace(line), "|")
	if len(fields) != 4 {
		return LoginSeen{}, false
	}
	addr, err := netip.ParseAddr(fields[0])
	if err != nil {
		return LoginSeen{}, false
	}
	return LoginSeen{addr.Unmap(), fields[1], fields[2] == "t", fields[3] == "t"}, true
}

// RefusedUnderMembers is LoginRules' decision with Members and Certs set, for a
// connection that is already open. addresses are let in over TLS.
func RefusedUnderMembers(l LoginSeen, tls bool, own OwnNetwork, addresses []netip.Prefix) bool {
	if l.Addr.IsLoopback() || l.cert {
		return false
	}
	within := func(nets []netip.Prefix) bool {
		return slices.ContainsFunc(nets, func(n netip.Prefix) bool { return n.Contains(l.Addr) })
	}
	if (l.TLS || !tls) && within(addresses) {
		return false
	}
	return tls && l.Addr == own.Gateway || !within(own.Nets)
}

// OutsideLogins is what this member has seen.
type OutsideLogins struct {
	Seen   map[string]*OutsideLogin
	Logged map[string]time.Time
}

// Note records l and reports whether it is time to log it.
func (o *OutsideLogins) Note(l LoginSeen, now time.Time) bool {
	key := fmt.Sprintf("%s %s %t", l.Addr, l.Role, l.TLS)
	for k, v := range o.Seen {
		if now.Sub(time.Unix(v.Last, 0)) > outsideLoginForget {
			delete(o.Seen, k)
			delete(o.Logged, k)
		}
	}
	entry, ok := o.Seen[key]
	if !ok {
		if len(o.Seen) >= outsideLoginMax {
			return false
		}
		entry = &OutsideLogin{Address: l.Addr.String(), Role: l.Role, TLS: l.TLS, First: now.Unix()}
		o.Seen[key] = entry
	}
	entry.Last = now.Unix()
	if last, ok := o.Logged[key]; ok && now.Sub(last) < outsideLoginEvery {
		return false
	}
	o.Logged[key] = now
	return true
}

func (o *OutsideLogins) List() []OutsideLogin {
	out := make([]OutsideLogin, 0, len(o.Seen))
	for _, v := range o.Seen {
		out = append(out, *v)
	}
	return out
}

// OwnNetwork is where the app's own components are: the networks this container
// is on, PostgreSQL's samenet, without their gateway.
type OwnNetwork struct {
	Nets    []netip.Prefix
	Gateway netip.Addr
}

func ReadOwnNetwork() OwnNetwork { return OwnNetwork{ownNetworks(), member.Gateway()} }

func ownNetworks() []netip.Prefix {
	var out []netip.Prefix
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return nil
	}
	for _, a := range addrs {
		if p, err := netip.ParsePrefix(a.String()); err == nil {
			out = append(out, p.Masked())
		}
	}
	return out
}

// WatchOutsideLogins runs for the agent's life. One psql keeps looking; it ends
// with PostgreSQL or at follow's limit and is started again, at once when it
// looked for most of that limit.
func WatchOutsideLogins() {
	o := &OutsideLogins{Seen: map[string]*OutsideLogin{}, Logged: map[string]time.Time{}}
	for {
		started := time.Now()
		if cfg, err := member.Load(); err == nil && ClientAccessMode(cfg, pgdata.DataDir()) == AccessAny {
			o.follow(cfg)
		}
		if time.Since(started) < outsideLoginLook/2 {
			time.Sleep(10 * time.Second)
		}
	}
}

// follow reads one psql's output for outsideLoginLook, after which the
// members' addresses and the mode are read again.
func (o *OutsideLogins) follow(cfg *config.Config) {
	ctx, cancel := context.WithTimeout(context.Background(), outsideLoginLook)
	defer cancel()
	own := ReadOwnNetwork()
	// A client's own TLS through a proxy comes from a member's address here, and
	// would come in a tunnel under members.
	addresses := append(memberAddresses(cfg), clientAddresses(cfg)...)
	pg.LocalStream(ctx, cfg.PostgresPort, outsideLoginQuery, func(line string) {
		l, ok := parseLoginSeen(line)
		if !ok || !RefusedUnderMembers(l, cfg.TLSEnabled, own, addresses) || !o.Note(l, time.Now()) {
			return
		}
		l.Role = "role " + l.Role
		LogOutsideLogin(l)
		o.store(cfg)
	})
}

func LogOutsideLogin(l LoginSeen) {
	how := "without TLS"
	if l.TLS {
		how = "over TLS"
	}
	pkglog.Warnf("SECURITY: %s from %s %s: CLIENT_ACCESS=members would refuse it unless CLIENT_ADDRESSES lists it", l.Role, l.Addr, how)
}

func (o *OutsideLogins) store(cfg *config.Config) {
	PutOutsideLogins(cfg, keys.OutsideLogins(cfg.PatroniScope, cfg.MemberName), o.List())
}

func PutOutsideLogins(cfg *config.Config, key string, seen []OutsideLogin) {
	b, err := json.Marshal(seen)
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = member.Etcd(cfg).Set(ctx, key, string(b))
}
