package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"os/user"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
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

// outsideLogin is one kind of login that would be refused.
type outsideLogin struct {
	Address string `json:"address"`
	Role    string `json:"role"`
	TLS     bool   `json:"tls"`
	First   int64  `json:"first"`
	Last    int64  `json:"last"`
}

// loginSeen is an open connection, as PostgreSQL shows it.
type loginSeen struct {
	addr netip.Addr
	role string
	tls  bool
	cert bool
}

const outsideLoginQuery = `SELECT host(a.client_addr), a.usename, coalesce(s.ssl, false), s.client_dn IS NOT NULL
FROM pg_stat_activity a LEFT JOIN pg_stat_ssl s USING (pid)
WHERE a.backend_type = 'client backend' AND a.client_addr IS NOT NULL AND a.usename IS NOT NULL
GROUP BY 1, 2, 3, 4 \watch 1
`

func parseLoginSeen(line string) (loginSeen, bool) {
	fields := strings.Split(strings.TrimSpace(line), "|")
	if len(fields) != 4 {
		return loginSeen{}, false
	}
	addr, err := netip.ParseAddr(fields[0])
	if err != nil {
		return loginSeen{}, false
	}
	return loginSeen{addr.Unmap(), fields[1], fields[2] == "t", fields[3] == "t"}, true
}

// refusedUnderMembers is loginRules' decision with Members and Certs set, for a
// connection that is already open.
func refusedUnderMembers(l loginSeen, tls bool, ownNets, addresses []netip.Prefix) bool {
	if l.addr.IsLoopback() || l.cert {
		return false
	}
	for _, n := range ownNets {
		if n.Contains(l.addr) {
			return false
		}
	}
	for _, n := range addresses {
		if n.Contains(l.addr) {
			return tls && !l.tls
		}
	}
	return true
}

// outsideLogins is what this member has seen.
type outsideLogins struct {
	seen   map[string]*outsideLogin
	logged map[string]time.Time
}

// note records l and reports whether it is time to log it.
func (o *outsideLogins) note(l loginSeen, now time.Time) bool {
	key := fmt.Sprintf("%s %s %t", l.addr, l.role, l.tls)
	for k, v := range o.seen {
		if now.Sub(time.Unix(v.Last, 0)) > outsideLoginForget {
			delete(o.seen, k)
			delete(o.logged, k)
		}
	}
	entry, ok := o.seen[key]
	if !ok {
		if len(o.seen) >= outsideLoginMax {
			return false
		}
		entry = &outsideLogin{Address: l.addr.String(), Role: l.role, TLS: l.tls, First: now.Unix()}
		o.seen[key] = entry
	}
	entry.Last = now.Unix()
	if last, ok := o.logged[key]; ok && now.Sub(last) < outsideLoginEvery {
		return false
	}
	o.logged[key] = now
	return true
}

func (o *outsideLogins) list() []outsideLogin {
	out := make([]outsideLogin, 0, len(o.seen))
	for _, v := range o.seen {
		out = append(out, *v)
	}
	return out
}

func outsideLoginsKey(scope, member string) string {
	return "/flux-pg/" + scope + "/outside_logins/" + member
}

// proxyOutsideLoginsKey is under the member's own key: one read of the prefix
// shows what every member has seen at PostgreSQL's port and at its proxy.
func proxyOutsideLoginsKey(scope, member string) string {
	return outsideLoginsKey(scope, member) + "/proxy"
}

// ownNetworks are the networks this container is on: PostgreSQL's samenet.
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

// watchOutsideLogins runs for the agent's life. One psql keeps looking; it ends
// with PostgreSQL or at follow's limit and is started again, at once when it
// looked for most of that limit.
func watchOutsideLogins() {
	o := &outsideLogins{seen: map[string]*outsideLogin{}, logged: map[string]time.Time{}}
	for {
		started := time.Now()
		cfg := config.FromEnv()
		if err := config.LoadClusterEnv(cfg); err == nil && clientAccessMode(cfg, pgDataDir()) == accessAny {
			o.follow(cfg)
		}
		if time.Since(started) < outsideLoginLook/2 {
			time.Sleep(10 * time.Second)
		}
	}
}

// follow reads one psql's output for outsideLoginLook, after which the
// members' addresses and the mode are read again.
func (o *outsideLogins) follow(cfg *config.Config) {
	ctx, cancel := context.WithTimeout(context.Background(), outsideLoginLook)
	defer cancel()
	ownNets, addresses := ownNetworks(), accessAddresses(cfg)
	readLines(ctx, loginWatch(ctx, cfg.PostgresPort), outsideLoginQuery, func(line string) {
		l, ok := parseLoginSeen(line)
		if !ok || !refusedUnderMembers(l, cfg.SSLEnabled, ownNets, addresses) || !o.note(l, time.Now()) {
			return
		}
		l.role = "role " + l.role
		logOutsideLogin(l)
		o.store(cfg)
	})
}

// loginWatch is the psql that looks, run as postgres by the agent itself, so
// that ctx ends psql and with it its session. Under su or runuser ctx ends
// that program and psql goes on.
func loginWatch(ctx context.Context, port int) *exec.Cmd {
	cmd := exec.CommandContext(ctx, "psql", "-X", "-q", "-At", "-v", "ON_ERROR_STOP=1",
		"-h", "/var/run/postgresql", "-d", "postgres", "-p", strconv.Itoa(port))
	cmd.Dir = "/tmp"
	if u, err := user.Lookup("postgres"); err == nil && os.Geteuid() == 0 {
		uid, _ := strconv.Atoi(u.Uid)
		gid, _ := strconv.Atoi(u.Gid)
		cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: uint32(uid), Gid: uint32(gid)}}
	}
	return cmd
}

// readLines starts cmd with input and gives handle each line it writes, until
// cmd ends or ctx does, whatever still holds cmd's output open.
func readLines(ctx context.Context, cmd *exec.Cmd, input string, handle func(string)) {
	cmd.WaitDelay = time.Second
	cmd.Stdin = strings.NewReader(input)
	out, err := cmd.StdoutPipe()
	if err != nil || cmd.Start() != nil {
		return
	}
	defer cmd.Wait()
	go func() {
		<-ctx.Done()
		out.Close()
	}()
	for lines := bufio.NewScanner(out); lines.Scan(); {
		handle(lines.Text())
	}
}

func logOutsideLogin(l loginSeen) {
	how := "without TLS"
	if l.tls {
		how = "over TLS"
	}
	pkglog.Warnf("SECURITY: %s from %s %s: CLIENT_ACCESS=members would refuse it unless CLIENT_ADDRESSES lists it", l.role, l.addr, how)
}

func (o *outsideLogins) store(cfg *config.Config) {
	putOutsideLogins(cfg, outsideLoginsKey(cfg.PatroniScope, cfg.MyName), o.list())
}

func putOutsideLogins(cfg *config.Config, key string, seen []outsideLogin) {
	b, err := json.Marshal(seen)
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = localEtcd(cfg).Set(ctx, key, string(b))
}
