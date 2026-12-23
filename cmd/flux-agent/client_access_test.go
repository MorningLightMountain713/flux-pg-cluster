package main

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
)

func prefixes(values ...string) []netip.Prefix {
	out := make([]netip.Prefix, len(values))
	for i, v := range values {
		out[i] = netip.MustParsePrefix(v)
	}
	return out
}

func TestTheRulesOfEachKindOfCluster(t *testing.T) {
	addresses := prefixes("192.0.2.1/32", "198.51.100.0/24")
	for name, c := range map[string]struct {
		rules loginRules
		want  []string
	}{
		"open": {loginRules{TLS: true, Certs: true, Addresses: addresses}, []string{
			"local all postgres peer",
			"hostssl replication replicator 0.0.0.0/0 md5 clientcert=verify-ca",
			"hostssl all all 0.0.0.0/0 md5",
			"host all all 0.0.0.0/0 md5"}},
		"open, a member of an earlier image": {loginRules{TLS: true}, []string{
			"local all postgres peer",
			"hostssl replication replicator 0.0.0.0/0 md5",
			"hostssl all all 0.0.0.0/0 md5",
			"host all all 0.0.0.0/0 md5"}},
		"open, without TLS": {loginRules{}, []string{
			"local all postgres peer",
			"host replication replicator 0.0.0.0/0 md5",
			"host all all 0.0.0.0/0 md5"}},
		"members": {loginRules{TLS: true, Members: true, Certs: true, Addresses: addresses}, []string{
			"local all postgres peer",
			"hostssl replication replicator 0.0.0.0/0 md5 clientcert=verify-ca",
			"host all all 127.0.0.1/32 md5",
			"host all all samenet md5",
			"hostssl all all 192.0.2.1/32 md5 # flux-agent",
			"hostssl all all 198.51.100.0/24 md5 # flux-agent",
			"hostssl all all 0.0.0.0/0 md5 clientcert=verify-ca"}},
		"members, a member of an earlier image": {loginRules{TLS: true, Members: true, Addresses: addresses[:1]}, []string{
			"local all postgres peer",
			"hostssl replication replicator 0.0.0.0/0 md5",
			"host all all 127.0.0.1/32 md5",
			"host all all samenet md5",
			"hostssl all all 192.0.2.1/32 md5 # flux-agent"}},
		"members, without TLS": {loginRules{Members: true, Addresses: addresses[:1]}, []string{
			"local all postgres peer",
			"host all all 127.0.0.1/32 md5",
			"host all all samenet md5",
			"host all all 192.0.2.1/32 md5 # flux-agent",
			"host replication replicator 192.0.2.1/32 md5 # flux-agent"}},
	} {
		if got := c.rules.lines(); !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s:\n%s\nwant\n%s", name, strings.Join(got, "\n"), strings.Join(c.want, "\n"))
		}
		for _, rule := range c.rules.lines() {
			if !generatedRule(rule) {
				t.Errorf("%s: %q is taken for the owner's", name, rule)
			}
		}
		if lacksRules(c.rules.lines(), c.rules.TLS) {
			t.Errorf("%s: a member that starts would write the first rules over these", name)
		}
	}
}

func TestTheOwnersRulesStayWhereTheyWere(t *testing.T) {
	existing := append(append([]string{"host reports bi 203.0.113.9/32 scram-sha-256"}, loginRules{TLS: true}.lines()...),
		"host all all 203.0.113.0/24 reject")
	want := loginRules{TLS: true, Members: true, Certs: true, Addresses: prefixes("192.0.2.1/32")}.lines()
	got := placeRules(existing, want)
	if got[0] != existing[0] || got[len(got)-1] != "host all all 203.0.113.0/24 reject" || !reflect.DeepEqual(got[1:len(got)-1], want) {
		t.Fatalf("%s", strings.Join(got, "\n"))
	}
	more := loginRules{TLS: true, Members: true, Certs: true, Addresses: prefixes("192.0.2.1/32", "192.0.2.2/32")}.lines()
	again := placeRules(got, more)
	if len(again) != len(got)+1 || again[len(again)-2] != hbaAnyCert {
		t.Fatalf("a new member's rule must come before the one that asks everybody for a certificate:\n%s", strings.Join(again, "\n"))
	}
}

func TestAProductionClustersRulesAreReplacedAndAReleasesAreKept(t *testing.T) {
	production := []string{"local all postgres peer", "hostssl replication replicator 0.0.0.0/0 cert clientcert=verify-full",
		"hostssl all all 0.0.0.0/0 md5", "host replication replicator 0.0.0.0/0 md5", "host all all 0.0.0.0/0 md5"}
	if !lacksRules(production, true) {
		t.Fatal("the rule that asks for the replicator's certificate refuses every member of this release")
	}
	cfg := &config.Config{SSLEnabled: true}
	if got := placeRules(production, initialRules(cfg, t.TempDir())); !reflect.DeepEqual(got, loginRules{TLS: true}.lines()) {
		t.Fatalf("%s", strings.Join(got, "\n"))
	}
	if !lacksRules(nil, true) || !lacksRules([]string{"local all custom peer"}, false) {
		t.Fatal("a configuration without rules for replication needs them")
	}
	if !lacksRules(loginRules{}.lines(), true) {
		t.Fatal("with TLS switched on, replication without it must go")
	}
}

func TestWhoDecidesWhetherOutsidersMayLogIn(t *testing.T) {
	created, older := t.TempDir(), t.TempDir()
	for dir, access := range map[string]string{created: accessMembers, older: ""} {
		if err := storeHistory(dir, clusterHistory{Version: 1, App: "a", Scope: "s", SystemID: "7", ClientAccess: access}); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct{ spec, dir, want string }{
		{"", created, accessMembers}, {"", older, accessAny}, {"", t.TempDir(), accessAny},
		{"any", created, accessAny}, {"members", older, accessMembers}, {" Members ", older, accessMembers},
		{"nonsense", created, accessMembers}, {"nonsense", older, accessAny},
	} {
		if got := clientAccessMode(&config.Config{ClientAccess: c.spec}, c.dir); got != c.want {
			t.Errorf("CLIENT_ACCESS=%q: %s, want %s", c.spec, got, c.want)
		}
	}
}

func TestTheListedAddresses(t *testing.T) {
	got := clientAddresses(&config.Config{ClientAddresses: "203.0.113.7, 198.51.100.9/24,2001:db8::1,nonsense,"})
	if !reflect.DeepEqual(got, prefixes("203.0.113.7/32", "198.51.100.0/24")) {
		t.Fatalf("%v", got)
	}
	all := accessAddresses(&config.Config{EtcdVoters: "192.0.2.2,192.0.2.1", EtcdHosts: "192.0.2.1:2379,192.0.2.3:2379", ClientAddresses: "192.0.2.1"})
	if !reflect.DeepEqual(all, prefixes("192.0.2.1/32", "192.0.2.2/32", "192.0.2.3/32")) {
		t.Fatalf("%v", all)
	}
}

func TestAWrittenRuleSetIsNotWrittenAgain(t *testing.T) {
	want := loginRules{TLS: true, Members: true, Certs: true, Addresses: prefixes("192.0.2.1/32")}.lines()
	out, changed, err := withLoginRules(`{"ttl":30,"postgresql":{"pg_hba":["local all postgres peer"],"use_slots":true}}`, want)
	if err != nil || !changed {
		t.Fatalf("%v %v", changed, err)
	}
	var root map[string]any
	_ = json.Unmarshal([]byte(out), &root)
	if !reflect.DeepEqual(hbaOf(root), want) || root["postgresql"].(map[string]any)["use_slots"] != true {
		t.Fatalf("%s", out)
	}
	if _, changed, err := withLoginRules(out, want); changed || err != nil {
		t.Fatalf("written again: %v %v", changed, err)
	}
	if _, changed, err := withLoginRules("", want); changed || err != nil {
		t.Fatal("Patroni writes the first configuration")
	}
	if _, _, err := withLoginRules("{", want); err == nil {
		t.Fatal("an unreadable configuration must fail")
	}
}

func TestTheReportNamesWhatTheRulesWouldRefuse(t *testing.T) {
	own, addresses := prefixes("172.23.4.0/24"), prefixes("192.0.2.1/32")
	for line, refused := range map[string]bool{
		"127.0.0.1|app|f|f": false, "172.23.4.9|app|f|f": false, "192.0.2.1|app|t|f": false, "192.0.2.1|app|f|f": true,
		"203.0.113.5|app|t|f": true, "203.0.113.5|app|t|t": false, "203.0.113.5|app|f|f": true,
	} {
		l, ok := parseLoginSeen(line)
		if !ok {
			t.Fatal(line)
		}
		if got := refusedUnderMembers(l, true, own, addresses); got != refused {
			t.Errorf("%s: refused %v, want %v", line, got, refused)
		}
	}
	if l, _ := parseLoginSeen("192.0.2.1|app|f|f"); refusedUnderMembers(l, false, own, addresses) {
		t.Error("without TLS in the cluster a member's address is enough")
	}
	for _, line := range []string{"", "Tue 22 Dec 2026 (every 1s)", "a|b|c|d"} {
		if _, ok := parseLoginSeen(line); ok {
			t.Errorf("%q was read as a login", line)
		}
	}
}

func TestAnOutsideLoginIsLoggedOnceAnHourAndForgottenAfterAMonth(t *testing.T) {
	o := &outsideLogins{seen: map[string]*outsideLogin{}, logged: map[string]time.Time{}}
	l, _ := parseLoginSeen("203.0.113.5|app|f|f")
	start := time.Unix(1_800_000_000, 0)
	if !o.note(l, start) || o.note(l, start.Add(time.Minute)) || !o.note(l, start.Add(61*time.Minute)) {
		t.Fatal("logged at once, then once an hour")
	}
	if got := o.list(); len(got) != 1 || got[0].First != start.Unix() || got[0].Last != start.Add(61*time.Minute).Unix() {
		t.Fatalf("%+v", got)
	}
	other, _ := parseLoginSeen("203.0.113.6|app|f|f")
	if !o.note(other, start.Add(40*24*time.Hour)) || len(o.list()) != 1 {
		t.Fatalf("%+v", o.list())
	}
	for i := range outsideLoginMax + 10 {
		o.note(loginSeen{addr: netip.AddrFrom4([4]byte{198, 51, 100, byte(i)}), role: "x"}, start.Add(40*24*time.Hour))
	}
	if len(o.list()) != outsideLoginMax {
		t.Fatalf("%d kept", len(o.list()))
	}
}

// The limit ends the reading although a program the command started still
// holds its output, and the command of the watch is psql itself, which the
// limit then ends.
func TestTheLoginWatchEndsAtItsLimit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	var lines []string
	done := make(chan struct{})
	go func() {
		readLines(ctx, exec.CommandContext(ctx, "sh", "-c", "read line; echo $line; sleep 20 & wait"), "seen\n", func(line string) {
			lines = append(lines, line)
		})
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the watch still reads 5 s after its limit of 0.3 s")
	}
	if strings.Join(lines, " ") != "seen" {
		t.Fatalf("read %q before the limit, want the one line", lines)
	}
	if cmd := loginWatch(ctx, 5432); cmd.Args[0] != "psql" {
		t.Fatalf("the watch runs %q: the limit would end that program and leave psql", cmd.Args)
	}
}

func TestAMovedClusterKeepsTheCertificateItsSourceShows(t *testing.T) {
	old := sourceCertDir
	defer func() { sourceCertDir = old }()
	sourceCertDir = t.TempDir()
	if got := peerCAs(&config.Config{}); len(got) != 1 {
		t.Fatalf("%v", got)
	}
	if err := os.MkdirAll(filepath.Join(sourceCertDir, "ca"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sourceCertDir, "ca", "ca.crt"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if got := peerCAs(&config.Config{}); len(got) != 2 || got[1] != sourceCertDir+"/ca/ca.crt" {
		t.Fatalf("with MOVE_FROM gone its CA is still needed: %v", got)
	}
}

func TestTheProxyHoldsItsClientsToTheClustersAccess(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	from := func(ip string) net.Addr { return net.TCPAddrFromAddrPort(netip.MustParseAddrPort(ip + ":40000")) }
	for mode, wants := range map[string]map[string]bool{
		"members": {"127.0.0.1": true, "192.0.2.1": true, "203.0.113.5": false, "203.0.113.9": true},
		"any":     {"127.0.0.1": true, "192.0.2.1": true, "203.0.113.5": true, "203.0.113.9": true},
	} {
		a := newProxyAccess()
		a.dataDir = t.TempDir
		a.load = func() (*config.Config, error) {
			return &config.Config{SSLEnabled: true, ClientAccess: mode, EtcdVoters: "192.0.2.1", ClientAddresses: "203.0.113.9"}, nil
		}
		var stored []string
		a.store = func(_ *config.Config, kept []outsideLogin) {
			stored = nil
			for _, l := range kept {
				stored = append(stored, l.Address)
			}
		}
		for ip, want := range wants {
			if got := a.admits(from(ip), true, now); got != want {
				t.Errorf("CLIENT_ACCESS=%s, %s over TLS: admitted %v", mode, ip, got)
			}
		}
		if got := a.admits(from("192.0.2.1"), false, now); got != (mode == "any") {
			t.Errorf("CLIENT_ACCESS=%s, a member's address without TLS: admitted %v", mode, got)
		}
		var seen []string
		for _, l := range a.outside.list() {
			seen = append(seen, l.Address)
		}
		sort.Strings(seen)
		if want := map[string]string{"members": "", "any": "192.0.2.1 203.0.113.5"}[mode]; strings.Join(seen, " ") != want {
			t.Errorf("CLIENT_ACCESS=%s: reported %v, want %s", mode, seen, want)
		}
		sort.Strings(stored)
		if strings.Join(stored, " ") != strings.Join(seen, " ") {
			t.Errorf("CLIENT_ACCESS=%s: kept in etcd %v, reported %v", mode, stored, seen)
		}
	}
	a := newProxyAccess()
	a.load = func() (*config.Config, error) { return nil, os.ErrNotExist }
	if a.admits(from("203.0.113.5"), true, now) {
		t.Error("a proxy that does not know the cluster's setting let an outsider in")
	}
}

func TestAnOutsiderIsToldAtTheProxyAndNothingReachesThePrimary(t *testing.T) {
	ca := newTestCA(t)
	p := startPrimary(t, ca.server(t))
	access := newProxyAccess()
	access.dataDir = t.TempDir
	access.load = func() (*config.Config, error) {
		return &config.Config{SSLEnabled: true, ClientAccess: accessMembers}, nil
	}
	client, proxySide := net.Pipe()
	defer client.Close()
	outside := addressedConn{proxySide, net.TCPAddrFromAddrPort(netip.MustParseAddrPort("203.0.113.5:40000"))}
	go handleProxyConn(outside, p.addr, &config.Config{SSLEnabled: true, ProxyEnabled: true}, 0, access)
	_ = client.SetDeadline(time.Now().Add(10 * time.Second))
	go func() { _, _ = client.Write(startupMessage) }()
	if answer, _ := io.ReadAll(client); !strings.Contains(string(answer), "may not log in") {
		t.Fatalf("the outsider was told %q", answer)
	}
	select {
	case got := <-p.first:
		t.Fatalf("the primary got %q", got)
	default:
	}
}

// addressedConn is a connection from remote.
type addressedConn struct {
	net.Conn
	remote net.Addr
}

func (c addressedConn) RemoteAddr() net.Addr { return c.remote }
