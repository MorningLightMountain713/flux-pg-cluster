package access

import (
	"encoding/json"
	"net/netip"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/identity"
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
		rules LoginRules
		want  []string
	}{
		"open": {LoginRules{TLS: true, Certs: true, Tunnels: true, MemberAddresses: addresses, Gateways: addresses}, []string{
			"local all postgres peer",
			"hostssl replication replicator 0.0.0.0/0 md5 clientcert=verify-ca",
			"hostssl all all 0.0.0.0/0 md5",
			"host all all 0.0.0.0/0 md5"}},
		"open, a member of an earlier image": {LoginRules{TLS: true}, []string{
			"local all postgres peer",
			"hostssl replication replicator 0.0.0.0/0 md5",
			"hostssl all all 0.0.0.0/0 md5",
			"host all all 0.0.0.0/0 md5"}},
		"open, without TLS": {LoginRules{}, []string{
			"local all postgres peer",
			"host replication replicator 0.0.0.0/0 md5",
			"host all all 0.0.0.0/0 md5"}},
		"members": {LoginRules{TLS: true, Members: true, Certs: true, Tunnels: true, MemberAddresses: addresses[:1], Listed: addresses[1:],
			Gateways: prefixes("172.23.2.1/32")}, []string{
			"local all postgres peer",
			"hostssl replication replicator 0.0.0.0/0 md5 clientcert=verify-ca",
			"host all all 127.0.0.1/32 md5",
			"hostssl all all 198.51.100.0/24 md5 # flux-agent",
			"hostssl all all 172.23.2.1/32 md5 clientcert=verify-ca # flux-agent",
			"host all all 172.23.2.1/32 reject # flux-agent",
			"host all all samenet md5",
			"hostssl all all 0.0.0.0/0 md5 clientcert=verify-ca"}},
		"members, a proxy without tunnels": {LoginRules{TLS: true, Members: true, Certs: true, MemberAddresses: addresses[:1], Listed: addresses[1:],
			Gateways: prefixes("172.23.2.1/32")}, []string{
			"local all postgres peer",
			"hostssl replication replicator 0.0.0.0/0 md5 clientcert=verify-ca",
			"host all all 127.0.0.1/32 md5",
			"hostssl all all 198.51.100.0/24 md5 # flux-agent",
			"host all all samenet md5",
			"hostssl all all 192.0.2.1/32 md5 # flux-agent",
			"hostssl all all 0.0.0.0/0 md5 clientcert=verify-ca"}},
		"members, a member of an earlier image": {LoginRules{TLS: true, Members: true, Tunnels: true, MemberAddresses: addresses[:1]}, []string{
			"local all postgres peer",
			"hostssl replication replicator 0.0.0.0/0 md5",
			"host all all 127.0.0.1/32 md5",
			"host all all samenet md5",
			"hostssl all all 192.0.2.1/32 md5 # flux-agent"}},
		"members, without TLS": {LoginRules{Members: true, Tunnels: true, MemberAddresses: addresses[:1], Gateways: addresses[:1]}, []string{
			"local all postgres peer",
			"host all all 127.0.0.1/32 md5",
			"host all all samenet md5",
			"host all all 192.0.2.1/32 md5 # flux-agent",
			"host replication replicator 192.0.2.1/32 md5 # flux-agent"}},
	} {
		if got := c.rules.Lines(); !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s:\n%s\nwant\n%s", name, strings.Join(got, "\n"), strings.Join(c.want, "\n"))
		}
		for _, rule := range c.rules.Lines() {
			if !generatedRule(rule) {
				t.Errorf("%s: %q is taken for the owner's", name, rule)
			}
		}
		if LacksRules(c.rules.Lines(), c.rules.TLS) {
			t.Errorf("%s: a member that starts would write the first rules over these", name)
		}
	}
}

func TestTheOwnersRulesStayWhereTheyWere(t *testing.T) {
	existing := append(append([]string{"host reports bi 203.0.113.9/32 scram-sha-256"}, LoginRules{TLS: true}.Lines()...),
		"host all all 203.0.113.0/24 reject")
	want := LoginRules{TLS: true, Members: true, Certs: true, MemberAddresses: prefixes("192.0.2.1/32")}.Lines()
	got := PlaceRules(existing, want)
	if got[0] != existing[0] || got[len(got)-1] != "host all all 203.0.113.0/24 reject" || !reflect.DeepEqual(got[1:len(got)-1], want) {
		t.Fatalf("%s", strings.Join(got, "\n"))
	}
	more := LoginRules{TLS: true, Members: true, Certs: true, MemberAddresses: prefixes("192.0.2.1/32", "192.0.2.2/32")}.Lines()
	again := PlaceRules(got, more)
	if len(again) != len(got)+1 || again[len(again)-2] != hbaAnyCert {
		t.Fatalf("a new member's rule must come before the one that asks everybody for a certificate:\n%s", strings.Join(again, "\n"))
	}
}

func TestAProductionClustersRulesAreReplacedAndAReleasesAreKept(t *testing.T) {
	production := []string{"local all postgres peer", "hostssl replication replicator 0.0.0.0/0 cert clientcert=verify-full",
		"hostssl all all 0.0.0.0/0 md5", "host replication replicator 0.0.0.0/0 md5", "host all all 0.0.0.0/0 md5"}
	if !LacksRules(production, true) {
		t.Fatal("the rule that asks for the replicator's certificate refuses every member of this release")
	}
	cfg := &config.Config{TLSEnabled: true}
	if got := PlaceRules(production, InitialRules(cfg, t.TempDir())); !reflect.DeepEqual(got, LoginRules{TLS: true}.Lines()) {
		t.Fatalf("%s", strings.Join(got, "\n"))
	}
	if !LacksRules(nil, true) || !LacksRules([]string{"local all custom peer"}, false) {
		t.Fatal("a configuration without rules for replication needs them")
	}
	if !LacksRules(LoginRules{}.Lines(), true) {
		t.Fatal("with TLS switched on, replication without it must go")
	}
}

func TestWhoDecidesWhetherOutsidersMayLogIn(t *testing.T) {
	created, older := t.TempDir(), t.TempDir()
	for dir, access := range map[string]string{created: AccessMembers, older: ""} {
		if err := identity.StoreHistory(dir, identity.ClusterHistory{Version: 1, App: "a", Scope: "s", SystemID: "7", ClientAccess: access}); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct{ spec, dir, want string }{
		{"", created, AccessMembers}, {"", older, AccessAny}, {"", t.TempDir(), AccessAny},
		{"any", created, AccessAny}, {"members", older, AccessMembers}, {" Members ", older, AccessMembers},
		{"nonsense", created, AccessMembers}, {"nonsense", older, AccessAny},
	} {
		if got := ClientAccessMode(&config.Config{ClientAccess: c.spec}, c.dir); got != c.want {
			t.Errorf("CLIENT_ACCESS=%q: %s, want %s", c.spec, got, c.want)
		}
	}
}

func TestTheListedAddresses(t *testing.T) {
	got := clientAddresses(&config.Config{ClientAddresses: "203.0.113.7, 198.51.100.9/24,2001:db8::1,nonsense,"})
	if !reflect.DeepEqual(got, prefixes("203.0.113.7/32", "198.51.100.0/24")) {
		t.Fatalf("%v", got)
	}
	cfg := &config.Config{EtcdVoters: "192.0.2.2,192.0.2.1", EtcdHosts: "192.0.2.1:2379,192.0.2.3:2379", ClientAddresses: "192.0.2.1"}
	if got := memberAddresses(cfg); !reflect.DeepEqual(got, prefixes("192.0.2.1/32", "192.0.2.2/32", "192.0.2.3/32")) {
		t.Fatalf("the members' %v", got)
	}
	if got := ProxyAddresses(cfg); len(got) != 4 {
		t.Fatalf("without TLS a proxy goes by the members' addresses too: %v", got)
	}
	cfg.TLSEnabled = true
	if got := ProxyAddresses(cfg); !reflect.DeepEqual(got, prefixes("192.0.2.1/32")) {
		t.Fatalf("a proxy's clients may come from %v, not from the owner's list alone", got)
	}
}

func TestAWrittenRuleSetIsNotWrittenAgain(t *testing.T) {
	want := LoginRules{TLS: true, Members: true, Certs: true, MemberAddresses: prefixes("192.0.2.1/32")}.Lines()
	out, changed, err := withLoginRules(`{"ttl":30,"postgresql":{"pg_hba":["local all postgres peer"],"use_slots":true}}`, want)
	if err != nil || !changed {
		t.Fatalf("%v %v", changed, err)
	}
	var root map[string]any
	_ = json.Unmarshal([]byte(out), &root)
	if !reflect.DeepEqual(HBAOf(root), want) || root["postgresql"].(map[string]any)["use_slots"] != true {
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
	own, addresses := OwnNetwork{prefixes("172.23.4.0/24"), netip.MustParseAddr("172.23.4.1")}, prefixes("192.0.2.1/32")
	for line, refused := range map[string]bool{
		"127.0.0.1|app|f|f": false, "172.23.4.9|app|f|f": false, "172.23.4.1|app|t|f": true, "172.23.4.1|app|f|f": true,
		"172.23.4.1|app|t|t": false, "192.0.2.1|app|t|f": false, "192.0.2.1|app|f|f": true,
		"203.0.113.5|app|t|f": true, "203.0.113.5|app|t|t": false, "203.0.113.5|app|f|f": true,
	} {
		l, ok := parseLoginSeen(line)
		if !ok {
			t.Fatal(line)
		}
		if got := RefusedUnderMembers(l, true, own, addresses); got != refused {
			t.Errorf("%s: refused %v, want %v", line, got, refused)
		}
	}
	if l, _ := parseLoginSeen("172.23.4.1|app|t|f"); RefusedUnderMembers(l, true, own, prefixes("172.23.4.1/32")) {
		t.Error("a gateway the owner lists is refused")
	}
	if l, _ := parseLoginSeen("192.0.2.1|app|f|f"); RefusedUnderMembers(l, false, own, addresses) {
		t.Error("without TLS in the cluster a member's address is enough")
	}
	for _, line := range []string{"", "Tue 22 Dec 2026 (every 1s)", "a|b|c|d"} {
		if _, ok := parseLoginSeen(line); ok {
			t.Errorf("%q was read as a login", line)
		}
	}
}

func TestAnOutsideLoginIsLoggedOnceAnHourAndForgottenAfterAMonth(t *testing.T) {
	o := &OutsideLogins{Seen: map[string]*OutsideLogin{}, Logged: map[string]time.Time{}}
	l, _ := parseLoginSeen("203.0.113.5|app|f|f")
	start := time.Unix(1_800_000_000, 0)
	if !o.Note(l, start) || o.Note(l, start.Add(time.Minute)) || !o.Note(l, start.Add(61*time.Minute)) {
		t.Fatal("logged at once, then once an hour")
	}
	if got := o.List(); len(got) != 1 || got[0].First != start.Unix() || got[0].Last != start.Add(61*time.Minute).Unix() {
		t.Fatalf("%+v", got)
	}
	other, _ := parseLoginSeen("203.0.113.6|app|f|f")
	if !o.Note(other, start.Add(40*24*time.Hour)) || len(o.List()) != 1 {
		t.Fatalf("%+v", o.List())
	}
	for i := range outsideLoginMax + 10 {
		o.Note(LoginSeen{Addr: netip.AddrFrom4([4]byte{198, 51, 100, byte(i)}), Role: "x"}, start.Add(40*24*time.Hour))
	}
	if len(o.List()) != outsideLoginMax {
		t.Fatalf("%d kept", len(o.List()))
	}
}

func TestAGatewayOnceRefusedStaysRefused(t *testing.T) {
	rules := LoginRules{TLS: true, Members: true, Certs: true, Tunnels: true, Gateways: prefixes("172.23.2.1/32", "172.23.9.1/32")}.Lines()
	raw, _ := json.Marshal(map[string]any{"postgresql": map[string]any{"pg_hba": append([]string{"host all all 203.0.113.0/24 reject"}, rules...)}})
	if got := gatewaysIn(string(raw)); !reflect.DeepEqual(got, []string{"172.23.2.1", "172.23.9.1"}) {
		t.Fatalf("%v", got)
	}
	if got := singleAddresses([]string{"172.23.9.1", "", "172.23.2.1", "172.23.9.1"}); !reflect.DeepEqual(got, prefixes("172.23.2.1/32", "172.23.9.1/32")) {
		t.Fatalf("%v", got)
	}
}
