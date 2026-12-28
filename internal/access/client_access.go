package access

import (
	"context"
	"encoding/json"
	"fmt"
	"net/netip"
	"slices"
	"strings"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	"github.com/RunOnFlux/flux-pg-cluster/internal/identity"
	"github.com/RunOnFlux/flux-pg-cluster/internal/keys"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
	"github.com/RunOnFlux/flux-pg-cluster/internal/pgdata"
	"github.com/RunOnFlux/flux-pg-cluster/internal/settings"
)

// Who may log in to PostgreSQL, whose port every member publishes to the
// internet.
//
// Members show the cluster's client certificate beside their password. The
// app's clients come through a member's proxy: from loopback or the
// container's own network on the primary's node, else from another member's
// address. Everybody else is refused under CLIENT_ACCESS=members, which a
// cluster this release creates has from the start, unless CLIENT_ADDRESSES
// lists them. Under CLIENT_ACCESS=any, which every older cluster keeps, a
// password is enough from anywhere, and outside_logins.go reports who relies
// on that.

const (
	AccessMembers = "members"
	AccessAny     = "any"
)

// ClientAccessMode is the cluster's CLIENT_ACCESS: the spec's, or what the
// cluster was created with.
func ClientAccessMode(cfg *config.Config, dataDir string) string {
	switch mode := strings.ToLower(strings.TrimSpace(cfg.ClientAccess)); mode {
	case AccessMembers, AccessAny:
		return mode
	case "":
	default:
		pkglog.Warnf("CLIENT_ACCESS is %q, not %q or %q: ignored", cfg.ClientAccess, AccessMembers, AccessAny)
	}
	if h, err := identity.ReadHistory(dataDir); err == nil && h.ClientAccess == AccessMembers {
		return AccessMembers
	}
	return AccessAny
}

// clientAddresses are CLIENT_ADDRESSES as networks: IPv4, as the members are.
func clientAddresses(cfg *config.Config) []netip.Prefix {
	var out []netip.Prefix
	for _, entry := range config.List(strings.ReplaceAll(cfg.ClientAddresses, " ", "")) {
		network, err := netip.ParsePrefix(entry)
		if addr, addrErr := netip.ParseAddr(entry); addrErr == nil {
			network, err = netip.PrefixFrom(addr, addr.BitLen()), nil
		}
		if err != nil || !network.Addr().Is4() {
			pkglog.Warnf("CLIENT_ADDRESSES holds %q, not an IPv4 address or network: ignored", entry)
			continue
		}
		out = append(out, network.Masked())
	}
	return out
}

// LoginRules is what decides the access rules (pg_hba) of the cluster.
type LoginRules struct {
	TLS     bool // the cluster has TLS
	Members bool // CLIENT_ACCESS=members
	Certs   bool // every running member shows its certificate
	// Tunnels: every running member's proxy carries a client's own TLS in a
	// tunnel. No rule then names a member's address, which other apps on its
	// node have too.
	Tunnels bool
	// MemberAddresses, Listed (CLIENT_ADDRESSES) and Gateways (the members'
	// container networks' own addresses) are for Members.
	MemberAddresses, Listed, Gateways []netip.Prefix
}

const (
	hbaLocal     = "local all postgres peer"
	hbaCert      = " clientcert=verify-ca"
	hbaLoopback  = "host all all 127.0.0.1/32 md5"
	hbaOwnNet    = "host all all samenet md5"
	hbaAnyCert   = "hostssl all all 0.0.0.0/0 md5" + hbaCert
	hbaAnyTLS    = "hostssl all all 0.0.0.0/0 md5"
	hbaAny       = "host all all 0.0.0.0/0 md5"
	hbaReplTLS   = "hostssl replication replicator 0.0.0.0/0 md5"
	hbaReplPlain = "host replication replicator 0.0.0.0/0 md5"
	// hbaOurs ends a rule that names an address, to tell it from the owner's.
	hbaOurs = " # flux-agent"
)

// fixedRules are the rules below that name no address.
var fixedRules = []string{hbaLocal, hbaLoopback, hbaOwnNet, hbaAnyCert, hbaAnyTLS, hbaAny, hbaReplTLS, hbaReplTLS + hbaCert, hbaReplPlain}

// Lines are the rules in order: PostgreSQL applies the first that matches a
// connection's type, database, role and address. The method md5 takes a
// password stored as SCRAM by SCRAM.
func (r LoginRules) Lines() []string {
	replication := hbaReplPlain
	if r.TLS {
		replication = hbaReplTLS
		if r.Certs {
			replication += hbaCert
		}
	}
	if !r.Members {
		if r.TLS {
			return []string{hbaLocal, replication, hbaAnyTLS, hbaAny}
		}
		return []string{hbaLocal, replication, hbaAny}
	}
	out := []string{hbaLocal}
	if r.TLS {
		out = append(out, replication)
	}
	out = append(out, hbaLoopback)
	allow := func(addresses []netip.Prefix) {
		for _, a := range addresses {
			if r.TLS {
				out = append(out, fmt.Sprintf("hostssl all all %s md5%s", a, hbaOurs))
			} else {
				out = append(out, fmt.Sprintf("host all all %s md5%s", a, hbaOurs), fmt.Sprintf("host replication replicator %s md5%s", a, hbaOurs))
			}
		}
	}
	allow(r.Listed)
	proven := r.TLS && r.Certs && r.Tunnels
	if proven {
		// A member that reaches its own node's address comes from the gateway.
		for _, g := range r.Gateways {
			out = append(out, fmt.Sprintf("hostssl all all %s md5%s%s", g, hbaCert, hbaOurs), fmt.Sprintf("host all all %s reject%s", g, hbaOurs))
		}
	}
	out = append(out, hbaOwnNet)
	if !proven {
		allow(r.MemberAddresses)
	}
	if r.TLS && r.Certs {
		out = append(out, hbaAnyCert)
	}
	return out
}

func generatedRule(rule string) bool {
	return strings.HasSuffix(rule, hbaOurs) || slices.Contains(fixedRules, rule)
}

// PlaceRules puts want where the generated rules are in existing. The owner's
// rules stay before or after them, as they were.
func PlaceRules(existing, want []string) []string {
	var before, after []string
	seen := false
	for _, rule := range existing {
		switch {
		case generatedRule(rule):
			seen = true
		case slices.Contains(supersededPatroniHBA, rule):
		case seen:
			after = append(after, rule)
		default:
			before = append(before, rule)
		}
	}
	return append(append(before, want...), after...)
}

// supersededPatroniHBA lists rules of earlier images: one that asks for a
// certificate in the replicator's name, which no member has.
var supersededPatroniHBA = []string{"hostssl replication replicator 0.0.0.0/0 cert clientcert=verify-full"}

// InitialRules are the rules of a cluster whose configuration has none of this
// release's, before the primary's agent writes the full ones: every member can
// replicate, of this release or an earlier one.
func InitialRules(cfg *config.Config, dataDir string) []string {
	r := LoginRules{TLS: cfg.TLSEnabled, Members: ClientAccessMode(cfg, dataDir) == AccessMembers}
	r.MemberAddresses, r.Listed = memberAddresses(cfg), clientAddresses(cfg)
	return r.Lines()
}

// LacksRules reports whether rules, a cluster's pg_hba, are not this release's.
func LacksRules(rules []string, tls bool) bool {
	replicates := false
	for _, rule := range rules {
		if slices.Contains(supersededPatroniHBA, rule) || tls && rule == hbaReplPlain {
			return true
		}
		if generatedRule(rule) && strings.Contains(rule, " replication ") {
			replicates = true
		}
	}
	return !replicates || !slices.Contains(rules, hbaLocal)
}

// memberAddresses are the members' own, sorted.
func memberAddresses(cfg *config.Config) []netip.Prefix {
	return singleAddresses(member.UnionIPs(member.PresentMembers(cfg), member.CandidateIPs(cfg)))
}

// singleAddresses are the addresses among values as prefixes, sorted, each once.
func singleAddresses(values []string) []netip.Prefix {
	var out []netip.Prefix
	for _, v := range values {
		if a, err := netip.ParseAddr(v); err == nil {
			out = append(out, netip.PrefixFrom(a, a.BitLen()))
		}
	}
	slices.SortFunc(out, func(a, b netip.Prefix) int { return a.Addr().Compare(b.Addr()) })
	return slices.Compact(out)
}

// NewClusterRules are the rules a cluster is created with, before any member runs.
func NewClusterRules(cfg *config.Config) []string {
	return LoginRules{TLS: cfg.TLSEnabled, Members: cfg.ClientAccess != AccessAny, Certs: cfg.TLSEnabled,
		MemberAddresses: memberAddresses(cfg), Listed: clientAddresses(cfg)}.Lines()
}

// ProxyAddresses are those a proxy's client may come from under
// CLIENT_ACCESS=members: the owner's list. Members come to a proxy in tunnels;
// without TLS there is no certificate, and their addresses are all there is.
func ProxyAddresses(cfg *config.Config) []netip.Prefix {
	if cfg.TLSEnabled {
		return clientAddresses(cfg)
	}
	return append(memberAddresses(cfg), clientAddresses(cfg)...)
}

func HBAOf(root map[string]any) []string {
	pg, _ := root["postgresql"].(map[string]any)
	values, _ := pg["pg_hba"].([]any)
	rules := make([]string, 0, len(values))
	for _, v := range values {
		if rule, ok := v.(string); ok {
			rules = append(rules, rule)
		}
	}
	return rules
}

// withLoginRules writes want into Patroni's configuration.
func withLoginRules(raw string, want []string) (string, bool, error) {
	root := map[string]any{}
	if strings.TrimSpace(raw) == "" {
		return "", false, nil
	}
	if err := json.Unmarshal([]byte(raw), &root); err != nil {
		return "", false, fmt.Errorf("decode Patroni DCS config: %w", err)
	}
	pg, ok := root["postgresql"].(map[string]any)
	if !ok {
		return "", false, nil
	}
	existing := HBAOf(root)
	next := PlaceRules(existing, want)
	if strings.Join(existing, "\n") == strings.Join(next, "\n") {
		return "", false, nil
	}
	pg["pg_hba"] = next
	b, err := json.Marshal(root)
	return string(b), err == nil, err
}

// gatewaysIn are the gateways the rules in Patroni's configuration refuse.
func gatewaysIn(raw string) []string {
	root := map[string]any{}
	if json.Unmarshal([]byte(raw), &root) != nil {
		return nil
	}
	var out []string
	for _, rule := range HBAOf(root) {
		if fields := strings.Fields(rule); strings.HasSuffix(rule, " reject"+hbaOurs) && len(fields) > 3 {
			out = append(out, strings.TrimSuffix(fields[3], "/32"))
		}
	}
	return out
}

// ReconcileClientAccess has the leader's agent write the rules: they name
// addresses, and the members' views of those may differ for a while.
func ReconcileClientAccess(cfg *config.Config, ec *etcdmgr.Client, specs settings.Agreement) {
	if specs == settings.SpecsDiffer {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	view, err := runningMembers(ctx, cfg, ec)
	if err != nil || view.leader != cfg.MemberName {
		return
	}
	certs, known := everyMember(view, func(a settings.MemberAdvert) bool { return a.PGClientCert })
	if !known {
		return
	}
	tunnels, _ := everyMember(view, func(a settings.MemberAdvert) bool { return a.ProxyTunnel })
	var gateways []string
	for _, advert := range view.adverts {
		gateways = append(gateways, advert.Gateway)
	}
	mode := ClientAccessMode(cfg, pgdata.DataDir())
	rules := LoginRules{TLS: cfg.TLSEnabled, Members: mode == AccessMembers, Certs: certs, Tunnels: tunnels,
		MemberAddresses: memberAddresses(cfg), Listed: clientAddresses(cfg)}
	written, err := settings.UpdatePatroniConfig(ctx, ec, keys.PatroniConfig(cfg.PatroniScope), func(raw string) (string, bool, error) {
		known := rules
		// A member that is away advertises nothing and comes back to these rules.
		known.Gateways = singleAddresses(append(gatewaysIn(raw), gateways...))
		return withLoginRules(raw, known.Lines())
	})
	if err != nil {
		pkglog.Warnf("PostgreSQL's access rules: %v", err)
	} else if written {
		pkglog.Infof("PostgreSQL's access rules written: CLIENT_ACCESS=%s, members show a certificate: %v, and carry their clients in tunnels: %v, listed %v",
			mode, certs, tunnels, rules.Listed)
	}
}

// membersView is who runs, and what each advertises.
type membersView struct {
	members []string // etcd's voting members
	running map[string]bool
	adverts map[string]settings.MemberAdvert
	leader  string
}

// runningMembers reads who runs before what they advertise: a member writes its
// advert before its Patroni starts, so one seen running has written it by now.
func runningMembers(ctx context.Context, cfg *config.Config, ec *etcdmgr.Client) (membersView, error) {
	v := membersView{running: map[string]bool{}, adverts: map[string]settings.MemberAdvert{}}
	list, err := ec.MemberList(ctx)
	if err != nil {
		return v, err
	}
	pc := member.Patroni(cfg)
	defer pc.Close()
	c, err := pc.Cluster(ctx, "127.0.0.1")
	if err != nil {
		return v, err
	}
	for _, m := range c.Members {
		v.running[m.Name] = true
		if m.Role == "leader" || m.Role == "standby_leader" {
			v.leader = m.Name
		}
	}
	for _, m := range list {
		if m.Name == "" || m.IsLearner || m.Unstarted {
			continue
		}
		v.members = append(v.members, m.Name)
		raw, err := ec.Get(ctx, keys.Image(cfg.PatroniScope, m.Name))
		if err != nil {
			return v, err
		}
		var adv settings.MemberAdvert
		if raw != "" && settings.DecodeEtcdJSON(raw, &adv) == nil {
			v.adverts[m.Name] = adv
		}
	}
	return v, nil
}

// everyMember reports whether every voting member that runs advertises what has
// asks for. known is false when none is listed as running: nothing is decided.
func everyMember(v membersView, has func(settings.MemberAdvert) bool) (want, known bool) {
	for _, m := range v.members {
		if !v.running[m] {
			continue
		}
		known = true
		if !has(v.adverts[m]) {
			return false, true
		}
	}
	return known, known
}
