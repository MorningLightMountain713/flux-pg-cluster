package main

import (
	"context"
	"os"
	"strings"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/patroni"
)

// Who may call Patroni's REST API write endpoints (restart, reinitialize,
// switchover, failover, config, failsafe).
//
// With TLS on, every member of this release presents its certificate (issued
// by the cluster's CA) on its own calls, and advertises that it does. Once
// every voting member advertises it, each member requires a client
// certificate for the write endpoints (verify_client: optional; reads stay
// open) and drops the address allowlist: an address on Flux is shared by every
// app on the node. Until then, and with TLS off, the write endpoints answer
// the members' addresses and this member's own agent. Only members Patroni
// lists as running count: a member that is down makes no calls, and a member
// running without the advert runs an older image.

// restClientCertFile marks that this member requires client certificates.
const restClientCertFile = "/tmp/flux-rest-client-cert"

type restAccess struct {
	Allowlist      string // YAML flow sequence
	IncludeMembers string // allowlist_include_members
	VerifyClient   string // verify_client
}

func patroniRESTAccess(clientCert bool, etcdHosts string) restAccess {
	if clientCert {
		return restAccess{Allowlist: "[]", IncludeMembers: "false", VerifyClient: "optional"}
	}
	return restAccess{Allowlist: patroniAPIAllowlist(etcdHosts), IncludeMembers: "true", VerifyClient: "none"}
}

func restClientCertEnforced() bool { return fileExists(restClientCertFile) }

// patroniCtlSection makes Patroni present the member certificate on its own
// REST API calls to the other members.
func patroniCtlSection(cfg *config.Config) string {
	if !cfg.SSLEnabled {
		return ""
	}
	return "ctl:\n  certfile: " + patroni.ClientCertFile + "\n  keyfile: " + patroni.ClientKeyFile + "\n"
}

// everyMemberPresentsClientCert reports whether every voting member that
// Patroni lists as running advertises that it presents its certificate. known
// is false when no voting member is listed: nothing is decided.
func everyMemberPresentsClientCert(members []string, running map[string]bool, adverts map[string]memberAdvert) (want, known bool) {
	for _, m := range members {
		if !running[m] {
			continue
		}
		known = true
		if !adverts[m].RESTClientCert {
			return false, true
		}
	}
	return known, known
}

// reconcileRESTAccess applies the REST API access the members' adverts call
// for. Nothing changes when they cannot be read.
func reconcileRESTAccess(cfg *config.Config, ec *etcdmgr.Client) {
	if !cfg.SSLEnabled {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	list, err := ec.MemberList(ctx)
	if err != nil {
		return
	}
	// Who runs is read before the adverts: a member writes its advert before its
	// Patroni starts, so one seen running has written it by now.
	pc := patroni.New(cfg.SSLEnabled, cfg.PatroniAPIPort)
	defer pc.Close()
	c, err := pc.Cluster(ctx, "127.0.0.1")
	if err != nil {
		return
	}
	running := map[string]bool{}
	for _, m := range c.Members {
		running[m.Name] = true
	}
	var members []string
	adverts := map[string]memberAdvert{}
	for _, m := range list {
		if m.Name == "" || m.IsLearner || m.Unstarted {
			continue
		}
		members = append(members, m.Name)
		raw, err := ec.Get(ctx, memberAdvertKey(cfg, m.Name))
		if err != nil {
			return
		}
		var adv memberAdvert
		if raw != "" && decodeEtcdJSON(raw, &adv) == nil {
			adverts[m.Name] = adv
		}
	}
	want, known := everyMemberPresentsClientCert(members, running, adverts)
	if !known {
		return
	}
	if _, err := os.Stat("/etc/patroni/patroni.yml"); err != nil {
		return
	}
	if want == restClientCertEnforced() && patroniYAMLHasAccess("/etc/patroni/patroni.yml", patroniRESTAccess(want, cfg.EtcdHosts)) {
		return
	}
	if want {
		if err := os.WriteFile(restClientCertFile, nil, 0o644); err != nil {
			return
		}
		pkglog.Infof("every member presents its certificate: Patroni's REST API write endpoints now require one")
	} else {
		_ = os.Remove(restClientCertFile)
		pkglog.Infof("a member does not present a certificate: Patroni's REST API write endpoints answer the members' addresses")
	}
	updatePatroniYAMLMembers("/etc/patroni/patroni.yml", cfg.PatroniEtcdHosts, patroniRESTAccess(want, cfg.EtcdHosts))
}

// patroniYAMLHasAccess reports whether path already carries access.
func patroniYAMLHasAccess(path string, access restAccess) bool {
	b, err := os.ReadFile(path)
	if err != nil {
		return false
	}
	s := string(b)
	return strings.Contains(s, "\n  allowlist: "+access.Allowlist+"\n") &&
		strings.Contains(s, "\n  allowlist_include_members: "+access.IncludeMembers+"\n") &&
		strings.Contains(s, "\n  verify_client: "+access.VerifyClient+"\n")
}
