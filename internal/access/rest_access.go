package access

import (
	"context"
	"os"
	"strings"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	"github.com/RunOnFlux/flux-pg-cluster/internal/files"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
	"github.com/RunOnFlux/flux-pg-cluster/internal/patroni"
	"github.com/RunOnFlux/flux-pg-cluster/internal/settings"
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

type restAccess struct {
	Allowlist      string // YAML flow sequence
	IncludeMembers string // allowlist_include_members
	VerifyClient   string // verify_client
}

func PatroniRESTAccess(clientCert bool, etcdHosts string) restAccess {
	if clientCert {
		return restAccess{Allowlist: "[]", IncludeMembers: "false", VerifyClient: "optional"}
	}
	return restAccess{Allowlist: patroniAPIAllowlist(etcdHosts), IncludeMembers: "true", VerifyClient: "none"}
}

func RESTClientCertEnforced() bool { return files.Exists(paths.RESTClientCert) }

// PatroniCtlSection makes Patroni present the member certificate on its own
// REST API calls to the other members.
func PatroniCtlSection(cfg *config.Config) string {
	if !cfg.SSLEnabled {
		return ""
	}
	return "ctl:\n  certfile: " + patroni.ClientCertFile + "\n  keyfile: " + patroni.ClientKeyFile + "\n"
}

// ReconcileRESTAccess applies the REST API access the members' adverts call
// for. Nothing changes when they cannot be read.
func ReconcileRESTAccess(cfg *config.Config, ec *etcdmgr.Client) {
	if !cfg.SSLEnabled {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	view, err := runningMembers(ctx, cfg, ec)
	if err != nil {
		return
	}
	want, known := everyMember(view, func(a settings.MemberAdvert) bool { return a.RESTClientCert })
	if !known {
		return
	}
	if _, err := os.Stat(paths.PatroniConfig); err != nil {
		return
	}
	if want == RESTClientCertEnforced() && patroniYAMLHasAccess(paths.PatroniConfig, PatroniRESTAccess(want, cfg.EtcdHosts)) {
		return
	}
	if want {
		if err := os.WriteFile(paths.RESTClientCert, nil, 0o644); err != nil {
			return
		}
		pkglog.Infof("every member presents its certificate: Patroni's REST API write endpoints now require one")
	} else {
		_ = os.Remove(paths.RESTClientCert)
		pkglog.Infof("a member does not present a certificate: Patroni's REST API write endpoints answer the members' addresses")
	}
	UpdatePatroniYAMLMembers(paths.PatroniConfig, cfg.PatroniEtcdHosts, PatroniRESTAccess(want, cfg.EtcdHosts))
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
