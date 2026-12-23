package access

import (
	"net"
	"os"
	"strings"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/proc"
)

// patroniAPIAllowlist is the REST API allowlist: this member's agent and every
// member in etcdHosts (comma-separated host:port), as a YAML flow sequence.
func patroniAPIAllowlist(etcdHosts string) string {
	seen := map[string]bool{"127.0.0.1": true}
	quoted := []string{"'127.0.0.1'"}
	for _, entry := range config.List(etcdHosts) {
		host, _, err := net.SplitHostPort(entry)
		if err != nil || net.ParseIP(host) == nil || seen[host] {
			continue
		}
		seen[host] = true
		quoted = append(quoted, "'"+host+"'")
	}
	return "[" + strings.Join(quoted, ", ") + "]"
}

// UpdatePatroniYAMLMembers rewrites Patroni's etcd hosts and REST API access
// and has Patroni reload them.
func UpdatePatroniYAMLMembers(path, hosts string, access restAccess) {
	data, err := os.ReadFile(path)
	if err != nil {
		return
	}
	out := []string{}
	for _, line := range strings.Split(string(data), "\n") {
		switch {
		case strings.HasPrefix(strings.TrimSpace(line), "hosts:"):
			out = append(out, "  hosts: "+hosts)
		case strings.HasPrefix(strings.TrimSpace(line), "allowlist:"):
			out = append(out, "  allowlist: "+access.Allowlist)
		case strings.HasPrefix(strings.TrimSpace(line), "allowlist_include_members:"):
			out = append(out, "  allowlist_include_members: "+access.IncludeMembers)
		case strings.HasPrefix(strings.TrimSpace(line), "verify_client:"):
			out = append(out, "  verify_client: "+access.VerifyClient)
		default:
			out = append(out, line)
		}
	}
	_ = os.WriteFile(path, []byte(strings.Join(out, "\n")), 0o644)
	reloadPatroni()
}

// reloadPatroni has supervisord signal Patroni to reload its configuration.
func reloadPatroni() {
	proc.Signal("HUP", proc.Patroni)
}
