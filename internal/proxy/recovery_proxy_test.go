package proxy

import (
	"strings"
	"testing"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
	"github.com/RunOnFlux/flux-pg-cluster/internal/patroni"
	"github.com/RunOnFlux/flux-pg-cluster/internal/testkit"
)

// After three replacements a cluster of three remembers six members.
func TestAMajorityIsCountedOfThePresentMembers(t *testing.T) {
	cfg := testkit.RecoveryTestConfig()
	cfg.EtcdHosts = "192.0.2.10:12379,192.0.2.11:12379,192.0.2.12:12379,192.0.2.13:12379,192.0.2.14:12379,192.0.2.15:12379"
	if got := member.PresentMembers(cfg); len(got) != 6 {
		t.Fatalf("before etcd was seen with quorum every remembered member counts, got %v", got)
	}
	cfg.EtcdVoters = "192.0.2.13,192.0.2.14,192.0.2.15"
	if got := strings.Join(member.PresentMembers(cfg), ","); got != cfg.EtcdVoters {
		t.Fatalf("got %s, want the voters %s", got, cfg.EtcdVoters)
	}
	now := time.Now()
	view := proxyView{id: "db", members: member.PresentMembers(cfg), limit: silence, answers: map[string]answer{
		"192.0.2.13": {at: now, leads: true, info: &patroni.NodeInfo{State: "running", DatabaseSystemIdentifier: "db", Timeline: 4}},
		"192.0.2.14": {at: now, info: &patroni.NodeInfo{State: "running", DatabaseSystemIdentifier: "db", Timeline: 4}},
	}}
	if got := view.primary(now); got != "192.0.2.13" {
		t.Fatalf("two of three present members answer, the proxy routes to %q", got)
	}
}
