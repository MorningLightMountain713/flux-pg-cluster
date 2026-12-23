package upgrade

import (
	"testing"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/settings"
)

func convertingView() layoutView {
	adv := settings.MemberAdvert{LayoutConvert: true, RootLayout: true}
	return layoutView{
		Me: "b", Root: true, Role: "replica", Streaming: true,
		Members: []string{"a", "b", "c"},
		Adverts: map[string]settings.MemberAdvert{"a": adv, "b": adv, "c": adv},
		Stable:  true, Healthy: true, Standbys: []string{"b", "c"},
	}
}

func TestReplicaConvertsWhenEveryMemberCan(t *testing.T) {
	if act, _ := decideLayout(convertingView()); act != layoutConvert {
		t.Fatalf("got %q", act)
	}
}

func TestNoConversionWhileAMemberCannot(t *testing.T) {
	v := convertingView()
	v.Adverts["c"] = settings.MemberAdvert{} // an older image advertises nothing
	if act, _ := decideLayout(v); act != layoutNone {
		t.Fatalf("converted beside an older image: %q", act)
	}
}

func TestNoConversionWhileTheMembershipIsUnstable(t *testing.T) {
	v := convertingView()
	v.Stable = false
	if act, _ := decideLayout(v); act != layoutNone {
		t.Fatalf("replica converted on an unstable membership: %q", act)
	}
	v.Me, v.Role = "a", "primary"
	v.Adverts["b"] = settings.MemberAdvert{LayoutConvert: true}
	v.Adverts["c"] = settings.MemberAdvert{LayoutConvert: true}
	if act, _ := decideLayout(v); act != layoutNone {
		t.Fatalf("primary handed over on an unstable membership: %q", act)
	}
	v.Me, v.Role, v.Root, v.LeaseHolder = "b", "replica", false, "b"
	if act, _ := decideLayout(v); act != layoutRelease {
		t.Fatalf("a converted member kept its lease on an unstable membership: %q", act)
	}
}

func TestNoConversionDuringAnUpgradeOrWhileUnhealthy(t *testing.T) {
	v := convertingView()
	v.UpgradeActive = true
	if act, _ := decideLayout(v); act != layoutNone {
		t.Fatalf("converted during an upgrade: %q", act)
	}
	v = convertingView()
	v.Healthy = false
	if act, _ := decideLayout(v); act != layoutNone {
		t.Fatalf("converted while unhealthy: %q", act)
	}
}

func TestOneMemberAtATime(t *testing.T) {
	v := convertingView()
	v.LeaseHolder, v.LeaseAge = "c", time.Minute
	if act, _ := decideLayout(v); act != layoutNone {
		t.Fatalf("converted while c holds the lease: %q", act)
	}
	v.LeaseAge = layoutLeaseStale
	if act, _ := decideLayout(v); act != layoutConvert {
		t.Fatalf("a stale lease kept the cluster from converting: %q", act)
	}
}

func TestPrimaryWaitsForReplicasThenHandsOverToAConvertedStandby(t *testing.T) {
	v := convertingView()
	v.Me, v.Role = "a", "primary"
	if act, _ := decideLayout(v); act != layoutNone {
		t.Fatalf("primary acted before its replicas converted: %q", act)
	}
	v.Adverts["b"] = settings.MemberAdvert{LayoutConvert: true}
	v.Adverts["c"] = settings.MemberAdvert{LayoutConvert: true}
	act, candidate := decideLayout(v)
	if act != layoutSwitchover || (candidate != "b" && candidate != "c") {
		t.Fatalf("got %q %q", act, candidate)
	}
	v.Standbys = nil
	if act, _ := decideLayout(v); act != layoutNone {
		t.Fatalf("primary handed over with no standby to take it: %q", act)
	}
}

func TestConvertedMemberReleasesItsLeaseOnceStreaming(t *testing.T) {
	v := convertingView()
	v.Root, v.LeaseHolder = false, "b"
	v.Streaming = false
	if act, _ := decideLayout(v); act != layoutNone {
		t.Fatalf("released before streaming: %q", act)
	}
	v.Streaming = true
	if act, _ := decideLayout(v); act != layoutRelease {
		t.Fatalf("got %q", act)
	}
	v.LeaseHolder = "c"
	if act, _ := decideLayout(v); act != layoutNone {
		t.Fatalf("released another member's lease: %q", act)
	}
}

func TestLeaseEncoding(t *testing.T) {
	now := time.Unix(1_000_000, 0)
	m, age := decodeLease(encodeLease("node-1", now.Add(-5*time.Minute)), now)
	if m != "node-1" || age != 5*time.Minute {
		t.Fatalf("%s %s", m, age)
	}
	if m, _ := decodeLease("", now); m != "" {
		t.Fatalf("empty lease held by %q", m)
	}
}
