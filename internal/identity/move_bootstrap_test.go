package identity

import (
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/testkit"
)

func TestAMovePinningItsSourcesIdentityIsConfirmedByItsPeers(t *testing.T) {
	cfg := testkit.BootstrapTestConfig()
	results := []peerIdentityResult{}
	for _, n := range []string{"node-10-0-0-2", "node-10-0-0-3"} {
		ip := "10.0.0." + n[len(n)-1:]
		id := emptyPeer(cfg, n)
		id.RememberedSystemID = testkit.TestSystemID
		results = append(results, peerIdentityResult{IP: ip, Identity: id})
	}
	if ok, reason := evaluateFreshPeerEvidence(cfg, results, testkit.TestSystemID); !ok {
		t.Fatalf("peers pinning the move's source were refused: %s", reason)
	}
	if ok, _ := evaluateFreshPeerEvidence(cfg, results, ""); ok {
		t.Fatal("a new cluster formed beside peers that remember an identity")
	}
	if ok, _ := evaluateFreshPeerEvidence(cfg, results, "7658016226426190000"); ok {
		t.Fatal("a move formed beside peers that remember another identity")
	}
}

func TestAMovingClustersCopyInProgressIsAPeerToJoin(t *testing.T) {
	pin := testkit.TestSystemID
	cases := []struct {
		name                string
		got                 string
		moving, copyRunning bool
		want                bool
	}{
		{"the pinned cluster", pin, false, false, true},
		{"another cluster", "7658016226426190000", true, true, false},
		{"empty, not moving", "", false, true, false},
		{"empty, moving, no copy running", "", true, false, false},
		{"empty, moving, its copy running", "", true, true, true},
	}
	for _, c := range cases {
		if got := peerIdentityAccepted(c.got, pin, c.moving, c.copyRunning); got != c.want {
			t.Errorf("%s: accepted %v, want %v", c.name, got, c.want)
		}
	}
}
