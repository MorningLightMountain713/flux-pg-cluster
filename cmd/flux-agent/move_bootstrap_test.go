package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestOnlyAnEmptyCandidateFormsAMovingCluster(t *testing.T) {
	ok := func() (mount, etcd string) { return t.TempDir(), t.TempDir() }
	cfg := bootstrapTestConfig()
	cfg.MoveFrom, cfg.MoveFromPorts = "source", "1,2,3"
	cfg.ProxyEnabled, cfg.HostProxyPort = true, 5433
	cfg.ExpectedSystemID = testSystemID // the source's: a move may pin it
	mount, etcd := ok()
	if reason := moveBootstrapBlocked(cfg, mount, etcd); reason != "" {
		t.Fatalf("an empty candidate was blocked: %s", reason)
	}

	mount, etcd = ok()
	_ = os.WriteFile(filepath.Join(mount, "PG_VERSION"), []byte("15\n"), 0o600)
	if moveBootstrapBlocked(cfg, mount, etcd) == "" {
		t.Error("a volume holding data formed a moving cluster")
	}

	mount, etcd = ok()
	_ = os.MkdirAll(filepath.Join(etcd, "member", "snap"), 0o700)
	_ = os.WriteFile(filepath.Join(etcd, "member", "snap", "db"), []byte("x"), 0o600)
	if moveBootstrapBlocked(cfg, mount, etcd) == "" {
		t.Error("a member with etcd state formed a moving cluster")
	}

	mount, etcd = ok()
	other := *cfg
	other.MyName, other.MyIP = "node-10-0-0-2", "10.0.0.2"
	if moveBootstrapBlocked(&other, mount, etcd) == "" {
		t.Error("a member that is not the candidate formed a moving cluster")
	}

	nopass := *cfg
	nopass.PostgresReplicationPassword = ""
	if moveBootstrapBlocked(&nopass, mount, etcd) == "" {
		t.Error("a member that cannot probe its peers formed a moving cluster")
	}
}

func TestAStrandedInitializeKeyIsReleasedOnlyAfterTwoSightings(t *testing.T) {
	stranded := initObservation{Exists: true, Value: "", ModRev: 7}
	if !initializeKeyStranded(stranded, stranded) {
		t.Fatal("a key left empty by a copier gone for a cycle must be released")
	}
	for name, c := range map[string][2]initObservation{
		"first sighting":     {{}, stranded},
		"copier holds lease": {stranded, {Exists: true, Value: "", ModRev: 7, LeaseAlive: true}},
		"key rewritten":      {stranded, {Exists: true, Value: "", ModRev: 9}},
		"cluster created":    {stranded, {Exists: true, Value: "7658016226426195263", ModRev: 9}},
		"no key":             {{}, {}},
	} {
		if initializeKeyStranded(c[0], c[1]) {
			t.Errorf("%s: released", name)
		}
	}
}

func TestAMovePinningItsSourcesIdentityIsConfirmedByItsPeers(t *testing.T) {
	cfg := bootstrapTestConfig()
	results := []peerIdentityResult{}
	for _, n := range []string{"node-10-0-0-2", "node-10-0-0-3"} {
		ip := "10.0.0." + n[len(n)-1:]
		id := emptyPeer(cfg, n)
		id.RememberedSystemID = testSystemID
		results = append(results, peerIdentityResult{IP: ip, Identity: id})
	}
	if ok, reason := evaluateFreshPeerEvidence(cfg, results, testSystemID); !ok {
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
	pin := testSystemID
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
