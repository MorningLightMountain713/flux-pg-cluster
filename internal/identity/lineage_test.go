package identity

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/files"
	"github.com/RunOnFlux/flux-pg-cluster/internal/testkit"
)

func writeHistory(t *testing.T, dir string, h ClusterHistory) {
	t.Helper()
	b, err := json.Marshal(h)
	if err != nil {
		t.Fatal(err)
	}
	if err := files.WriteAtomic(HistoryPath(dir), b); err != nil {
		t.Fatal(err)
	}
}

// A spec pinned before a major upgrade names the cluster after it too, through
// the lineage; an identity the cluster never had is still refused.
func TestPinFromBeforeAnUpgradeStillNamesTheCluster(t *testing.T) {
	cfg := testkit.BootstrapTestConfig()
	dir := t.TempDir()
	writeHistory(t, dir, ClusterHistory{Version: historyVersion, App: cfg.AppName, Scope: cfg.PatroniScope,
		SystemID: testkit.UpgradedSystemID, Lineage: []string{testkit.TestSystemID}})

	cfg.ExpectedSystemID = testkit.TestSystemID
	if id, err := ExpectedSystemIDAt(cfg, dir); err != nil || id != testkit.UpgradedSystemID {
		t.Fatalf("pre-upgrade pin: got %q %v, want the upgraded identity", id, err)
	}
	cfg.ExpectedSystemID = "7658016226426190000"
	if _, err := ExpectedSystemIDAt(cfg, dir); err == nil {
		t.Fatal("an identity outside the lineage must be refused")
	}
}

func TestVersionOneHistoryIsStillRead(t *testing.T) {
	cfg := testkit.BootstrapTestConfig()
	dir := t.TempDir()
	writeHistory(t, dir, ClusterHistory{Version: 1, App: cfg.AppName, Scope: cfg.PatroniScope, SystemID: testkit.TestSystemID})
	if id, err := ExpectedSystemIDAt(cfg, dir); err != nil || id != testkit.TestSystemID {
		t.Fatalf("got %q %v", id, err)
	}
}

// A replica that re-clones after an upgrade replaces its remembered identity
// with the upgraded one only when the lineage links them.
func TestReplacementIdentityFollowsAnUpgradeOnlyThroughItsLineage(t *testing.T) {
	cfg := testkit.BootstrapTestConfig()
	mount := t.TempDir()
	marker := filepath.Join(t.TempDir(), "identity.json")
	if err := SaveReplacementIdentity(cfg, mount, marker, testkit.TestSystemID, nil, nil); err != nil {
		t.Fatal(err)
	}
	fresh := *cfg
	if err := SaveReplacementIdentity(&fresh, mount, marker, testkit.UpgradedSystemID, nil, nil); err == nil {
		t.Fatal("a different identity without lineage must be refused")
	}
	upgraded := *cfg
	if err := SaveReplacementIdentity(&upgraded, mount, marker, testkit.UpgradedSystemID, nil, []string{testkit.TestSystemID}); err != nil {
		t.Fatalf("the upgraded identity with its lineage: %v", err)
	}
	pinned := *cfg
	pinned.ExpectedSystemID = testkit.TestSystemID
	if err := RestoreReplacementIdentity(&pinned, marker); err != nil || pinned.ExpectedSystemID != testkit.UpgradedSystemID {
		t.Fatalf("pre-upgrade pin against the upgraded identity: %q %v", pinned.ExpectedSystemID, err)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatal(err)
	}
}

// productionReads is the history check of the image released before this one
// (RunOnFlux master cluster_safety.go ReadHistory): version 1 only.
func productionReads(h ClusterHistory) bool {
	return h.Version == 1 && validSystemID(h.SystemID) && h.App != "" && h.Scope != ""
}

// Until a major upgrade gives the cluster a lineage, every history this agent
// writes is one the earlier image reads, so a member rolled back before every
// member runs this release starts.
func TestAnEarlierImageReadsTheHistoryUntilAMajorUpgrade(t *testing.T) {
	h := ClusterHistory{App: "app", Scope: "scope", SystemID: testkit.TestSystemID, Members: []string{"10.0.0.1"}}
	h.Version = HistoryVersionFor(h.Lineage)
	if !productionReads(h) {
		t.Fatalf("a history without a lineage is version %d: the earlier image cannot read it", h.Version)
	}
	if got := HistoryVersionFor([]string{testkit.TestSystemID}); got != historyVersion {
		t.Fatalf("a history with a lineage is version %d, want %d", got, historyVersion)
	}
}
