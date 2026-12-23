package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/files"
)

const upgradedSystemID = "7658016226426199999"

func writeHistory(t *testing.T, dir string, h clusterHistory) {
	t.Helper()
	b, err := json.Marshal(h)
	if err != nil {
		t.Fatal(err)
	}
	if err := files.WriteAtomic(historyPath(dir), b); err != nil {
		t.Fatal(err)
	}
}

// A spec pinned before a major upgrade names the cluster after it too, through
// the lineage; an identity the cluster never had is still refused.
func TestPinFromBeforeAnUpgradeStillNamesTheCluster(t *testing.T) {
	cfg := bootstrapTestConfig()
	dir := t.TempDir()
	writeHistory(t, dir, clusterHistory{Version: historyVersion, App: cfg.AppName, Scope: cfg.PatroniScope,
		SystemID: upgradedSystemID, Lineage: []string{testSystemID}})

	cfg.ExpectedSystemID = testSystemID
	if id, err := expectedSystemIDAt(cfg, dir); err != nil || id != upgradedSystemID {
		t.Fatalf("pre-upgrade pin: got %q %v, want the upgraded identity", id, err)
	}
	cfg.ExpectedSystemID = "7658016226426190000"
	if _, err := expectedSystemIDAt(cfg, dir); err == nil {
		t.Fatal("an identity outside the lineage must be refused")
	}
}

func TestVersionOneHistoryIsStillRead(t *testing.T) {
	cfg := bootstrapTestConfig()
	dir := t.TempDir()
	writeHistory(t, dir, clusterHistory{Version: 1, App: cfg.AppName, Scope: cfg.PatroniScope, SystemID: testSystemID})
	if id, err := expectedSystemIDAt(cfg, dir); err != nil || id != testSystemID {
		t.Fatalf("got %q %v", id, err)
	}
}

// A replica that re-clones after an upgrade replaces its remembered identity
// with the upgraded one only when the lineage links them.
func TestReplacementIdentityFollowsAnUpgradeOnlyThroughItsLineage(t *testing.T) {
	cfg := bootstrapTestConfig()
	mount := t.TempDir()
	marker := filepath.Join(t.TempDir(), "identity.json")
	if err := saveReplacementIdentity(cfg, mount, marker, testSystemID, nil, nil); err != nil {
		t.Fatal(err)
	}
	fresh := *cfg
	if err := saveReplacementIdentity(&fresh, mount, marker, upgradedSystemID, nil, nil); err == nil {
		t.Fatal("a different identity without lineage must be refused")
	}
	upgraded := *cfg
	if err := saveReplacementIdentity(&upgraded, mount, marker, upgradedSystemID, nil, []string{testSystemID}); err != nil {
		t.Fatalf("the upgraded identity with its lineage: %v", err)
	}
	pinned := *cfg
	pinned.ExpectedSystemID = testSystemID
	if err := restoreReplacementIdentity(&pinned, marker); err != nil || pinned.ExpectedSystemID != upgradedSystemID {
		t.Fatalf("pre-upgrade pin against the upgraded identity: %q %v", pinned.ExpectedSystemID, err)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatal(err)
	}
}

// productionReads is the history check of the image released before this one
// (RunOnFlux master cluster_safety.go readHistory): version 1 only.
func productionReads(h clusterHistory) bool {
	return h.Version == 1 && validSystemID(h.SystemID) && h.App != "" && h.Scope != ""
}

// Until a major upgrade gives the cluster a lineage, every history this agent
// writes is one the earlier image reads, so a member rolled back before every
// member runs this release starts.
func TestAnEarlierImageReadsTheHistoryUntilAMajorUpgrade(t *testing.T) {
	h := clusterHistory{App: "app", Scope: "scope", SystemID: testSystemID, Members: []string{"10.0.0.1"}}
	h.Version = historyVersionFor(h.Lineage)
	if !productionReads(h) {
		t.Fatalf("a history without a lineage is version %d: the earlier image cannot read it", h.Version)
	}
	if got := historyVersionFor([]string{testSystemID}); got != historyVersion {
		t.Fatalf("a history with a lineage is version %d, want %d", got, historyVersion)
	}
}
