package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

const upgradedSystemID = "7658016226426199999"

func writeHistory(t *testing.T, dir string, h clusterHistory) {
	t.Helper()
	b, err := json.Marshal(h)
	if err != nil {
		t.Fatal(err)
	}
	if err := atomicWrite(historyPath(dir), b); err != nil {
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
