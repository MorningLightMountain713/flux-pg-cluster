package identity

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	"github.com/RunOnFlux/flux-pg-cluster/internal/files"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
	"github.com/RunOnFlux/flux-pg-cluster/internal/testkit"
)

func writeTestHistory(t *testing.T, dir string, cfg *config.Config, ips []string) {
	t.Helper()
	b, err := json.Marshal(ClusterHistory{Version: 1, App: cfg.AppName, Scope: cfg.PatroniScope, SystemID: testkit.TestSystemID, Members: ips})
	if err != nil {
		t.Fatal(err)
	}
	if err := files.WriteAtomic(HistoryPath(dir), b); err != nil {
		t.Fatal(err)
	}
}

func TestPinnedIdentityFailsClosedForBlankConflictingAndCorruptVolumes(t *testing.T) {
	cfg := testkit.BootstrapTestConfig()
	dir := t.TempDir()
	if _, err := ExpectedSystemIDAt(cfg, dir); err == nil {
		t.Fatal("blank replacement trusted an unknown identity")
	}
	cfg.ExpectedSystemID = testkit.TestSystemID
	if id, err := ExpectedSystemIDAt(cfg, dir); err != nil || id != testkit.TestSystemID {
		t.Fatalf("deployment pin: %s %v", id, err)
	}
	writeTestHistory(t, dir, cfg, []string{"10.0.0.3"})
	cfg.ExpectedSystemID = "7658016226426196167"
	if _, err := ExpectedSystemIDAt(cfg, dir); err == nil {
		t.Fatal("conflicting history accepted")
	}
	cfg.ExpectedSystemID = testkit.TestSystemID
	if err := os.WriteFile(HistoryPath(dir), []byte("{truncated"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := ExpectedSystemIDAt(cfg, dir); err == nil {
		t.Fatal("corrupt history treated as absent")
	}
}

func TestDiscoveryRemembersOmittedMembersAndSelf(t *testing.T) {
	cfg := testkit.BootstrapTestConfig()
	dir := t.TempDir()
	writeTestHistory(t, dir, cfg, []string{"10.0.0.3"})
	cfg.EtcdInitialCluster = ""
	cfg.EtcdHosts = "10.0.0.2:2379"
	cfg.KnownMemberAddresses = "10.0.0.4"
	got, err := DiscoveryIPsAt(cfg, dir, []string{"10.0.0.5"})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"10.0.0.1", "10.0.0.2", "10.0.0.3", "10.0.0.4", "10.0.0.5"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%v want %v", got, want)
	}
	cfg.FencedFormerMemberAddresses = "10.0.0.1,10.0.0.3"
	got, err = DiscoveryIPsAt(cfg, dir, nil)
	if err != nil || !slices.Contains(got, cfg.MemberAddress) || slices.Contains(got, "10.0.0.3") {
		t.Fatalf("retirement/self guard: %v %v", got, err)
	}
}

func TestEtcdStatePreservesWALWithoutSnapshot(t *testing.T) {
	dir := t.TempDir()
	if EtcdHasLocalState(dir) {
		t.Fatal("empty state")
	}
	if err := os.MkdirAll(filepath.Join(dir, "member", "wal"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "member", "wal", "000.wal"), []byte("preserve"), 0600); err != nil {
		t.Fatal(err)
	}
	if !EtcdHasLocalState(dir) {
		t.Fatal("WAL-only state discarded")
	}
	if err := ArchiveEtcdData(dir); err != nil {
		t.Fatal(err)
	}
	metadataOnly := t.TempDir()
	if err := os.WriteFile(filepath.Join(metadataOnly, filepath.Base(paths.PlacementCohort)), []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	if EtcdDataDirectoryIsFresh(metadataOnly) || !etcdRecoveryDataEmpty(metadataOnly) {
		t.Fatal("cohort metadata must block database creation without counting as live Raft state")
	}
	if !etcdRecoveryDataEmpty(dir) {
		t.Fatal("inactive archived WAL incorrectly blocks control-plane recovery")
	}
	files, err := filepath.Glob(filepath.Join(dir, ".flux-etcd-archives", "*", "member", "wal", "000.wal"))
	if err != nil || len(files) != 1 {
		t.Fatalf("archived WAL missing: %v %v", files, err)
	}
}

func TestRecoveryCannotSelectAnotherDeploymentIdentity(t *testing.T) {
	cfg := testkit.RecoveryTestConfig()
	cfg.ExpectedSystemID = testkit.TestSystemID
	local := recoveryIdentity(cfg, cfg.MemberAddress, false, "7658016226426196167")
	peers := []peerIdentityResult{
		{IP: "192.0.2.10", Identity: recoveryIdentity(cfg, "192.0.2.10", true, "")},
		{IP: "192.0.2.12", Identity: recoveryIdentity(cfg, "192.0.2.12", true, "")},
	}
	if _, ok, _ := evaluateRecoveryAuthority(cfg, local, peers); ok {
		t.Fatal("sole foreign data copy overrode deployment identity")
	}
}

func TestSignedIdentityCannotBeReplayedOrAltered(t *testing.T) {
	cfg := testkit.BootstrapTestConfig()
	body := []byte(`{"pgdata_empty":false}`)
	sig := identityResponseSignature(cfg, "nonce-a", body)
	if sig == identityResponseSignature(cfg, "nonce-b", body) || sig == identityResponseSignature(cfg, "nonce-a", []byte(`{"pgdata_empty":true}`)) {
		t.Fatal("nonce/body not authenticated")
	}
}

func TestNewControlPlaneReceivesUniqueIdentity(t *testing.T) {
	a, err := NewDCSBootstrapToken("cluster")
	if err != nil {
		t.Fatal(err)
	}
	b, err := NewDCSBootstrapToken("cluster")
	if err != nil {
		t.Fatal(err)
	}
	if a == b || !strings.HasPrefix(a, "cluster-") {
		t.Fatalf("control-plane identities reused: %s %s", a, b)
	}
}

func TestPatroniClientResetsOnlyForVerifiedChangedDCS(t *testing.T) {
	for _, scenario := range []string{"unchanged", "changed", "foreign", "restart-failed"} {
		t.Run(scenario, func(t *testing.T) {
			cfg := testkit.BootstrapTestConfig()
			cfg.ExpectedSystemID = testkit.TestSystemID
			dir := t.TempDir()
			marker := filepath.Join(dir, "epoch")
			if err := os.WriteFile(marker, []byte("1\n"), 0600); err != nil {
				t.Fatal(err)
			}
			id := testkit.TestSystemID
			if scenario == "foreign" {
				id = "7658016226426196167"
			}
			epoch := "2"
			if scenario == "unchanged" {
				epoch = "1"
			}
			script := `#!/bin/sh
case "$*" in
 *'get --print-value-only'*) printf '%s\n' '` + id + `';;
 *'endpoint status'*) printf '%s\n' '[{"Status":{"header":{"cluster_id":` + epoch + `}}}]';;
 *) exit 1;;
esac
`
			testkit.WriteFakeEtcdctl(t, dir, script)
			t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
			calls := 0
			err := ReconcilePatroniDCSEpoch(cfg, etcdmgr.New("http://unused", nil), marker, func() error {
				calls++
				if scenario == "restart-failed" {
					return errors.New("supervisor unavailable")
				}
				return nil
			})
			data, _ := os.ReadFile(marker)
			switch scenario {
			case "unchanged":
				if err != nil || calls != 0 || string(data) != "1\n" {
					t.Fatalf("unexpected reset: %d %s %v", calls, data, err)
				}
			case "changed":
				if err != nil || calls != 1 || string(data) != "2\n" {
					t.Fatalf("client not reset: %d %s %v", calls, data, err)
				}
			case "foreign":
				if err == nil || calls != 0 || string(data) != "1\n" {
					t.Fatalf("foreign DCS accepted: %d %s %v", calls, data, err)
				}
			case "restart-failed":
				if err == nil || string(data) != "1\n" {
					t.Fatal("failed restart consumed identity change")
				}
			}
		})
	}
}
