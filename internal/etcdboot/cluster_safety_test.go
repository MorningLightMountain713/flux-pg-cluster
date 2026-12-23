package etcdboot

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/testkit"
)

func TestIncidentEmptyReplacementCannotBootstrapEvenWithLegacyOverrides(t *testing.T) {
	for _, override := range []bool{false, true} {
		cfg := testkit.BootstrapTestConfig()
		cfg.AutoBootstrapIfFresh = true
		cfg.AllowNewClusterBootstrap = override
		cfg.AllowAnyNodeBootstrap = true
		cfg.EtcdInitialCluster = "node-10-0-0-1=http://10.0.0.1:2380,node-10-0-0-2=http://10.0.0.2:2380"
		if state := decideBootstrap(cfg, t.TempDir()); state != "" {
			t.Fatalf("empty replacements authorized %s", state)
		}
	}
}

func TestLostEtcdStateRejoinsAsLearnerAndForeignClusterIsUntouched(t *testing.T) {
	for _, foreign := range []bool{false, true} {
		t.Run(map[bool]string{false: "lost-state", true: "foreign-cluster"}[foreign], func(t *testing.T) {
			cfg := testkit.BootstrapTestConfig()
			cfg.ExpectedSystemID = testkit.TestSystemID
			cfg.HostEtcdPeerPort = 2380
			cfg.HostEtcdClientPort = 2379
			dir := t.TempDir()
			calls := filepath.Join(dir, "calls")
			t.Setenv("TEST_ETCD_CALLS", calls)
			id := testkit.TestSystemID
			if foreign {
				id = "7658016226426196167"
			}
			script := `#!/bin/sh
printf '%s\n' "$*" >> "$TEST_ETCD_CALLS"
case "$*" in
 *'member list'*) printf '%s\n' 'abc, started, node-10-0-0-1, http://10.0.0.1:2380, http://10.0.0.1:2379, false';;
 *'get --print-value-only'*) printf '%s\n' '` + id + `';;
 *'member remove'*|*'member add'*) exit 0;;
 *) exit 1;;
esac
`
			testkit.WriteFakeEtcdctl(t, dir, script)
			t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
			state, initial, err := tryJoinExistingWithLoader(cfg, nil, nil, true, 1, func(*config.Config) error { return nil })
			b, readErr := os.ReadFile(calls)
			if readErr != nil {
				t.Fatal(readErr)
			}
			commands := string(b)
			if foreign {
				if err == nil || strings.Contains(commands, "member remove") || strings.Contains(commands, "member add") {
					t.Fatalf("foreign cluster mutated: %s %v", commands, err)
				}
			} else {
				if err != nil || state != "existing" || initial == "" || !strings.Contains(commands, "member remove") || !strings.Contains(commands, "--learner") {
					t.Fatalf("missing learner replacement: %s %s %v", commands, state, err)
				}
			}
		})
	}
}

func TestOperatorCreationRequiresConfirmationTokenAndEmptyData(t *testing.T) {
	cfg := testkit.BootstrapTestConfig()
	testkit.SpecAPI(t, cfg, true)
	dir := t.TempDir()
	dataDir := filepath.Join(dir, "pg18")
	token := filepath.Join(t.TempDir(), "token")
	if err := createCluster(cfg, dir, dataDir, "wrong", token); err == nil {
		t.Fatal("wrong app authorized")
	}
	if err := createCluster(cfg, dir, dataDir, cfg.AppName, token); err == nil {
		t.Fatal("missing token authorized")
	}
	if err := os.WriteFile(token, []byte(strings.Repeat("x", 32)), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "valuable-data"), []byte("preserve"), 0600); err != nil {
		t.Fatal(err)
	}
	// A file anywhere on the volume blocks creation, even with the new
	// cluster's own directory still absent.
	if err := createCluster(cfg, dir, dataDir, cfg.AppName, token); err == nil {
		t.Fatal("nonempty volume overwritten")
	}
	if _, err := os.Stat(token); err != nil {
		t.Fatal("token consumed before safety validation")
	}
}

func TestOperatorTokenCannotBeReusedAfterConsumption(t *testing.T) {
	cfg := testkit.BootstrapTestConfig()
	testkit.SpecAPI(t, cfg, true)
	token := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(token, []byte(strings.Repeat("x", 32)), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(token+".consumed", nil, 0600); err != nil {
		t.Fatal(err)
	}
	mount := t.TempDir()
	if err := createCluster(cfg, mount, filepath.Join(mount, "pg18"), cfg.AppName, token); err == nil {
		t.Fatal("used token authorized initdb")
	}
}
