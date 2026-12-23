package etcdboot

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/testkit"
)

func TestACreatedClusterMayFormWhateverTheRecoverySetting(t *testing.T) {
	dir := t.TempDir()
	touch := func(name string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(filepath.Join(dir, name)), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, name), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	touch("global/pg_control")
	cfg := testkit.RecoveryTestConfig()
	if mayFormAroundData(cfg, dir) {
		t.Fatal("a cluster that has run is recovered although the spec forbids it")
	}
	touch(".flux-agent/first-creation")
	if !mayFormAroundData(cfg, dir) {
		t.Fatal("a created cluster cannot start")
	}
	touch("standby.signal")
	if mayFormAroundData(cfg, dir) {
		t.Fatal("a replica copied before the first primary was set up is no created cluster")
	}
	cfg.RebuildEtcdAroundKeptData = true
	if !mayFormAroundData(cfg, dir) {
		t.Fatal("the spec allows a recovery")
	}
}
