package cycle

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/files"
	"github.com/RunOnFlux/flux-pg-cluster/internal/testkit"
)

func TestDisabledRecoveryDoesNotWriteForceNewHint(t *testing.T) {
	cfg := testkit.BootstrapTestConfig()
	cfg.RebuildEtcdAroundKeptData = false
	dir := t.TempDir()
	flag := filepath.Join(dir, "force-new")
	triggerForceNewCluster(cfg, nil, testkit.TestSystemID, flag, filepath.Join(dir, "cooldown"), filepath.Join(dir, "no-quorum"))
	if files.Exists(flag) {
		t.Fatal("disabled recovery created a force-new-cluster hint")
	}
}

func TestFirstCreationSQLQuotesDatabaseAndPassword(t *testing.T) {
	cfg := testkit.RecoveryTestConfig()
	cfg.PostgresDB = "customer's db"
	sql := initialApplicationSQL(cfg)
	for _, want := range []string{"IF NOT EXISTS", "PASSWORD 'super''secret'", "format('CREATE DATABASE %I OWNER admin', 'customer''s db')", "\\gexec"} {
		if !strings.Contains(sql, want) {
			t.Fatalf("missing %q in %s", want, sql)
		}
	}
}
