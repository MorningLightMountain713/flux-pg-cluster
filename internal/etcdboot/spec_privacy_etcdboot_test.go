package etcdboot

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/identity"
	"github.com/RunOnFlux/flux-pg-cluster/internal/testkit"
)

func TestCreationRefusesAPublicSpecification(t *testing.T) {
	cfg := testkit.BootstrapTestConfig()
	testkit.SpecAPI(t, cfg, false)
	token := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(token, []byte(strings.Repeat("x", 32)), 0600); err != nil {
		t.Fatal(err)
	}
	mount := t.TempDir()
	err := createCluster(cfg, mount, filepath.Join(mount, "pg18"), cfg.AppName, token)
	if !errors.Is(err, identity.ErrPublicSpec) {
		t.Fatalf("public specification: %v", err)
	}
	if _, err := os.Stat(token + ".consumed"); err == nil {
		t.Fatal("token consumed by a refused creation")
	}

	cfg.FluxAPIURL = "http://127.0.0.1:1"
	if err := createCluster(cfg, mount, filepath.Join(mount, "pg18"), cfg.AppName, token); err == nil ||
		!strings.Contains(err.Error(), "cannot confirm") {
		t.Fatalf("unanswered Flux API: %v", err)
	}
}
