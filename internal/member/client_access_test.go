package member

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
)

func TestAMovedClusterKeepsTheCertificateItsSourceShows(t *testing.T) {
	old := paths.SourceCerts
	defer func() { paths.SourceCerts = old }()
	paths.SourceCerts = t.TempDir()
	if got := PeerCAs(&config.Config{}); len(got) != 1 {
		t.Fatalf("%v", got)
	}
	if err := os.MkdirAll(filepath.Join(paths.SourceCerts, "ca"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(paths.SourceCerts, "ca", "ca.crt"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if got := PeerCAs(&config.Config{}); len(got) != 2 || got[1] != paths.SourceCerts+"/ca/ca.crt" {
		t.Fatalf("with MOVE_FROM gone its CA is still needed: %v", got)
	}
}
