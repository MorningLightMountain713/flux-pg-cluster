package member

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
)

func TestTheSourceIsReachedOnItsPortTrustingItsCA(t *testing.T) {
	cfg := &config.Config{TLSEnabled: true}
	conn := sourceConnString(cfg, config.MoveSource{App: "source", PGPort: 31000}, "192.0.2.1")
	for _, want := range []string{"host=192.0.2.1 ", "port=31000 ", "sslmode=verify-ca", "sslrootcert=" + paths.SourceCerts + "/ca/ca.crt"} {
		if !strings.Contains(conn, want) {
			t.Errorf("conninfo %q lacks %q", conn, want)
		}
	}
}

func TestTheSourcesMembersAreAskedForWALOnlyWhileMoving(t *testing.T) {
	paths.MoveSourceIPs = filepath.Join(t.TempDir(), "source-ips")
	if got := MoveSourceIPs(); len(got) != 0 {
		t.Fatalf("not moving: %v", got)
	}
	if err := RecordMoveSourceIPs([]string{"192.0.2.2", "192.0.2.1"}); err != nil {
		t.Fatal(err)
	}
	if got := MoveSourceIPs(); strings.Join(got, ",") != "192.0.2.1,192.0.2.2" {
		t.Fatalf("moving: %v", got)
	}
	if err := RecordMoveSourceIPs(nil); err != nil {
		t.Fatal(err)
	}
	if got := MoveSourceIPs(); len(got) != 0 {
		t.Fatalf("after the move: %v", got)
	}
}
