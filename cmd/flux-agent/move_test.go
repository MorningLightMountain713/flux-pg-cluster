package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
)

func TestAMemberWithoutDataRunsTheSourcesMajor(t *testing.T) {
	paths.MoveSourceMajor = filepath.Join(t.TempDir(), "source-major")
	if got := dataMajorOrMoveSource("", false); got != "" {
		t.Fatalf("no data and no move: %q", got)
	}
	if err := recordMoveSourceMajor("15"); err != nil {
		t.Fatal(err)
	}
	if got := dataMajorOrMoveSource("", false); got != "15" {
		t.Fatalf("no data while moving: %q, want the source's 15", got)
	}
	if got := dataMajorOrMoveSource("18", true); got != "18" {
		t.Fatalf("data present: %q, want its own 18", got)
	}
	_ = os.Remove(paths.MoveSourceMajor)
}

func TestTheSourcesMajorIsReadFromItsVersionNumber(t *testing.T) {
	for num, want := range map[string]string{"150012": "15", "180001\n": "18", "140025": "14"} {
		if got, err := majorFromVersionNum(num); err != nil || got != want {
			t.Errorf("%q: %q %v, want %q", num, got, err, want)
		}
	}
	for _, bad := range []string{"", "x", "90624"} {
		if _, err := majorFromVersionNum(bad); err == nil {
			t.Errorf("%q: want an error", bad)
		}
	}
}

func TestTheSourceIsReachedOnItsPortTrustingItsCA(t *testing.T) {
	cfg := &config.Config{SSLEnabled: true}
	conn := sourceConnString(cfg, config.MoveSource{App: "source", PGPort: 31000}, "192.0.2.1")
	for _, want := range []string{"host=192.0.2.1 ", "port=31000 ", "sslmode=verify-ca", "sslrootcert=" + paths.SourceCerts + "/ca/ca.crt"} {
		if !strings.Contains(conn, want) {
			t.Errorf("conninfo %q lacks %q", conn, want)
		}
	}
}

func TestTheSourcesMembersAreAskedForWALOnlyWhileMoving(t *testing.T) {
	paths.MoveSourceIPs = filepath.Join(t.TempDir(), "source-ips")
	if got := moveSourceIPs(); len(got) != 0 {
		t.Fatalf("not moving: %v", got)
	}
	if err := recordMoveSourceIPs([]string{"192.0.2.2", "192.0.2.1"}); err != nil {
		t.Fatal(err)
	}
	if got := moveSourceIPs(); strings.Join(got, ",") != "192.0.2.1,192.0.2.2" {
		t.Fatalf("moving: %v", got)
	}
	if err := recordMoveSourceIPs(nil); err != nil {
		t.Fatal(err)
	}
	if got := moveSourceIPs(); len(got) != 0 {
		t.Fatalf("after the move: %v", got)
	}
}
