package pgdata

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
)

func TestAMemberWithoutDataRunsTheSourcesMajor(t *testing.T) {
	paths.MajorToClone = filepath.Join(t.TempDir(), "source-major")
	if got := dataMajorOrToClone("", false); got != "" {
		t.Fatalf("no data and no move: %q", got)
	}
	if err := RecordMajorToClone("15"); err != nil {
		t.Fatal(err)
	}
	if got := dataMajorOrToClone("", false); got != "15" {
		t.Fatalf("no data while moving: %q, want the source's 15", got)
	}
	if got := dataMajorOrToClone("18", true); got != "18" {
		t.Fatalf("data present: %q, want its own 18", got)
	}
	_ = os.Remove(paths.MajorToClone)
}
