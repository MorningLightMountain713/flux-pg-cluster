package move

import (
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/testkit"
)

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

func TestTheSourcesDatabaseIsReadFromOneRow(t *testing.T) {
	db, err := parseSourceDatabase("150012|" + testkit.TestSystemID + "\n")
	if err != nil || db != (SourceDatabase{Major: "15", SystemID: testkit.TestSystemID}) {
		t.Fatalf("%+v %v", db, err)
	}
	for _, bad := range []string{"", "150012", "150012|", "x|" + testkit.TestSystemID, "150012|standby"} {
		if db, err := parseSourceDatabase(bad); err == nil {
			t.Errorf("%q read as %+v", bad, db)
		}
	}
}

func TestTheSourceToCopyIsThePinnedOneElseTheOneSeenAtTheStart(t *testing.T) {
	cfg := &config.Config{MoveSourceSystemID: testkit.TestSystemID}
	if got := expectedSource(cfg); got != testkit.TestSystemID {
		t.Errorf("without a pin: %q", got)
	}
	cfg.ExpectedSystemID = testkit.UpgradedSystemID
	if got := expectedSource(cfg); got != testkit.UpgradedSystemID {
		t.Errorf("with a pin: %q", got)
	}
}
