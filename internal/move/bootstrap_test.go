package move

import (
	"testing"
)

func TestAStrandedInitializeKeyIsReleasedOnlyAfterTwoSightings(t *testing.T) {
	stranded := InitObservation{Exists: true, Value: "", ModRev: 7}
	if !initializeKeyStranded(stranded, stranded) {
		t.Fatal("a key left empty by a copier gone for a cycle must be released")
	}
	for name, c := range map[string][2]InitObservation{
		"first sighting":     {{}, stranded},
		"copier holds lease": {stranded, {Exists: true, Value: "", ModRev: 7, LeaseAlive: true}},
		"key rewritten":      {stranded, {Exists: true, Value: "", ModRev: 9}},
		"cluster created":    {stranded, {Exists: true, Value: "7658016226426195263", ModRev: 9}},
		"no key":             {{}, {}},
	} {
		if initializeKeyStranded(c[0], c[1]) {
			t.Errorf("%s: released", name)
		}
	}
}
