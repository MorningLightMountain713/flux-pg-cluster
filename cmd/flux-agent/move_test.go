package main

import (
	"testing"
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
