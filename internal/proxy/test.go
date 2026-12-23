package proxy

import (
	"testing"
)

func TestSeesMajority(t *testing.T) {
	for _, tc := range []struct {
		answering, members int
		want               bool
	}{
		{3, 3, true}, {2, 3, true}, {1, 3, false}, {0, 3, false},
		{3, 5, true}, {2, 5, false},
		{1, 1, true}, {1, 2, false}, {2, 2, true},
		{0, 0, false},
	} {
		if got := seesMajority(tc.answering, tc.members); got != tc.want {
			t.Errorf("seesMajority(%d, %d) = %v, want %v", tc.answering, tc.members, got, tc.want)
		}
	}
}
