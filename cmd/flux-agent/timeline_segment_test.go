package main

import "testing"

func TestHistorySwitchLSNReadsTheLastEntry(t *testing.T) {
	history := "1\t0/507EFC0\tno recovery target specified\n\n2\t0/5088E68\tno recovery target specified\n"
	got, err := historySwitchLSN(history)
	if err != nil || got != 0x5088E68 {
		t.Fatalf("historySwitchLSN = %X, %v; want 5088E68", got, err)
	}
	if _, err := historySwitchLSN("# comment only\n"); err == nil {
		t.Fatal("a history with no entry was accepted")
	}
}

func TestTimelineStillInFirstSegment(t *testing.T) {
	const seg = 16 << 20
	cases := []struct {
		insert, began uint64
		want          bool
	}{
		{0x5090ED0, 0x5088E68, true},  // promoted in segment 5, still writing there
		{0x6000028, 0x5088E68, false}, // switched: writing in segment 6
		{0x5000028, 0x5000000, true},  // began at the segment's start, still in it
		{0x4FFFFF0, 0x5088E68, false}, // impossible order: not the same segment
	}
	for _, c := range cases {
		if got := timelineStillInFirstSegment(c.insert, c.began, seg); got != c.want {
			t.Errorf("insert %X began %X: got %v, want %v", c.insert, c.began, got, c.want)
		}
	}
	if timelineStillInFirstSegment(1, 1, 0) {
		t.Error("an unknown segment size asked for a switch")
	}
}
