package main

import (
	"os"
	"path/filepath"
	"testing"
)

const seg16 = 16 << 20

func TestSupersededEndRefusesOnlyTheSegmentATimelineEndedInside(t *testing.T) {
	// Timeline 3 ended at 0/504C9D0, inside segment 5.
	histories := []string{"1\t0/1771580\tno recovery target specified\n2\t0/504B8B0\tno recovery target specified\n3\t0/504C9D0\tno recovery target specified\n"}
	cases := []struct {
		name string
		want bool
	}{
		{"000000030000000000000005", true},  // timeline 3's last segment
		{"000000020000000000000005", true},  // timeline 2 also ended in segment 5
		{"000000030000000000000004", false}, // whole segment inside timeline 3
		{"000000040000000000000005", false}, // the newer timeline's file
		{"000000010000000000000005", false}, // timeline 1 ended in segment 1
		{"000000030000000000000006", false}, // past the end: not a superseded end
		{"00000003.history", false},
	}
	for _, c := range cases {
		if got := supersededEnd(c.name, histories, seg16); got != c.want {
			t.Errorf("%s: got %v, want %v", c.name, got, c.want)
		}
	}
}

func TestSupersededEndKeepsASegmentASwitchOnItsBoundaryLeftWhole(t *testing.T) {
	histories := []string{"1\t0/6000000\tno recovery target specified\n"}
	if supersededEnd("000000010000000000000006", histories, seg16) || supersededEnd("000000010000000000000005", histories, seg16) {
		t.Fatal("a timeline that ended on a segment boundary has no partial last segment")
	}
}

func TestSupersededEndCountsSegmentsPastTheFirstLogFile(t *testing.T) {
	// 1/2000010 is segment 0x100+2 at 16 MB: file 0000000100000002 within log 1.
	histories := []string{"7\t1/2000010\treason\n"}
	if !supersededEnd("000000070000000100000002", histories, seg16) {
		t.Fatal("segment in log file 1 not recognised")
	}
	if !supersededEnd("000000070000000100000000", histories, 64<<20) {
		t.Fatal("64 MB segments: 1/2000010 lies in segment 0 of log file 1")
	}
}

func TestLocalHistoriesReadsOnlyNewerTimelines(t *testing.T) {
	dir := t.TempDir()
	for name, body := range map[string]string{"00000002.history": "old", "00000004.history": "newer", "00000003.history": "same"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	got, err := localHistories(filepath.Join(dir, "RECOVERYXLOG"), "000000030000000000000005")
	if err != nil || len(got) != 1 || got[0] != "newer" {
		t.Fatalf("localHistories = %q, %v", got, err)
	}
}
