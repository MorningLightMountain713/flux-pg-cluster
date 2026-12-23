package main

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/pg"
)

const testSegmentSize = 1 << 20

// writeSegment puts a segment of that name into dir, its first page carrying address.
func writeSegment(t *testing.T, dir, name string, address uint64) {
	t.Helper()
	b := make([]byte, testSegmentSize)
	binary.NativeEndian.PutUint64(b[8:], address)
	if err := os.WriteFile(filepath.Join(dir, name), b, 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestTheWALEndsInTheNewestSegmentThatHoldsARecord(t *testing.T) {
	dir := t.TempDir()
	writeSegment(t, dir, "000000020000000000000009", 9*testSegmentSize)
	writeSegment(t, dir, "000000030000000100000002", 1<<32|2*testSegmentSize)
	writeSegment(t, dir, "000000030000000100000003", 1<<32|3*testSegmentSize) // no record starts in it
	writeSegment(t, dir, "000000030000000100000004", 5*testSegmentSize)       // kept for later, not written yet
	for _, other := range []string{"00000004.history", "000000040000000100000001.partial", "archive_status"} {
		if err := os.WriteFile(filepath.Join(dir, other), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	var asked []string
	end, ok := walEnd(dir, func(segment string) (uint64, bool) {
		asked = append(asked, filepath.Base(segment))
		return 777, strings.HasSuffix(segment, "2")
	})
	if !ok || end != (pg.Position{Timeline: 3, LSN: 777}) {
		t.Fatalf("%+v %v", end, ok)
	}
	if got := strings.Join(asked, " "); got != "000000030000000100000003 000000030000000100000002" {
		t.Fatalf("asked %s", got)
	}
	if _, ok := walEnd(t.TempDir(), nil); ok {
		t.Fatal("an empty directory has an end")
	}
}

func TestTheLastRecordOfADump(t *testing.T) {
	const dump = `pg_waldump: first record is after 0/3FFFF00
rmgr: Heap        len (rec/tot):     59/  8187, tx:        757, lsn: 0/03FFFFA0, prev 0/03FFFF60, desc: INSERT off: 166, flags: 0x00, blkref #0: rel 1
rmgr: Transaction len (rec/tot):     34/    34, tx:        758, lsn: 1/0462C3C0, prev 1/0462C380, desc: COMMIT 2026-12-22 12:20:55.700959 UTC
`
	if end, ok := lastRecordEndIn(strings.NewReader(dump)); !ok || end != 1<<32|0x462C3E8 {
		t.Fatalf("%X %v", end, ok)
	}
	if _, ok := lastRecordEndIn(strings.NewReader("pg_waldump: error: could not find a valid record\n")); ok {
		t.Fatal("a dump without a record has an end")
	}
}

func TestACreatedClusterMayFormWhateverTheRecoverySetting(t *testing.T) {
	dir := t.TempDir()
	touch := func(name string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(filepath.Join(dir, name)), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, name), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	touch("global/pg_control")
	cfg := recoveryTestConfig()
	if mayFormAroundData(cfg, dir) {
		t.Fatal("a cluster that has run is recovered although the spec forbids it")
	}
	touch(".flux-agent/first-creation")
	if !mayFormAroundData(cfg, dir) {
		t.Fatal("a created cluster cannot start")
	}
	touch("standby.signal")
	if mayFormAroundData(cfg, dir) {
		t.Fatal("a replica copied before the first primary was set up is no created cluster")
	}
	cfg.DeadClusterRecovery = true
	if !mayFormAroundData(cfg, dir) {
		t.Fatal("the spec allows a recovery")
	}
}
