package backup

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestADumpsTimeIsTheOneItsNameRecords(t *testing.T) {
	at, ok := dumpTime("pgdumpall-20261219T101500Z.sql.gz")
	if !ok || !at.Equal(time.Date(2026, 12, 19, 10, 15, 0, 0, time.UTC)) {
		t.Fatalf("got %v %v", at, ok)
	}
	for _, name := range []string{"pre-upgrade-15-to-18-20261219T090459Z.sql.gz", "pgdumpall-garbage.sql.gz", "pgdumpall-20261219T101500Z.sql.gz.tmp"} {
		if _, ok := dumpTime(name); ok {
			t.Fatalf("%s read as a dump", name)
		}
	}
}

func TestAMemberCopiesThePrimarysNewestDumpOnce(t *testing.T) {
	remote := []remoteDump{
		{Name: "pgdumpall-20261219T090000Z.sql.gz", Size: 10},
		{Name: "pgdumpall-20261219T100000Z.sql.gz", Size: 20},
		{Name: "pre-upgrade-15-to-18-20261219T110000Z.sql.gz", Size: 30},
	}
	d, ok := dumpToCopy(remote, nil)
	if !ok || d.Name != "pgdumpall-20261219T100000Z.sql.gz" {
		t.Fatalf("got %+v %v", d, ok)
	}
	held := []backupFile{{path: "/b/pgdumpall-20261219T100000Z.sql.gz"}}
	if d, ok := dumpToCopy(remote, held); ok {
		t.Fatalf("copied a dump it holds: %+v", d)
	}
	if _, ok := dumpToCopy(nil, nil); ok {
		t.Fatal("copied with nothing on the primary")
	}
}

func TestADumpIsCopiedInChunks(t *testing.T) {
	want := bytes.Repeat([]byte("0123456789"), dumpCopyChunk/5+3) // two full chunks and a part
	dst := filepath.Join(t.TempDir(), "d")
	reads := 0
	err := copyDumpTo(dst, int64(len(want)), func(offset, length int64) ([]byte, error) {
		reads++
		if length > dumpCopyChunk {
			t.Fatalf("read %d bytes at once", length)
		}
		return want[offset : offset+length], nil
	})
	if err != nil {
		t.Fatal(err)
	}
	got, _ := os.ReadFile(dst)
	if !bytes.Equal(got, want) || reads != 3 {
		t.Fatalf("copied %d of %d bytes in %d reads", len(got), len(want), reads)
	}
}

func TestACopyFailsOnAShortReadOrAPrunedDump(t *testing.T) {
	dst := filepath.Join(t.TempDir(), "d")
	if err := copyDumpTo(dst, 100, func(offset, length int64) ([]byte, error) { return make([]byte, length-1), nil }); err == nil {
		t.Fatal("a short read was accepted")
	}
	if err := copyDumpTo(dst, 100, func(int64, int64) ([]byte, error) { return nil, errDumpGone }); !errors.Is(err, errDumpGone) {
		t.Fatalf("got %v", err)
	}
}
