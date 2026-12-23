package pgdata

import (
	"os"
	"path/filepath"
	"sort"
	"testing"
)

func rootCluster(t *testing.T, major string) string {
	t.Helper()
	mount := t.TempDir()
	holdCluster(t, mount, major)
	for _, name := range []string{"global", "base", "pg_wal", ".flux-agent"} {
		if err := os.MkdirAll(filepath.Join(mount, name), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(mount, "global", "pg_control"), []byte("control"), 0o600); err != nil {
		t.Fatal(err)
	}
	return mount
}

func names(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, e := range entries {
		out = append(out, e.Name())
	}
	sort.Strings(out)
	return out
}

func TestMoveRootClusterMovesEverythingIntoPgMajor(t *testing.T) {
	mount := rootCluster(t, "15")
	before := names(t, mount)
	dest, err := MoveRootCluster(mount, "15")
	if err != nil {
		t.Fatal(err)
	}
	if dest != filepath.Join(mount, "pg15") {
		t.Fatalf("moved into %s", dest)
	}
	if got := names(t, mount); len(got) != 1 || got[0] != "pg15" {
		t.Fatalf("mount holds %v after the move", got)
	}
	if got := names(t, dest); len(got) != len(before) {
		t.Fatalf("moved %v, had %v", got, before)
	}
	if b, err := os.ReadFile(filepath.Join(dest, "global", "pg_control")); err != nil || string(b) != "control" {
		t.Fatalf("pg_control not carried: %q %v", b, err)
	}
	if dir, found, err := LocateDataDir(mount); err != nil || !found || dir != dest {
		t.Fatalf("the moved cluster is located at %q %v %v", dir, found, err)
	}
}

func TestMoveRootClusterFinishesAnInterruptedMove(t *testing.T) {
	mount := rootCluster(t, "15")
	// A move that wrote its journal and moved two entries before the crash.
	if err := os.WriteFile(filepath.Join(mount, layoutJournal), []byte("pg15\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(mount, "pg15"), 0o700); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"PG_VERSION", "global"} {
		if err := os.Rename(filepath.Join(mount, name), filepath.Join(mount, "pg15", name)); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := LocateDataDir(mount); err == nil {
		t.Fatal("a half-moved cluster must not be located")
	}
	dest, err := MoveRootCluster(mount, "15")
	if err != nil {
		t.Fatal(err)
	}
	if got := names(t, dest); len(got) != 5 {
		t.Fatalf("resumed move left %v", got)
	}
	if LayoutMoveInProgress(mount) {
		t.Fatal("journal left after the move finished")
	}
}

func TestMoveRootClusterLeavesOtherLayoutsAlone(t *testing.T) {
	empty := t.TempDir()
	if dest, err := MoveRootCluster(empty, "15"); err != nil || dest != "" {
		t.Fatalf("empty volume: %q %v", dest, err)
	}
	versioned := t.TempDir()
	holdCluster(t, filepath.Join(versioned, "pg18"), "18")
	if dest, err := MoveRootCluster(versioned, "18"); err != nil || dest != "" {
		t.Fatalf("versioned volume: %q %v", dest, err)
	}
}

func TestMoveRootClusterRefusesAWrongMajor(t *testing.T) {
	mount := rootCluster(t, "15")
	if _, err := MoveRootCluster(mount, "18"); err == nil {
		t.Fatal("a PostgreSQL 15 cluster must not be moved into pg18")
	}
	if LayoutMoveInProgress(mount) {
		t.Fatal("a refused move must not leave a journal")
	}
}
