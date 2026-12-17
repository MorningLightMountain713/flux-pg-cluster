package main

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func writeFile(t *testing.T, path string, size int, b byte) {
	t.Helper()
	data := make([]byte, size)
	for i := range data {
		data[i] = b
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestArchivingTheSameFileTwiceSucceedsAndADifferentOneIsRefused(t *testing.T) {
	src, dir := t.TempDir(), t.TempDir()
	seg := "000000010000000000000003"
	writeFile(t, filepath.Join(src, seg), 1024, 1)
	if err := archiveWAL(dir, filepath.Join(src, seg), seg, 1<<30); err != nil {
		t.Fatal(err)
	}
	if err := archiveWAL(dir, filepath.Join(src, seg), seg, 1<<30); err != nil {
		t.Fatalf("an identical file archived again must succeed: %v", err)
	}
	writeFile(t, filepath.Join(src, seg), 1024, 2)
	if err := archiveWAL(dir, filepath.Join(src, seg), seg, 1<<30); !errors.Is(err, errWALDiffers) {
		t.Fatalf("a different file under an archived name must be refused, got %v", err)
	}
}

func TestPruningRemovesTheOldestSegmentsAndKeepsHistories(t *testing.T) {
	dir := t.TempDir()
	const seg = 16 << 20
	for _, name := range []string{"000000010000000000000001", "000000010000000000000002", "000000020000000000000003"} {
		writeFile(t, filepath.Join(dir, name), seg, 0)
	}
	writeFile(t, filepath.Join(dir, "00000002.history"), 64, 0)
	if err := pruneWALArchive(dir, 3*seg+1024, "000000020000000000000003"); err != nil { // room for the history
		t.Fatal(err)
	}
	for name, want := range map[string]bool{
		"000000010000000000000001": false,
		"000000010000000000000002": true,
		"000000020000000000000003": true,
		"00000002.history":         true,
	} {
		_, err := os.Stat(filepath.Join(dir, name))
		if (err == nil) != want {
			t.Errorf("%s present=%v, want %v", name, err == nil, want)
		}
	}
}

func TestOnlyWALFileNamesAreArchivedOrRestored(t *testing.T) {
	for name, want := range map[string]bool{
		"000000010000000000000003":                 true,
		"00000002.history":                         true,
		"000000010000000000000003.partial":         true,
		"000000010000000000000003.00000028.backup": true,
		"../etc/passwd":                            false,
		"000000010000000000000003'; DROP":          false,
		"00000001000000000000000g":                 false,
	} {
		if got := walFileName.MatchString(name); got != want {
			t.Errorf("%q: %v, want %v", name, got, want)
		}
	}
}
