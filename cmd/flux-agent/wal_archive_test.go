package main

import (
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/patroni"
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
	src, root := t.TempDir(), t.TempDir()
	seg := "000000010000000000000003"
	writeFile(t, filepath.Join(src, seg), 1024, 1)
	if err := archiveWAL(root, "7", filepath.Join(src, seg), seg, 1<<30); err != nil {
		t.Fatal(err)
	}
	if err := archiveWAL(root, "7", filepath.Join(src, seg), seg, 1<<30); err != nil {
		t.Fatalf("an identical file archived again must succeed: %v", err)
	}
	writeFile(t, filepath.Join(src, seg), 1024, 2)
	if err := archiveWAL(root, "8", filepath.Join(src, seg), seg, 1<<30); err != nil {
		t.Fatalf("another system's file under the same name must be archived apart: %v", err)
	}
	if err := archiveWAL(root, "7", filepath.Join(src, seg), seg, 1<<30); !errors.Is(err, errWALDiffers) {
		t.Fatalf("a different file under an archived name must be refused, got %v", err)
	}
}

func TestPruningRemovesTheOldestSegmentsAndKeepsHistories(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "7")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	const seg = 16 << 20
	for _, name := range []string{"000000010000000000000001", "000000010000000000000002", "000000020000000000000003"} {
		writeFile(t, filepath.Join(dir, name), seg, 0)
	}
	writeFile(t, filepath.Join(dir, "00000002.history"), 64, 0)
	if err := pruneWALArchive(root, "7", 3*seg+1024, "000000020000000000000003"); err != nil { // room for the history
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

func TestPruningRemovesOtherSystemsLeastRecentFirstBeforeThisSystemsSegments(t *testing.T) {
	root := t.TempDir()
	const seg = 16 << 20
	for _, system := range []string{"5", "6", "7"} {
		if err := os.Mkdir(filepath.Join(root, system), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	writeFile(t, filepath.Join(root, "5", "000000010000000000000001"), seg, 0)
	writeFile(t, filepath.Join(root, "6", "000000010000000000000001"), seg, 0)
	writeFile(t, filepath.Join(root, "7", "000000010000000000000001"), seg, 0)
	old := filepath.Join(root, "6", "000000010000000000000001")
	if err := os.Chtimes(old, time.Unix(1, 0), time.Unix(1, 0)); err != nil {
		t.Fatal(err)
	}
	if err := pruneWALArchive(root, "7", 3*seg, "000000010000000000000002"); err != nil {
		t.Fatal(err)
	}
	for path, want := range map[string]bool{"5": true, "6": false, "7/000000010000000000000001": true} {
		_, err := os.Stat(filepath.Join(root, path))
		if (err == nil) != want {
			t.Errorf("%s present=%v, want %v", path, err == nil, want)
		}
	}
}

func TestTheSystemIdentifierIsReadFromTheDataDirectoryOfTheWALPath(t *testing.T) {
	dataDir := t.TempDir()
	for _, d := range []string{"global", "pg_wal"} {
		if err := os.Mkdir(filepath.Join(dataDir, d), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	control := make([]byte, 8192)
	binary.NativeEndian.PutUint64(control, 7720335391351498945)
	if err := os.WriteFile(filepath.Join(dataDir, "global", "pg_control"), control, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Chdir(dataDir) // where PostgreSQL runs archive_command and restore_command
	for _, path := range []string{"pg_wal/RECOVERYXLOG", filepath.Join(dataDir, "pg_wal", "000000010000000000000003")} {
		got, err := walSystemID(path)
		if err != nil || got != "7720335391351498945" {
			t.Errorf("%s: %q, %v", path, got, err)
		}
	}
}

func TestRestoreAsksOnlyThePeersPatroniListsAndEveryConfiguredPeerWithoutIt(t *testing.T) {
	configured := []string{"10.0.0.1:2379", "10.0.0.2:2379", "10.0.0.3:2379"}
	listed := []patroni.ClusterMember{{Host: "10.0.0.1"}, {Host: "10.0.0.3"}} // 10.0.0.2 died
	if got := peersToAsk(listed, nil, configured, "10.0.0.1"); !reflect.DeepEqual(got, []string{"10.0.0.3"}) {
		t.Errorf("with Patroni's list: %v", got)
	}
	if got := peersToAsk(nil, errors.New("refused"), configured, "10.0.0.1"); !reflect.DeepEqual(got, []string{"10.0.0.2", "10.0.0.3"}) {
		t.Errorf("without it: %v", got)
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

func TestARestoreMissIsReportedOncePerFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "miss")
	seg := "000000030000000000000005"
	if !firstRestoreMiss(path, seg) {
		t.Fatal("first miss not reported")
	}
	if firstRestoreMiss(path, seg) {
		t.Fatal("the same file reported again while PostgreSQL waits on it")
	}
	if !firstRestoreMiss(path, "00000004.history") {
		t.Fatal("a miss on another file not reported")
	}
	clearRestoreMiss(path)
	if !firstRestoreMiss(path, "00000004.history") {
		t.Fatal("a miss after a restore not reported")
	}
}

func TestARestoreMissNamesEachPeersAnswer(t *testing.T) {
	got := restoreMissMessage("000000030000000000000005", []string{"10.0.0.2: not held", "10.0.0.3: exit status 2: connection refused"})
	for _, want := range []string{"000000030000000000000005", "10.0.0.2: not held", "10.0.0.3: exit status 2: connection refused"} {
		if !strings.Contains(got, want) {
			t.Fatalf("%q lacks %q", got, want)
		}
	}
	if got := restoreMissMessage("000000030000000000000005", nil); !strings.Contains(got, "no peer to ask") {
		t.Fatalf("%q", got)
	}
}
