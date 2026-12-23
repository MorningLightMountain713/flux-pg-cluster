package pgdata

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func holdCluster(t *testing.T, dir, major string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "PG_VERSION"), []byte(major+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestLocateDataDir(t *testing.T) {
	t.Run("an empty volume holds no cluster", func(t *testing.T) {
		mount := t.TempDir()
		if dir, found, err := LocateDataDir(mount); err != nil || found || dir != "" {
			t.Fatalf("got %q %v %v", dir, found, err)
		}
	})
	t.Run("a missing volume holds no cluster", func(t *testing.T) {
		if _, found, err := LocateDataDir(filepath.Join(t.TempDir(), "absent")); err != nil || found {
			t.Fatalf("got %v %v", found, err)
		}
	})
	t.Run("a cluster at the mount root is found there", func(t *testing.T) {
		mount := t.TempDir()
		holdCluster(t, mount, "15")
		holdCluster(t, filepath.Join(mount, "pg18"), "18")
		if dir, found, err := LocateDataDir(mount); err != nil || !found || dir != mount {
			t.Fatalf("got %q %v %v", dir, found, err)
		}
	})
	t.Run("the only versioned directory holding a cluster is found", func(t *testing.T) {
		mount := t.TempDir()
		holdCluster(t, filepath.Join(mount, "pg18"), "18")
		if err := os.MkdirAll(filepath.Join(mount, "pg19"), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(mount, "lost+found"), 0o700); err != nil {
			t.Fatal(err)
		}
		if dir, found, err := LocateDataDir(mount); err != nil || !found || dir != filepath.Join(mount, "pg18") {
			t.Fatalf("got %q %v %v", dir, found, err)
		}
	})
	t.Run("two clusters need the active file", func(t *testing.T) {
		mount := t.TempDir()
		holdCluster(t, filepath.Join(mount, "pg15"), "15")
		holdCluster(t, filepath.Join(mount, "pg18"), "18")
		if _, _, err := LocateDataDir(mount); err == nil || !strings.Contains(err.Error(), ActiveDataFile) {
			t.Fatalf("two clusters without %s must be refused, got %v", ActiveDataFile, err)
		}
		if err := os.WriteFile(filepath.Join(mount, ActiveDataFile), []byte("pg18\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if dir, found, err := LocateDataDir(mount); err != nil || !found || dir != filepath.Join(mount, "pg18") {
			t.Fatalf("got %q %v %v", dir, found, err)
		}
	})
	t.Run("an active file naming no cluster is refused", func(t *testing.T) {
		mount := t.TempDir()
		holdCluster(t, filepath.Join(mount, "pg15"), "15")
		for _, name := range []string{"pg18", "../etc", "data"} {
			if err := os.WriteFile(filepath.Join(mount, ActiveDataFile), []byte(name), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, _, err := LocateDataDir(mount); err == nil {
				t.Fatalf("%s naming %q must be refused", ActiveDataFile, name)
			}
		}
	})
}

func TestTheDataDirectoryIsFoundWhereItIsNow(t *testing.T) {
	mount := t.TempDir()
	put := func(name, content string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(filepath.Join(mount, name)), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(mount, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	drop := func(name string) {
		t.Helper()
		if err := os.RemoveAll(filepath.Join(mount, name)); err != nil {
			t.Fatal(err)
		}
	}
	member := dataDirFinder{mount: mount}
	is := func(when, want string) {
		t.Helper()
		if got, err := member.current(); err != nil || got != filepath.Join(mount, want) {
			t.Fatalf("%s: %q, %v; want %q", when, got, err, want)
		}
	}
	is("an empty volume", "")
	put("PG_VERSION", "15\n")
	is("a cluster at the volume's root", "")
	put(layoutJournal, "{}")
	drop("PG_VERSION")
	is("part-way through its move", "")
	put("pg15/PG_VERSION", "15\n")
	drop(layoutJournal)
	is("moved into the versioned layout", "pg15")
	put(ActiveDataFile, "pg15\n")
	put("pg18/PG_VERSION", "18\n")
	is("while the new major is linked", "pg15")
	put(ActiveDataFile, "pg18\n")
	is("upgraded", "pg18")
	drop("pg15")
	drop("pg18")
	drop(ActiveDataFile)
	is("dropped to be cloned again", "")
	put(layoutJournal, "{}")
	if _, err := member.current(); err == nil {
		t.Fatal("a volume that never held a cluster cannot be part-way through a move")
	}
}
