package main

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
		if dir, found, err := locateDataDir(mount); err != nil || found || dir != "" {
			t.Fatalf("got %q %v %v", dir, found, err)
		}
	})
	t.Run("a missing volume holds no cluster", func(t *testing.T) {
		if _, found, err := locateDataDir(filepath.Join(t.TempDir(), "absent")); err != nil || found {
			t.Fatalf("got %v %v", found, err)
		}
	})
	t.Run("a cluster at the mount root is found there", func(t *testing.T) {
		mount := t.TempDir()
		holdCluster(t, mount, "15")
		holdCluster(t, filepath.Join(mount, "pg18"), "18")
		if dir, found, err := locateDataDir(mount); err != nil || !found || dir != mount {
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
		if dir, found, err := locateDataDir(mount); err != nil || !found || dir != filepath.Join(mount, "pg18") {
			t.Fatalf("got %q %v %v", dir, found, err)
		}
	})
	t.Run("two clusters need the active file", func(t *testing.T) {
		mount := t.TempDir()
		holdCluster(t, filepath.Join(mount, "pg15"), "15")
		holdCluster(t, filepath.Join(mount, "pg18"), "18")
		if _, _, err := locateDataDir(mount); err == nil || !strings.Contains(err.Error(), activeDataFile) {
			t.Fatalf("two clusters without %s must be refused, got %v", activeDataFile, err)
		}
		if err := os.WriteFile(filepath.Join(mount, activeDataFile), []byte("pg18\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if dir, found, err := locateDataDir(mount); err != nil || !found || dir != filepath.Join(mount, "pg18") {
			t.Fatalf("got %q %v %v", dir, found, err)
		}
	})
	t.Run("an active file naming no cluster is refused", func(t *testing.T) {
		mount := t.TempDir()
		holdCluster(t, filepath.Join(mount, "pg15"), "15")
		for _, name := range []string{"pg18", "../etc", "data"} {
			if err := os.WriteFile(filepath.Join(mount, activeDataFile), []byte(name), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, _, err := locateDataDir(mount); err == nil {
				t.Fatalf("%s naming %q must be refused", activeDataFile, name)
			}
		}
	})
}
