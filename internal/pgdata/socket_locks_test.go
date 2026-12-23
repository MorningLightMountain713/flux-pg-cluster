package pgdata

import (
	"os"
	"path/filepath"
	"testing"
)

func TestAContainerStartsWithoutTheLastOnesSocketLocks(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{".s.PGSQL.5432", ".s.PGSQL.5432.lock", ".s.PGSQL.6432.lock", "keep.me"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("1194\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := RemoveStaleSocketLocks(dir); err != nil {
		t.Fatal(err)
	}
	left, _ := os.ReadDir(dir)
	if len(left) != 1 || left[0].Name() != "keep.me" {
		t.Fatalf("left %v: PostgreSQL's socket files must go, nothing else", left)
	}
	if err := RemoveStaleSocketLocks(filepath.Join(dir, "absent")); err != nil {
		t.Fatalf("an absent directory: %v", err)
	}
}
