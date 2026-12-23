package files

import (
	"os"
	"path/filepath"
	"testing"
)

func TestExistsTakesAFileOrADirectoryAndDirExistsADirectoryOnly(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "f")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for path, want := range map[string][2]bool{dir: {true, true}, file: {true, false}, filepath.Join(dir, "none"): {false, false}} {
		if got := [2]bool{Exists(path), DirExists(path)}; got != want {
			t.Errorf("%s: Exists and DirExists %v, want %v", path, got, want)
		}
	}
}

func TestWriteAtomicReplacesTheContentAndLeavesNoOtherFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sub", "cluster.json")
	for _, content := range []string{"one", "two"} {
		if err := WriteAtomic(path, []byte(content)); err != nil {
			t.Fatal(err)
		}
		got, err := os.ReadFile(path)
		if err != nil || string(got) != content {
			t.Fatalf("read %q, %v; want %q", got, err, content)
		}
	}
	entries, _ := os.ReadDir(filepath.Dir(path))
	if len(entries) != 1 {
		t.Fatalf("%d entries beside the file, want the file alone", len(entries))
	}
	if info, _ := os.Stat(path); info.Mode().Perm() != 0o644 {
		t.Fatalf("mode %v, want 0644", info.Mode().Perm())
	}
}
