package backup

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestADumpIsDueOnceTheNewestIsAnIntervalOld(t *testing.T) {
	now := time.Unix(1_000_000, 0)
	if !backupDue(nil, now, time.Hour) {
		t.Fatal("a member with no dump is due")
	}
	files := []backupFile{{mod: now.Add(-59 * time.Minute)}, {mod: now.Add(-3 * time.Hour)}}
	if backupDue(files, now, time.Hour) {
		t.Fatal("the newest dump is under an interval old")
	}
	files[0].mod = now.Add(-time.Hour)
	if !backupDue(files, now, time.Hour) {
		t.Fatal("the newest dump is an interval old")
	}
}

func TestListBackupsReturnsOnlyVerifiedDumpsNewestFirst(t *testing.T) {
	dir := t.TempDir()
	base := time.Now().Add(-time.Hour)
	for i, name := range []string{
		backupFilePrefix + "a" + backupFileSuffix,
		backupFilePrefix + "b" + backupFileSuffix,
		backupFilePrefix + "c" + backupFileSuffix + ".tmp",
		"pre-upgrade-15-to-18.sql.gz",
	} {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		mod := base.Add(time.Duration(i) * time.Minute)
		if err := os.Chtimes(p, mod, mod); err != nil {
			t.Fatal(err)
		}
	}
	files := listBackups(dir)
	if len(files) != 2 || filepath.Base(files[0].path) != backupFilePrefix+"b"+backupFileSuffix {
		t.Fatalf("got %+v", files)
	}
}
