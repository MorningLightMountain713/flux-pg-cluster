package identity

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

const me, other = "192.0.2.10", "192.0.2.11"

// markedMember is a member's two volumes, PostgreSQL's with a cluster on it.
type markedMember struct {
	t            *testing.T
	etcd, volume string
}

func newMarkedMember(t *testing.T) markedMember {
	m := markedMember{t, filepath.Join(t.TempDir(), "etcd"), t.TempDir()}
	m.holdsACluster()
	return m
}

func (m markedMember) must(err error) {
	m.t.Helper()
	if err != nil {
		m.t.Fatal(err)
	}
}

func (m markedMember) holdsACluster() {
	m.t.Helper()
	m.must(os.MkdirAll(filepath.Join(m.volume, "pg18"), 0o700))
	m.must(os.WriteFile(filepath.Join(m.volume, "pg18", "PG_VERSION"), []byte("18\n"), 0o600))
}

// etcdStarts is a start of etcd on dir, which leaves a member's state there.
func (m markedMember) etcdStarts(dir string) {
	m.t.Helper()
	m.must(MarkEtcdDirectory(dir, m.volume, me))
	m.must(os.MkdirAll(filepath.Join(dir, "member", "wal"), 0o700))
}

func (m markedMember) fromEarlier(dir string) bool {
	return EtcdDirectoryIsFromEarlier(dir, m.volume, me)
}

func TestAnEtcdDirectoryThatComesBackIsFromEarlier(t *testing.T) {
	m := newMarkedMember(t)
	m.etcdStarts(m.etcd)
	m.etcdStarts(m.etcd)
	if m.fromEarlier(m.etcd) {
		t.Fatal("the directory etcd ran on last is taken for an old one")
	}
	inTheContainer := filepath.Join(t.TempDir(), "etcd")
	m.etcdStarts(inTheContainer) // the mount is out of the spec
	if !m.fromEarlier(m.etcd) {
		t.Fatal("the mount is back with the state of before, and nothing says so")
	}
	m.must(ArchiveEtcdData(m.etcd))
	m.etcdStarts(m.etcd)
	if m.fromEarlier(m.etcd) || !m.fromEarlier(inTheContainer) {
		t.Fatal("the directory set aside and begun again is not the last one")
	}
}

func TestADirectoryAnEarlierImageLeftIsFromEarlierOnceAnotherWasUsed(t *testing.T) {
	m := newMarkedMember(t)
	m.must(os.MkdirAll(filepath.Join(m.etcd, "member", "wal"), 0o700)) // no mark
	if m.fromEarlier(m.etcd) {
		t.Fatal("the first start of an image with marks sets etcd's state aside")
	}
	m.etcdStarts(filepath.Join(t.TempDir(), "etcd"))
	if !m.fromEarlier(m.etcd) {
		t.Fatal("a directory without a mark is taken for the last one used")
	}
}

func TestAnotherMembersMarkSaysNothing(t *testing.T) {
	m := newMarkedMember(t)
	m.etcdStarts(m.etcd)
	m.must(writeEtcdMark(m.volume, etcdMark{Mark: "theirs", Member: other})) // a clone, or a backup of that member
	if m.fromEarlier(m.etcd) {
		t.Fatal("a clone sets this member's etcd state aside")
	}
	m.must(KeepEtcdMark(m.etcd, m.volume, me))
	if got := readEtcdMark(m.volume, me); got == "" || got != readEtcdMark(m.etcd, "") {
		t.Fatalf("this member's own mark is not kept again: %q", got)
	}
}

func TestAnEmptyVolumeStaysEmptyUntilItHoldsACluster(t *testing.T) {
	m := markedMember{t, filepath.Join(t.TempDir(), "etcd"), t.TempDir()}
	m.etcdStarts(m.etcd)
	m.must(KeepEtcdMark(m.etcd, m.volume, me))
	if !DirectoryIsEmpty(m.volume) {
		t.Fatal("the mark makes an empty volume count as data")
	}
	m.holdsACluster()
	m.must(KeepEtcdMark(m.etcd, m.volume, me))
	if readEtcdMark(m.volume, me) == "" {
		t.Fatal("the database came, and its volume does not name etcd's directory")
	}
}

func TestTheMarkIsNoEtcdState(t *testing.T) {
	m := newMarkedMember(t)
	m.must(MarkEtcdDirectory(m.etcd, m.volume, me)) // etcd did not come to run
	if !EtcdDataDirectoryIsFresh(m.etcd) || !etcdRecoveryDataEmpty(m.etcd) {
		t.Fatal("the mark alone blocks a creation or a recovery")
	}
}

// lastWritten gives a file of etcd's state or of the database this time.
func (m markedMember) lastWritten(path string, at time.Time) {
	m.t.Helper()
	m.must(os.MkdirAll(filepath.Dir(path), 0o700))
	m.must(os.WriteFile(path, []byte("x"), 0o600))
	m.must(os.Chtimes(path, at, at))
}

func TestWithoutMarksTheLastWritesTellAnOldEtcdDirectory(t *testing.T) {
	stopped := time.Now().Add(-time.Hour)
	const wal, segment, control = "member/wal/0.wal", "pg18/pg_wal/000000010000000000000001", "pg18/global/pg_control"
	cases := []struct {
		name          string
		etcd          time.Duration // etcd's last write, from the container's stop
		segment, ctrl time.Duration // the database's
		want          bool
	}{
		{"both ran until the stop", -3 * time.Second, -20 * time.Second, 5 * time.Second, false},
		{"a slow stop", -5 * time.Second, 0, 45 * time.Second, false},
		{"an idle database", 0, -10 * time.Hour, -10 * time.Hour, false},
		{"the database went on, by its WAL", -11 * time.Minute, 0, -20 * time.Minute, true},
		{"the database went on, by its control file", -11 * time.Minute, -20 * time.Minute, 0, true},
	}
	for _, c := range cases {
		m := newMarkedMember(t)
		m.lastWritten(filepath.Join(m.etcd, wal), stopped.Add(c.etcd))
		m.lastWritten(filepath.Join(m.volume, segment), stopped.Add(c.segment))
		m.lastWritten(filepath.Join(m.volume, control), stopped.Add(c.ctrl))
		if got := m.fromEarlier(m.etcd); got != c.want {
			t.Errorf("%s: from earlier %v, want %v", c.name, got, c.want)
		}
	}

	m := newMarkedMember(t) // its etcd state holds no file to read a time from
	m.lastWritten(filepath.Join(m.volume, segment), stopped)
	if m.fromEarlier(m.etcd) {
		t.Error("an etcd directory without a time is taken for an old one")
	}
	m = newMarkedMember(t)
	m.lastWritten(filepath.Join(m.etcd, wal), stopped.Add(-time.Hour))
	m.lastWritten(filepath.Join(m.volume, segment), stopped)
	m.must(writeEtcdMark(m.etcd, etcdMark{Mark: "its-own"}))
	if m.fromEarlier(m.etcd) {
		t.Error("beside a volume without a mark, one just cloned, a marked directory is judged by time")
	}
}
