package identity

import (
	"os"
	"path/filepath"
	"testing"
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
