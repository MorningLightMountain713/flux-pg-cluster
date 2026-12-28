package identity

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/files"
	"github.com/RunOnFlux/flux-pg-cluster/internal/pgdata"
)

// etcd relies on a member never forgetting what it has voted and stored. A
// directory from earlier breaks that: a mount taken out of the spec and put
// back shows its files as they were, and several members' old directories can
// have a quorum together, with a leader and synchronous standbys of then. So
// etcd's directory carries a mark, and PostgreSQL's volume names the mark of
// the directory this member used last.

// etcdMark names one etcd directory. On PostgreSQL's volume it names the member
// too: a clone or a backup of another member brings that one's.
type etcdMark struct {
	Mark   string `json:"mark"`
	Member string `json:"member,omitempty"`
}

const etcdMarkFile = ".flux-etcd-mark.json"

func readEtcdMark(dir, member string) string {
	var m etcdMark
	b, err := os.ReadFile(filepath.Join(dir, etcdMarkFile))
	if err != nil || json.Unmarshal(b, &m) != nil || m.Member != member {
		return ""
	}
	return m.Mark
}

func writeEtcdMark(dir string, m etcdMark) error {
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	return files.WriteAtomic(filepath.Join(dir, etcdMarkFile), b)
}

// EtcdDirectoryIsFromEarlier reports whether PostgreSQL's volume names another
// etcd directory than this one as the last this member used. Where neither has
// a mark, as an earlier image leaves them, the times of their last writes
// decide. A volume without a mark beside a marked directory says nothing: it is
// empty or just cloned.
func EtcdDirectoryIsFromEarlier(etcdDir, volume, member string) bool {
	last, own := readEtcdMark(volume, member), readEtcdMark(etcdDir, "")
	if last == "" && own == "" {
		return writtenLongBefore(etcdDir, volume)
	}
	return last != "" && last != own
}

// stoppedTogether is how far apart the last writes of a member's etcd and
// PostgreSQL may be when one container ran both. etcd writes at each of
// Patroni's cycles, seconds apart; the rest is what a stop takes.
const stoppedTogether = time.Minute

// writtenLongBefore reports whether etcd's directory was last written well
// before PostgreSQL's data: the database went on beside another etcd directory.
// A member whose etcd alone was down that long is taken for one too. It joins
// again without etcd state, or the newest database decides.
func writtenLongBefore(etcdDir, volume string) bool {
	dataDir, holds, err := pgdata.LocateDataDir(volume)
	if err != nil || !holds {
		return false
	}
	etcd := lastWrite(filepath.Join(etcdDir, "member", "wal", "*"), filepath.Join(etcdDir, "member", "snap", "*"))
	database := lastWrite(filepath.Join(dataDir, "pg_wal", "*"), filepath.Join(dataDir, "global", "pg_control"))
	return !etcd.IsZero() && database.Sub(etcd) > stoppedTogether
}

// lastWrite is when the newest file any pattern matches was written, zero when
// there is none.
func lastWrite(patterns ...string) time.Time {
	var newest time.Time
	for _, pattern := range patterns {
		paths, _ := filepath.Glob(pattern) // fails on a malformed pattern alone
		for _, path := range paths {
			if info, err := os.Stat(path); err == nil && info.Mode().IsRegular() && info.ModTime().After(newest) {
				newest = info.ModTime()
			}
		}
	}
	return newest
}

// MarkEtcdDirectory makes this etcd directory the one this member used last,
// before etcd starts on it. A directory without a mark, a new one or one an
// earlier image left, gets its own.
func MarkEtcdDirectory(etcdDir, volume, member string) error {
	mark := readEtcdMark(etcdDir, "")
	if mark == "" {
		var random [16]byte
		if _, err := rand.Read(random[:]); err != nil {
			return err
		}
		mark = hex.EncodeToString(random[:])
		if err := os.MkdirAll(etcdDir, 0o755); err != nil {
			return err
		}
		if err := writeEtcdMark(etcdDir, etcdMark{Mark: mark}); err != nil {
			return fmt.Errorf("mark etcd's directory: %w", err)
		}
	}
	return nameEtcdMark(volume, member, mark)
}

// KeepEtcdMark names the directory etcd runs on where PostgreSQL's volume names
// none for this member: its database came after etcd started.
func KeepEtcdMark(etcdDir, volume, member string) error {
	mark := readEtcdMark(etcdDir, "")
	if mark == "" || readEtcdMark(volume, member) != "" {
		return nil
	}
	return nameEtcdMark(volume, member, mark)
}

// nameEtcdMark writes the mark on a volume that holds a cluster. An empty one
// stays empty: any file on it counts as data.
func nameEtcdMark(volume, member, mark string) error {
	if _, holds, err := pgdata.LocateDataDir(volume); err != nil || !holds {
		return nil
	}
	if readEtcdMark(volume, member) == mark {
		return nil
	}
	if err := writeEtcdMark(volume, etcdMark{Mark: mark, Member: member}); err != nil {
		return fmt.Errorf("name etcd's directory on PostgreSQL's volume: %w", err)
	}
	// In a root-layout cluster the volume is the data directory, which
	// pg_basebackup reads whole as postgres.
	return pgdata.CopyOwnership(volume, filepath.Join(volume, etcdMarkFile))
}
