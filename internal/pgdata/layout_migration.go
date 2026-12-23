package pgdata

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/RunOnFlux/flux-pg-cluster/internal/files"
)

// layoutJournal, inside the mount, names the pg<major> directory a cluster at
// the mount root is being moved into. While it exists the cluster is half
// moved: nothing may start on it, and MoveRootCluster finishes the move.
const layoutJournal = ".flux-layout-move"

// MoveRootCluster moves a cluster held at the mount root into mount/pg<major>,
// the versioned layout a major upgrade needs. Every entry is renamed, so the
// move is instant on one filesystem and copies nothing. A crash part-way
// leaves the journal, and the next call finishes the same move.
func MoveRootCluster(mount, major string) (string, error) {
	target, err := rootMoveTarget(mount, major)
	if err != nil || target == "" {
		return target, err
	}
	dest := filepath.Join(mount, target)
	if err := os.MkdirAll(dest, 0o700); err != nil {
		return "", err
	}
	if err := CopyOwnership(mount, dest); err != nil {
		return "", err
	}
	entries, err := os.ReadDir(mount)
	if err != nil {
		return "", err
	}
	for _, entry := range entries {
		name := entry.Name()
		if name == layoutJournal || name == target {
			continue
		}
		if err := os.Rename(filepath.Join(mount, name), filepath.Join(dest, name)); err != nil {
			return "", fmt.Errorf("move %s into %s: %w", name, target, err)
		}
	}
	if err := syncDir(dest); err != nil {
		return "", err
	}
	if err := os.Remove(filepath.Join(mount, layoutJournal)); err != nil {
		return "", err
	}
	return dest, syncDir(mount)
}

// rootMoveTarget is the directory a root cluster moves into: the journal's,
// when a move was interrupted, or pg<major> for a cluster still at the root,
// recorded in a new journal. It is "" when the mount holds no root cluster.
func rootMoveTarget(mount, major string) (string, error) {
	b, err := os.ReadFile(filepath.Join(mount, layoutJournal))
	if err == nil {
		target := strings.TrimSpace(string(b))
		if !versionedDataDir.MatchString(target) {
			return "", fmt.Errorf("%s names %q", layoutJournal, target)
		}
		return target, nil
	}
	if !os.IsNotExist(err) {
		return "", err
	}
	if !files.Exists(filepath.Join(mount, "PG_VERSION")) {
		return "", nil
	}
	held, err := DataPostgresMajor(mount)
	if err != nil {
		return "", err
	}
	if held != major {
		return "", fmt.Errorf("the root cluster is PostgreSQL %s, not %s", held, major)
	}
	target := "pg" + major
	if _, err := os.Lstat(filepath.Join(mount, target)); err == nil {
		return "", fmt.Errorf("%s already exists beside the root cluster", target)
	}
	if err := files.WriteAtomic(filepath.Join(mount, layoutJournal), []byte(target+"\n")); err != nil {
		return "", err
	}
	return target, syncDir(mount)
}

// LayoutMoveInProgress reports a root cluster part-way through its move.
func LayoutMoveInProgress(mount string) bool {
	return files.Exists(filepath.Join(mount, layoutJournal))
}

func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

func CopyOwnership(from, to string) error {
	if os.Geteuid() != 0 {
		return nil
	}
	uid, gid, err := OwnerOf(from)
	if err != nil {
		return err
	}
	return os.Chown(to, uid, gid)
}

func OwnerOf(path string) (uid, gid int, err error) {
	info, err := os.Stat(path)
	if err != nil {
		return 0, 0, err
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return 0, 0, errors.New("file owner unavailable")
	}
	return int(st.Uid), int(st.Gid), nil
}
