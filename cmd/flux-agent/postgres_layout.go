package main

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"

	"github.com/RunOnFlux/flux-pg-cluster/internal/files"
)

// postgresMount is where the deployment mounts PostgreSQL's volume.
const postgresMount = "/var/lib/postgresql/data"

// activeDataFile names, inside the mount, the data directory that runs when the
// mount holds more than one (during and after a major upgrade).
const activeDataFile = ".flux-active-data"

var versionedDataDir = regexp.MustCompile(`^pg([0-9]+)$`)

// locateDataDir finds the data directory holding a cluster under mount:
//
//   - the mount itself, when it holds PG_VERSION (a cluster created before the
//     versioned layout);
//   - otherwise mount/pg<major>, the one named by activeDataFile when it names
//     one, or the only pg<major> holding PG_VERSION.
//
// found is false when the mount holds no cluster.
func locateDataDir(mount string) (dir string, found bool, err error) {
	if layoutMoveInProgress(mount) {
		return "", false, fmt.Errorf("%s: a cluster is part-way through its move into the versioned layout", mount)
	}
	if files.Exists(filepath.Join(mount, "PG_VERSION")) {
		return mount, true, nil
	}
	if b, err := os.ReadFile(filepath.Join(mount, activeDataFile)); err == nil {
		name := strings.TrimSpace(string(b))
		if !versionedDataDir.MatchString(name) || !files.Exists(filepath.Join(mount, name, "PG_VERSION")) {
			return "", false, fmt.Errorf("%s names %q, which holds no cluster", activeDataFile, name)
		}
		return filepath.Join(mount, name), true, nil
	} else if !os.IsNotExist(err) {
		return "", false, err
	}
	entries, err := os.ReadDir(mount)
	if os.IsNotExist(err) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	var held []string
	for _, entry := range entries {
		if entry.IsDir() && versionedDataDir.MatchString(entry.Name()) && files.Exists(filepath.Join(mount, entry.Name(), "PG_VERSION")) {
			held = append(held, entry.Name())
		}
	}
	switch len(held) {
	case 0:
		return "", false, nil
	case 1:
		return filepath.Join(mount, held[0]), true, nil
	}
	return "", false, fmt.Errorf("%s holds clusters in %s and no %s names the active one", mount, strings.Join(held, ", "), activeDataFile)
}

// newDataDir is where a new cluster at major is created under mount.
func newDataDir(mount, major string) string {
	return filepath.Join(mount, "pg"+major)
}

// dataDirFinder answers where the cluster under mount is now. The updater moves
// it while other processes of this member run, into the versioned layout and at a
// major upgrade, so none of them may keep an answer.
type dataDirFinder struct {
	mount string
	mu    sync.Mutex
	last  string
}

// current is the data directory holding the cluster or, where there is none, the
// mount itself, where every reader finds no data. While files are being moved it
// is the last one found.
func (f *dataDirFinder) current() (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	dir, found, err := locateDataDir(f.mount)
	if err != nil {
		if f.last != "" {
			return f.last, nil
		}
		return "", err
	}
	if !found {
		f.last = ""
		return f.mount, nil
	}
	f.last = dir
	return dir, nil
}

var memberDataDir = dataDirFinder{mount: postgresMount}

// pgDataDir is this member's PostgreSQL data directory. init refuses to start a
// member whose mount cannot be read this way.
func pgDataDir() string {
	dir, err := memberDataDir.current()
	if err != nil {
		panic(fmt.Sprintf("PostgreSQL data directory: %v", err))
	}
	return dir
}

// newClusterDataDir is where this member's cluster lives once it exists: the
// located data directory, or for an empty volume mount/pg<major> at the
// planned major. Creation, cloning and Patroni's data_dir use it.
func newClusterDataDir() (string, error) {
	dir, found, err := locateDataDir(postgresMount)
	if err != nil || found {
		return dir, err
	}
	plan, err := currentPostgresPlan()
	if err != nil {
		return "", err
	}
	return newDataDir(postgresMount, plan.Run), nil
}
