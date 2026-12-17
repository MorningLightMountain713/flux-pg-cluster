package main

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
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
	if fileExists(filepath.Join(mount, "PG_VERSION")) {
		return mount, true, nil
	}
	if b, err := os.ReadFile(filepath.Join(mount, activeDataFile)); err == nil {
		name := strings.TrimSpace(string(b))
		if !versionedDataDir.MatchString(name) || !fileExists(filepath.Join(mount, name, "PG_VERSION")) {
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
		if entry.IsDir() && versionedDataDir.MatchString(entry.Name()) && fileExists(filepath.Join(mount, entry.Name(), "PG_VERSION")) {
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

var (
	dataDirMu    sync.Mutex
	dataDirFound string
)

// pgDataDir is this member's PostgreSQL data directory: the one holding its
// cluster or, on a volume that holds none, the mount itself, where every reader
// finds no data. Once a cluster is found the answer is kept for the process.
// init refuses to start a member whose mount cannot be read this way.
func pgDataDir() string {
	dataDirMu.Lock()
	defer dataDirMu.Unlock()
	if dataDirFound != "" {
		return dataDirFound
	}
	dir, found, err := locateDataDir(postgresMount)
	if err != nil {
		panic(fmt.Sprintf("PostgreSQL data directory: %v", err))
	}
	if !found {
		return postgresMount
	}
	dataDirFound = dir
	return dir
}

// resetDataDirCache forgets the located data directory, after this process
// has moved or replaced it.
func resetDataDirCache() {
	dataDirMu.Lock()
	defer dataDirMu.Unlock()
	dataDirFound = ""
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
