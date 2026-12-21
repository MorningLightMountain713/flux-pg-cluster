package main

import (
	"os"
	"path/filepath"
	"strings"
)

// postgresSocketDir is PostgreSQL's unix_socket_directories (patroni.yml.tpl).
const postgresSocketDir = "/var/run/postgresql"

// removeStaleSocketLocks removes PostgreSQL's socket files and their lock
// files from dir. It runs as the container starts, when no PostgreSQL runs in
// it: the directory survives a container restart, process IDs start again from
// 1, and a lock naming a process ID something else now holds keeps every new
// postmaster from starting. Patroni covers postmaster.pid in the data
// directory; nothing covers these.
func removeStaleSocketLocks(dir string) error {
	entries, err := os.ReadDir(dir)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".s.PGSQL.") {
			if err := os.Remove(filepath.Join(dir, e.Name())); err != nil && !os.IsNotExist(err) {
				return err
			}
		}
	}
	return nil
}
