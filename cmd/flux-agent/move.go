package main

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
)

// moveSourceMajorFile records the source's PostgreSQL major for a moving
// member whose volume holds no data yet: the copy must run that major.
var moveSourceMajorFile = "/etc/flux-move/source-major"

// sourceConnString reaches a source member's PostgreSQL as the superuser
// (the two apps share the password), trusting the source's CA.
func sourceConnString(cfg *config.Config, src config.MoveSource, host string) string {
	conn := fmt.Sprintf("host=%s port=%d dbname=postgres user=postgres connect_timeout=10 "+
		"tcp_user_timeout=10000 keepalives=1 keepalives_idle=10 keepalives_interval=5 keepalives_count=3",
		host, src.PGPort)
	if cfg.SSLEnabled {
		conn += " sslmode=verify-ca sslrootcert=" + sourceCertDir + "/ca/ca.crt"
	}
	return conn
}

// sourceSQL runs query on a source member and returns its unaligned output.
func sourceSQL(cfg *config.Config, src config.MoveSource, host, query string) (string, error) {
	cmd := exec.Command("psql", "-X", "-At", "-v", "ON_ERROR_STOP=1", "-d", sourceConnString(cfg, src, host), "-c", query)
	cmd.Env = append(os.Environ(), peerSQLEnv(cfg)...)
	out, err := cmd.Output()
	if err != nil {
		if exit, ok := err.(*exec.ExitError); ok && len(exit.Stderr) > 0 {
			return "", fmt.Errorf("%w: %s", err, strings.TrimSpace(strings.SplitN(string(exit.Stderr), "\n", 2)[0]))
		}
		return "", err
	}
	return strings.TrimSpace(string(out)), nil
}

// majorFromVersionNum is the major of a server_version_num (150012 -> "15").
func majorFromVersionNum(num string) (string, error) {
	n, err := strconv.Atoi(strings.TrimSpace(num))
	if err != nil || n < 100000 {
		return "", fmt.Errorf("server_version_num %q", num)
	}
	return strconv.Itoa(n / 10000), nil
}

// sourceMajor asks the source's members, in turn, for their PostgreSQL major.
func sourceMajor(cfg *config.Config, src config.MoveSource) (string, error) {
	var last error
	for _, host := range cfg.MoveFromIPs {
		out, err := sourceSQL(cfg, src, host, "SHOW server_version_num")
		if err == nil {
			return majorFromVersionNum(out)
		}
		last = fmt.Errorf("%s: %w", host, err)
	}
	return "", fmt.Errorf("no member of %s answered: %v", src.App, last)
}

// recordMoveSourceMajor writes major for currentPostgresPlan.
func recordMoveSourceMajor(major string) error {
	if err := os.MkdirAll(filepath.Dir(moveSourceMajorFile), 0o755); err != nil {
		return err
	}
	return os.WriteFile(moveSourceMajorFile, []byte(major+"\n"), 0o644)
}

// dataMajorOrMoveSource is the major of the data this member runs: its own
// data's when it holds any, else, while it moves, the source's.
func dataMajorOrMoveSource(dataMajor string, found bool) string {
	if found {
		return dataMajor
	}
	b, err := os.ReadFile(moveSourceMajorFile)
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}
