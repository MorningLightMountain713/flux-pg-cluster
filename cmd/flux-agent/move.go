package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
	"github.com/RunOnFlux/flux-pg-cluster/internal/pg"
)

// sourceConnString reaches a source member's PostgreSQL as the superuser
// (the two apps share the password), trusting the source's CA.
func sourceConnString(cfg *config.Config, src config.MoveSource, host string) string {
	conn := fmt.Sprintf("host=%s port=%d dbname=postgres user=postgres connect_timeout=10 "+
		"tcp_user_timeout=10000 keepalives=1 keepalives_idle=10 keepalives_interval=5 keepalives_count=3",
		host, src.PGPort)
	if cfg.SSLEnabled {
		conn += " sslmode=verify-ca sslrootcert=" + paths.SourceCerts + "/ca/ca.crt sslcert=" + paths.SourceCerts +
			"/postgres/client.crt sslkey=" + paths.SourceCerts + "/postgres/client.key"
	}
	return conn
}

// sourceSQL runs query on a source member and returns its unaligned output.
func sourceSQL(cfg *config.Config, src config.MoveSource, host, query string) (string, error) {
	out, err := pg.RemoteQuery(sourceConnString(cfg, src, host), peerSQLEnv(cfg), query)
	return strings.TrimSpace(out), err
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
	if err := os.MkdirAll(filepath.Dir(paths.MoveSourceMajor), 0o755); err != nil {
		return err
	}
	return os.WriteFile(paths.MoveSourceMajor, []byte(major+"\n"), 0o644)
}

// dataMajorOrMoveSource is the major of the data this member runs: its own
// data's when it holds any, else, while it moves, the source's.
func dataMajorOrMoveSource(dataMajor string, found bool) string {
	if found {
		return dataMajor
	}
	b, err := os.ReadFile(paths.MoveSourceMajor)
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}

// recordMoveSourceIPs writes the source's members, or removes the list when
// ips is empty (the move is done).
func recordMoveSourceIPs(ips []string) error {
	if len(ips) == 0 {
		if err := os.Remove(paths.MoveSourceIPs); err != nil && !os.IsNotExist(err) {
			return err
		}
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(paths.MoveSourceIPs), 0o755); err != nil {
		return err
	}
	tmp := paths.MoveSourceIPs + ".next"
	if err := os.WriteFile(tmp, []byte(strings.Join(unionIPs(ips), "\n")+"\n"), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, paths.MoveSourceIPs)
}

// moveSourceIPs are the source's members restore_command asks, if any.
func moveSourceIPs() []string {
	b, err := os.ReadFile(paths.MoveSourceIPs)
	if err != nil {
		return nil
	}
	return unionIPs(strings.Fields(string(b)))
}
