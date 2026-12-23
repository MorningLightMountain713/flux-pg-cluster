package member

import (
	"fmt"
	"os"
	"path/filepath"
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

// SourceSQL runs query on a source member and returns its unaligned output.
func SourceSQL(cfg *config.Config, src config.MoveSource, host, query string) (string, error) {
	out, err := pg.RemoteQuery(sourceConnString(cfg, src, host), PeerSQLEnv(cfg), query)
	return strings.TrimSpace(out), err
}

// RecordMoveSourceIPs writes the source's members, or removes the list when
// ips is empty (the move is done).
func RecordMoveSourceIPs(ips []string) error {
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
	if err := os.WriteFile(tmp, []byte(strings.Join(UnionIPs(ips), "\n")+"\n"), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, paths.MoveSourceIPs)
}

// MoveSourceIPs are the source's members restore_command asks, if any.
func MoveSourceIPs() []string {
	b, err := os.ReadFile(paths.MoveSourceIPs)
	if err != nil {
		return nil
	}
	return UnionIPs(strings.Fields(string(b)))
}
