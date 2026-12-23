package member

import (
	"fmt"
	"os"
	"os/user"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
	"github.com/RunOnFlux/flux-pg-cluster/internal/pg"
)

// runningUserHome is the home directory of the user this process runs as.
func runningUserHome() string {
	if u, err := user.Current(); err == nil && u.HomeDir != "" {
		return u.HomeDir
	}
	return os.TempDir()
}

// PeerSQL runs query on peer as the superuser over the members' TLS
// connection and returns its unaligned output.
func PeerSQL(cfg *config.Config, peer, query string) (string, error) {
	return pg.RemoteQuery(PeerConnString(cfg, peer), PeerSQLEnv(cfg), query)
}

// PeerConnString reaches peer's PostgreSQL as the superuser, over TLS when the
// cluster has it. A connection that stops answering fails within about five
// seconds (tcp_user_timeout, keepalives), as a connection attempt does
// (connect_timeout): a session kept open must not wait on a dead peer longer.
func PeerConnString(cfg *config.Config, peer string) string {
	conn := fmt.Sprintf("host=%s port=%d dbname=postgres user=postgres connect_timeout=5 "+
		"tcp_user_timeout=5000 keepalives=1 keepalives_idle=10 keepalives_interval=5 keepalives_count=2",
		peer, cfg.HostPostgresPort)
	if cfg.TLSEnabled {
		conn += " sslmode=verify-ca sslrootcert=" + paths.ClusterCerts + "/ca/ca.crt sslcert=" + paths.ClusterCerts +
			"/postgres/client.crt sslkey=" + paths.ClusterCerts + "/postgres/client.key"
	}
	return conn
}

// PeerSQLEnv is psql's environment for a peer: the password, and the running
// user's HOME, where libpq looks for a default client certificate
// (supervisord hands every program root's HOME, which another user cannot read).
func PeerSQLEnv(cfg *config.Config) []string {
	return []string{"PGPASSWORD=" + cfg.PostgresSuperuserPassword, "HOME=" + runningUserHome(),
		"PGAPPNAME=" + AgentApplicationName}
}

// AgentApplicationName is the application_name of the agent's own connections
// to a peer.
const AgentApplicationName = "flux-agent"
