package patronicfg

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/RunOnFlux/flux-pg-cluster/internal/access"
	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
	"github.com/RunOnFlux/flux-pg-cluster/internal/settings"
)

func RenderPatroniConfig(in, out string, cfg *config.Config, pgBinDir, dataDir string) error {
	data, err := os.ReadFile(in)
	if err != nil {
		return err
	}
	postgresSSL := "off"
	if cfg.TLSEnabled {
		postgresSSL = "on"
	}
	hbaLines := make([]string, 0)
	for _, rule := range access.InitialRules(cfg, dataDir) {
		hbaLines = append(hbaLines, "  - "+rule)
	}
	// With TLS on, a member's replication and superuser connections require
	// TLS and a server certificate signed by the cluster's CA, and show one.
	clientSSL := "      sslmode: prefer"
	if cfg.TLSEnabled {
		cert, key := member.MemberClientCert(cfg)
		clientSSL = "      sslmode: verify-ca\n      sslrootcert: " + paths.PeerCABundle + "\n      sslcert: " + cert + "\n      sslkey: " + key
	}
	rest := access.PatroniRESTAccess(cfg.TLSEnabled && access.RESTClientCertEnforced(), cfg.EtcdHosts)
	standby, moveMethod, err := moveBootstrap(cfg)
	if err != nil {
		return err
	}
	replacements := map[string]string{
		"__STANDBY_CLUSTER__":                 standby,
		"__MOVE_REPLICA_METHOD__":             moveMethod,
		"__PG_HBA__":                          strings.Join(hbaLines, "\n"),
		"__CLIENT_SSL__":                      clientSSL,
		"__PATRONI_SCOPE__":                   escapeYAMLSingle(cfg.PatroniScope),
		"__PATRONI_THREAD_POOL_SIZE__":        strconv.Itoa(patroniThreadPoolSize(len(config.List(cfg.EtcdHosts)))),
		"__MEMBER_NAME__":                     cfg.MemberName,
		"__MEMBER_ADDRESS__":                  cfg.MemberAddress,
		"__PATRONI_ETCD_HOSTS__":              cfg.PatroniEtcdHosts,
		"__ETCD_PROTOCOL__":                   cfg.EtcdProtocol(),
		"__HOST_POSTGRES_PORT__":              strconv.Itoa(cfg.HostPostgresPort),
		"__HOST_PATRONI_API_PORT__":           strconv.Itoa(cfg.HostPatroniAPIPort),
		"__POSTGRES_PORT__":                   strconv.Itoa(cfg.PostgresPort),
		"__PATRONI_API_PORT__":                strconv.Itoa(cfg.PatroniAPIPort),
		"__PATRONI_API_ALLOWLIST__":           rest.Allowlist,
		"__PATRONI_API_INCLUDE_MEMBERS__":     rest.IncludeMembers,
		"__PATRONI_API_VERIFY_CLIENT__":       rest.VerifyClient,
		"__PATRONI_CTL__":                     access.PatroniCtlSection(cfg),
		"__POSTGRES_DB__":                     cfg.PostgresDB,
		"__POSTGRES_SUPERUSER_PASSWORD__":     escapeYAMLSingle(cfg.PostgresSuperuserPassword),
		"__POSTGRES_REPLICATION_PASSWORD__":   escapeYAMLSingle(cfg.PostgresReplicationPassword),
		"__TLS_ENABLED__":                     postgresSSL,
		"__SYNCHRONOUS_MODE__":                fmt.Sprint(cfg.PatroniSynchronousModeValue()),
		"__SYNCHRONOUS_MODE_STRICT__":         strconv.FormatBool(cfg.PatroniSynchronousModeStrict),
		"__SYNCHRONOUS_NODE_COUNT__":          strconv.Itoa(settings.SynchronousNodeCount(cfg)),
		"__PATRONI_FAILSAFE_MODE__":           strconv.FormatBool(cfg.PatroniFailsafeMode),
		"__PATRONI_TTL__":                     strconv.Itoa(cfg.PatroniTTL),
		"__PATRONI_LOOP_WAIT__":               strconv.Itoa(cfg.PatroniLoopWait),
		"__PATRONI_RETRY_TIMEOUT__":           strconv.Itoa(cfg.PatroniRetryTimeout),
		"__PATRONI_MAXIMUM_LAG_ON_FAILOVER__": strconv.Itoa(cfg.PatroniMaximumLagOnFailover),
		"__PATRONI_PRIMARY_START_TIMEOUT__":   strconv.Itoa(cfg.PatroniPrimaryStartTimeout),
		"__PATRONI_PRIMARY_STOP_TIMEOUT__":    strconv.Itoa(cfg.PatroniPrimaryStopTimeout),
		"__PATRONI_USE_SLOTS__":               strconv.FormatBool(cfg.PatroniUseSlots),
		"__PATRONI_LOG_LEVEL__":               cfg.PatroniLogLevel,
		"__POSTGRES_BIN_DIR__":                pgBinDir,
		"__POSTGRES_DATA_DIR__":               dataDir,
		"__LOCAL_ARCHIVE_MODE__":              localArchiveMode(dataDir),
	}
	s := string(data)
	for k, v := range replacements {
		s = strings.ReplaceAll(s, k, v)
	}
	return os.WriteFile(out, []byte(s), 0o644)
}

// RenderPatroniConfig reads the legacy "__VAR__" placeholder template and
// substitutes it with cfg values. We keep the legacy template format so the
// same file can be used by the shell scripts during the transition.
// localArchiveMode turns archiving off on a member whose data is at the
// volume's root: there is no room for an archive beside it (wal-archive does
// not archive there), and with archive_mode on PostgreSQL would still rename
// each old timeline's last segment to .partial at a promotion, leaving a
// replica nothing to read it from. Elsewhere the cluster's archive_mode applies.
func localArchiveMode(dataDir string) string {
	if filepath.Clean(dataDir) == paths.PostgresMount {
		return "    archive_mode: 'off'\n"
	}
	return ""
}

// moveBootstrap renders, for a cluster that moves from another app, the
// standby_cluster that makes the member winning Patroni's initialize key copy
// the source and follow it, and the flux_move replica method that copies.
// Both are empty for a cluster that moves nothing. A member that starts without
// the source has the method alone, which a following cluster's configuration
// names for every clone.
func moveBootstrap(cfg *config.Config) (standby, method string, err error) {
	src, moving, err := cfg.MoveSource()
	if err != nil || !moving {
		return "", "", err
	}
	method = "  flux_move:\n    command: /app/flux-agent move-clone\n    keep_data: false\n"
	if len(cfg.MoveFromIPs) == 0 {
		return "", method, nil
	}
	standby = fmt.Sprintf("    standby_cluster:\n      host: %s\n      port: %d\n      application_name: flux-move-%s\n"+
		"      create_replica_methods:\n      - flux_move\n", strings.Join(cfg.MoveFromIPs, ","), src.PGPort, cfg.AppName)
	return standby, method, nil
}

// patroniThreadPoolSize is Patroni's pool for a cluster of members: three
// overlapping failsafe rounds and a leader race, each asking every other
// member, beside Patroni's own 5 (patroni.yml.tpl).
func patroniThreadPoolSize(members int) int {
	if members < 1 {
		members = 1
	}
	return 5 + 4*(members-1)
}

func escapeYAMLSingle(s string) string {
	return strings.ReplaceAll(s, "'", "''")
}
