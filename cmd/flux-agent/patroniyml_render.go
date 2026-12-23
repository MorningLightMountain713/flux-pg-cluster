package main

import (
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
)

func renderPatroniConfig(in, out string, cfg *config.Config, pgBinDir, dataDir string) error {
	data, err := os.ReadFile(in)
	if err != nil {
		return err
	}
	postgresSSL := "off"
	if cfg.SSLEnabled {
		postgresSSL = "on"
	}
	hbaLines := make([]string, 0)
	for _, rule := range initialRules(cfg, dataDir) {
		hbaLines = append(hbaLines, "  - "+rule)
	}
	// With TLS on, a member's replication and superuser connections require
	// TLS and a server certificate signed by the cluster's CA, and show one.
	clientSSL := "      sslmode: prefer"
	if cfg.SSLEnabled {
		cert, key := memberClientCert(cfg)
		clientSSL = "      sslmode: verify-ca\n      sslrootcert: " + paths.PeerCABundle + "\n      sslcert: " + cert + "\n      sslkey: " + key
	}
	access := patroniRESTAccess(cfg.SSLEnabled && restClientCertEnforced(), cfg.EtcdHosts)
	standby, moveMethod, err := moveBootstrap(cfg)
	if err != nil {
		return err
	}
	replacements := map[string]string{
		"__STANDBY_CLUSTER__":               standby,
		"__MOVE_REPLICA_METHOD__":           moveMethod,
		"__PG_HBA__":                        strings.Join(hbaLines, "\n"),
		"__CLIENT_SSL__":                    clientSSL,
		"__PATRONI_SCOPE__":                 escapeYAMLSingle(cfg.PatroniScope),
		"__PATRONI_THREAD_POOL_SIZE__":      strconv.Itoa(patroniThreadPoolSize(len(config.List(cfg.EtcdHosts)))),
		"__MY_NAME__":                       cfg.MyName,
		"__MY_IP__":                         cfg.MyIP,
		"__PATRONI_ETCD_HOSTS__":            cfg.PatroniEtcdHosts,
		"__ETCD_PROTOCOL__":                 cfg.EtcdProtocol(),
		"__HOST_POSTGRES_PORT__":            strconv.Itoa(cfg.HostPostgresPort),
		"__HOST_PATRONI_API_PORT__":         strconv.Itoa(cfg.HostPatroniAPIPort),
		"__POSTGRES_PORT__":                 strconv.Itoa(cfg.PostgresPort),
		"__PATRONI_API_PORT__":              strconv.Itoa(cfg.PatroniAPIPort),
		"__PATRONI_API_ALLOWLIST__":         access.Allowlist,
		"__PATRONI_API_INCLUDE_MEMBERS__":   access.IncludeMembers,
		"__PATRONI_API_VERIFY_CLIENT__":     access.VerifyClient,
		"__PATRONI_CTL__":                   patroniCtlSection(cfg),
		"__POSTGRES_DB__":                   cfg.PostgresDB,
		"__POSTGRES_SUPERUSER_PASSWORD__":   escapeYAMLSingle(cfg.PostgresSuperuserPassword),
		"__POSTGRES_REPLICATION_PASSWORD__": escapeYAMLSingle(cfg.PostgresReplicationPassword),
		"__SSL_ENABLED__":                   postgresSSL,
		"__SYNCHRONOUS_MODE__":              fmt.Sprint(cfg.PatroniSynchronousModeValue()),
		"__SYNCHRONOUS_MODE_STRICT__":       strconv.FormatBool(cfg.PatroniSynchronousModeStrict),
		"__SYNCHRONOUS_NODE_COUNT__":        strconv.Itoa(synchronousNodeCount(cfg)),
		"__PATRONI_FAILSAFE_MODE__":         strconv.FormatBool(cfg.PatroniFailsafeMode),
		"__PATRONI_TTL__":                   strconv.Itoa(cfg.PatroniTTL),
		"__PATRONI_LOOP_WAIT__":             strconv.Itoa(cfg.PatroniLoopWait),
		"__PATRONI_RETRY_TIMEOUT__":         strconv.Itoa(cfg.PatroniRetryTimeout),
		"__PATRONI_MAX_LAG__":               strconv.Itoa(cfg.PatroniMaxLag),
		"__PATRONI_MASTER_START_TIMEOUT__":  strconv.Itoa(cfg.PatroniMasterStartTimeout),
		"__PATRONI_MASTER_STOP_TIMEOUT__":   strconv.Itoa(cfg.PatroniMasterStopTimeout),
		"__PATRONI_USE_SLOTS__":             strconv.FormatBool(cfg.PatroniUseSlots),
		"__PATRONI_LOG_LEVEL__":             cfg.PatroniLogLevel,
		"__POSTGRES_BIN_DIR__":              pgBinDir,
		"__POSTGRES_DATA_DIR__":             dataDir,
		"__LOCAL_ARCHIVE_MODE__":            localArchiveMode(dataDir),
	}
	s := string(data)
	for k, v := range replacements {
		s = strings.ReplaceAll(s, k, v)
	}
	return os.WriteFile(out, []byte(s), 0o644)
}
