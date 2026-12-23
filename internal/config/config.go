// Package config loads cluster configuration from environment variables and
// the /etc/cluster_env file written by `flux-agent init`.
package config

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
)

const ClusterEnvFile = paths.ClusterEnv

// The passwords of a spec that sets none. They are published with the image.
const (
	DefaultSuperuserPassword   = "postgres"
	DefaultReplicationPassword = "replication"
)

// Config aggregates all cluster-wide settings used by the agent subcommands.
type Config struct {
	AppName      string
	PatroniScope string
	MyName       string
	MyIP         string
	HostName     string

	PostgresDB                  string
	PostgresSuperuserPassword   string
	PostgresReplicationPassword string

	SSLEnabled          bool
	SSLPassphrase       string
	SSLCertValidityDays int

	HostPostgresPort   int
	HostProxyPort      int
	HostPatroniAPIPort int
	HostEtcdClientPort int
	HostEtcdPeerPort   int
	PostgresPort       int
	PatroniAPIPort     int
	EtcdClientPort     int
	EtcdPeerPort       int

	// EtcdAutoCompactionRetention is how much keyspace history etcd keeps, as
	// a Go duration; etcd compacts everything older.
	EtcdAutoCompactionRetention string

	// EtcdHeartbeatIntervalMS and EtcdElectionTimeoutMS are etcd's raft
	// timers, the same on every member.
	EtcdHeartbeatIntervalMS int
	EtcdElectionTimeoutMS   int

	EtcdHosts          string // comma-separated IP:port pairs (no scheme)
	PatroniEtcdHosts   string // Patroni's etcd endpoints: its own over loopback, then other members'
	EtcdVoters         string // the present members' addresses: etcd's started voters when it last had write quorum
	EtcdInitialCluster string // comma-separated name=URL pairs
	ClusterIPs         []string
	ExpectedSystemID   string
	ClusterSeedIPs     string
	RetiredClusterIPs  string

	// MoveFrom names the app this cluster moves from (README: the move to a
	// new deployment); MoveFromPorts its published PostgreSQL, Patroni API and
	// etcd client ports, "pg,api,etcd". Empty for a cluster that moves nothing.
	MoveFrom      string
	MoveFromPorts string
	// ClientAccess is who may log in to PostgreSQL, "members" or "any"; empty
	// for what the cluster was created with. ClientAddresses are the IPv4
	// addresses and networks outside the cluster that may too.
	ClientAccess    string
	ClientAddresses string
	// MoveFromIPs are the source's member addresses, read from the Flux API
	// when Patroni's configuration is rendered.
	MoveFromIPs []string

	AllowNewClusterBootstrap      bool
	AllowAnyNodeBootstrap         bool
	AutoBootstrapIfFresh          bool
	DeadClusterRecovery           bool
	AllowPGDataWipe               bool
	EtcdJoinMaxRetries            int
	EtcdJoinRetryDelaySeconds     int
	UpdateIntervalSeconds         int
	DesiredStateStabilityCycles   int
	EtcdUnavailableRecoveryCycles int
	BootstrapPeerConfirmCycles    int
	BootstrapPeerProbeInterval    int
	BootstrapPeerProbeTimeout     int

	PatroniTTL                   int
	PatroniLoopWait              int
	PatroniRetryTimeout          int
	PatroniMaxLag                int
	PatroniMasterStartTimeout    int
	PatroniMasterStopTimeout     int
	PatroniUseSlots              bool
	PatroniLogLevel              string
	PatroniSynchronousMode       string // quorum, on or off
	PatroniSynchronousModeStrict bool
	PatroniSynchronousNodeCount  int // 0: by the number of members
	PatroniFailsafeMode          bool

	// PrimaryPlacement: a primary far from the other members hands over to one
	// that is not, once that held for PrimaryPlacementHold, at most once in
	// PrimaryPlacementInterval.
	PrimaryPlacement         bool
	PrimaryPlacementHold     time.Duration
	PrimaryPlacementInterval time.Duration

	FluxAPIURL string

	// Proxy
	ProxyEnabled        bool
	ProxyListenPort     int
	ProxyHealthInterval int
}

// DefaultEtcdAutoCompactionRetention is used when ETCD_AUTO_COMPACTION_RETENTION
// is unset or is not a positive duration.
const DefaultEtcdAutoCompactionRetention = "1h"

// DefaultEtcdHeartbeatIntervalMS and DefaultEtcdElectionTimeoutMS fit members
// on home links across countries: an election timeout of at least ten round
// trips (etcd's tuning guide) for links up to 200 ms.
const (
	DefaultEtcdHeartbeatIntervalMS = 200
	DefaultEtcdElectionTimeoutMS   = 2000
)

func env(key, def string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return def
}

func envInt(key string, def int) int {
	v := env(key, "")
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return def
	}
	return n
}

func envBool(key string, def bool) bool {
	v := strings.ToLower(env(key, ""))
	if v == "" {
		return def
	}
	return v == "true" || v == "1" || v == "yes" || v == "on"
}

// FromEnv loads a Config from current environment variables, applying defaults
// matching entrypoint.sh.
func FromEnv() *Config {
	c := &Config{
		AppName:                     env("APP_NAME", "postgres-cluster"),
		PatroniScope:                env("PATRONI_SCOPE", "postgres-cluster"),
		PostgresDB:                  env("POSTGRES_DB", "postgres"),
		PostgresSuperuserPassword:   env("POSTGRES_SUPERUSER_PASSWORD", DefaultSuperuserPassword),
		PostgresReplicationPassword: env("POSTGRES_REPLICATION_PASSWORD", DefaultReplicationPassword),
		SSLEnabled:                  envBool("SSL_ENABLED", false),
		SSLPassphrase:               env("SSL_PASSPHRASE", ""),
		SSLCertValidityDays:         envInt("SSL_CERT_VALIDITY_DAYS", 3650),
		HostPostgresPort:            envInt("HOST_POSTGRES_PORT", 5432),
		HostProxyPort:               envInt("HOST_PROXY_PORT", 0),
		HostPatroniAPIPort:          envInt("HOST_PATRONI_API_PORT", 8008),
		HostEtcdClientPort:          envInt("HOST_ETCD_CLIENT_PORT", 2379),
		HostEtcdPeerPort:            envInt("HOST_ETCD_PEER_PORT", 2380),
		PostgresPort:                envInt("POSTGRES_PORT", 5432),
		PatroniAPIPort:              envInt("PATRONI_API_PORT", 8008),
		EtcdClientPort:              envInt("ETCD_CLIENT_PORT", 2379),
		EtcdPeerPort:                envInt("ETCD_PEER_PORT", 2380),
		EtcdAutoCompactionRetention: env("ETCD_AUTO_COMPACTION_RETENTION", DefaultEtcdAutoCompactionRetention),
		EtcdHeartbeatIntervalMS:     envInt("ETCD_HEARTBEAT_INTERVAL", DefaultEtcdHeartbeatIntervalMS),
		EtcdElectionTimeoutMS:       envInt("ETCD_ELECTION_TIMEOUT", DefaultEtcdElectionTimeoutMS),
		AllowNewClusterBootstrap:    envBool("ALLOW_NEW_CLUSTER_BOOTSTRAP", false),
		AllowAnyNodeBootstrap:       envBool("ALLOW_ANY_NODE_BOOTSTRAP", false),
		// Automatic creation is opt-in and requires full-deployment empty-state
		// agreement. No flag authorizes deletion of existing PostgreSQL data.
		AutoBootstrapIfFresh:          envBool("AUTO_BOOTSTRAP_IF_FRESH", false),
		DeadClusterRecovery:           envBool("DEAD_CLUSTER_RECOVERY", true),
		AllowPGDataWipe:               envBool("ALLOW_PG_DATA_WIPE", false),
		EtcdJoinMaxRetries:            envInt("ETCD_JOIN_MAX_RETRIES", 12),
		EtcdJoinRetryDelaySeconds:     envInt("ETCD_JOIN_RETRY_DELAY_SECONDS", 10),
		UpdateIntervalSeconds:         envInt("UPDATE_INTERVAL_SECONDS", 60),
		DesiredStateStabilityCycles:   envInt("DESIRED_STATE_STABILITY_CYCLES", 3),
		EtcdUnavailableRecoveryCycles: envInt("ETCD_UNAVAILABLE_RECOVERY_CYCLES", 2),
		BootstrapPeerConfirmCycles:    envInt("BOOTSTRAP_PEER_CONFIRM_CYCLES", 3),
		BootstrapPeerProbeInterval:    envInt("BOOTSTRAP_PEER_PROBE_INTERVAL_SECONDS", 10),
		BootstrapPeerProbeTimeout:     envInt("BOOTSTRAP_PEER_PROBE_TIMEOUT_SECONDS", 5),
		PatroniTTL:                    envInt("PATRONI_TTL", 30),
		PatroniLoopWait:               envInt("PATRONI_LOOP_WAIT", 5),
		PatroniRetryTimeout:           envInt("PATRONI_RETRY_TIMEOUT", 12),
		PatroniMaxLag:                 envInt("PATRONI_MAX_LAG", 33554432),
		PatroniMasterStartTimeout:     envInt("PATRONI_MASTER_START_TIMEOUT", 60),
		PatroniMasterStopTimeout:      envInt("PATRONI_MASTER_STOP_TIMEOUT", 300),
		PatroniUseSlots:               envBool("PATRONI_USE_SLOTS", true),
		PatroniLogLevel:               env("PATRONI_LOG_LEVEL", "INFO"),
		PatroniSynchronousMode:        SynchronousMode(os.Getenv("PATRONI_SYNCHRONOUS_MODE")),
		PatroniSynchronousModeStrict:  envBool("PATRONI_SYNCHRONOUS_MODE_STRICT", false),
		PatroniSynchronousNodeCount:   envInt("PATRONI_SYNCHRONOUS_NODE_COUNT", 0),
		PatroniFailsafeMode:           envBool("PATRONI_FAILSAFE_MODE", true),
		PrimaryPlacement:              env("PRIMARY_PLACEMENT", "auto") != "off",
		PrimaryPlacementHold:          time.Duration(max(envInt("PRIMARY_PLACEMENT_HOLD_SECONDS", 3600), 1)) * time.Second,
		PrimaryPlacementInterval:      time.Duration(max(envInt("PRIMARY_PLACEMENT_INTERVAL_SECONDS", 86400), 1)) * time.Second,
		FluxAPIURL:                    env("FLUX_API_URL", "https://api.runonflux.io"),
		ExpectedSystemID:              env("EXPECTED_POSTGRES_SYSTEM_ID", ""),
		MoveFrom:                      env("MOVE_FROM", ""),
		MoveFromPorts:                 env("MOVE_FROM_PORTS", ""),
		ClientAccess:                  env("CLIENT_ACCESS", ""),
		ClientAddresses:               env("CLIENT_ADDRESSES", ""),
		ClusterSeedIPs:                env("CLUSTER_SEED_IPS", ""),
		RetiredClusterIPs:             env("RETIRED_CLUSTER_IPS", ""),
		ProxyEnabled:                  envBool("PROXY_ENABLED", true),
		ProxyListenPort:               envInt("PROXY_LISTEN_PORT", 5433),
		ProxyHealthInterval:           envInt("PROXY_HEALTH_INTERVAL_SECONDS", 3),
	}
	if c.HostProxyPort <= 0 {
		// Flux deployments conventionally map 5432/5433 to consecutive host
		// ports (for example 15432/15433). HOST_PROXY_PORT remains explicitly
		// configurable for deployments with a different mapping.
		c.HostProxyPort = c.HostPostgresPort + (c.ProxyListenPort - c.PostgresPort)
	}
	return c
}

// LoadClusterEnv reads /etc/cluster_env (KEY=VALUE per line) and applies the
// values to the given Config, overriding env-derived defaults. This file is
// written by `flux-agent init` so subsequent subcommands inherit consistent
// values even across container restarts.
func LoadClusterEnv(c *Config) error {
	values, err := ClusterEnvValues()
	for _, kv := range values {
		c.applyKV(kv[0], kv[1])
	}
	return err
}

// ClusterEnvValues are the settings in the cluster environment file, each a
// name and its value, in the file's order.
func ClusterEnvValues() ([][2]string, error) {
	f, err := os.Open(ClusterEnvFile)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var values [][2]string
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, val, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		values = append(values, [2]string{key, decodeShellValue(val)})
	}
	return values, scanner.Err()
}

func shellQuoteValue(val string) string {
	return "'" + strings.ReplaceAll(val, "'", "'\"'\"'") + "'"
}

// decodeShellValue reverses shellQuoteValue for Go consumers of cluster_env.
// Unquoted values remain supported for files written by older releases.
func decodeShellValue(val string) string {
	if len(val) >= 2 && val[0] == '\'' && val[len(val)-1] == '\'' {
		return strings.ReplaceAll(val[1:len(val)-1], "'\"'\"'", "'")
	}
	return val
}

func (c *Config) applyKV(key, val string) {
	switch key {
	case "EXPECTED_POSTGRES_SYSTEM_ID":
		c.ExpectedSystemID = val
	case "MOVE_FROM":
		c.MoveFrom = val
	case "MOVE_FROM_PORTS":
		c.MoveFromPorts = val
	case "CLIENT_ACCESS":
		c.ClientAccess = val
	case "CLIENT_ADDRESSES":
		c.ClientAddresses = val
	case "CLUSTER_SEED_IPS":
		c.ClusterSeedIPs = val
	case "RETIRED_CLUSTER_IPS":
		c.RetiredClusterIPs = val
	case "MY_NAME":
		c.MyName = val
	case "MY_IP":
		c.MyIP = val
	case "APP_NAME":
		c.AppName = val
	case "PATRONI_SCOPE":
		c.PatroniScope = val
	case "ETCD_HOSTS":
		c.EtcdHosts = val
	case "PATRONI_ETCD_HOSTS":
		c.PatroniEtcdHosts = val
	case "ETCD_VOTERS":
		c.EtcdVoters = val
	case "ETCD_INITIAL_CLUSTER":
		c.EtcdInitialCluster = val
	case "SSL_ENABLED":
		c.SSLEnabled = strings.EqualFold(val, "true")
	case "POSTGRES_SUPERUSER_PASSWORD":
		c.PostgresSuperuserPassword = val
	case "POSTGRES_REPLICATION_PASSWORD":
		c.PostgresReplicationPassword = val
	case "HOST_POSTGRES_PORT":
		c.HostPostgresPort, _ = strconv.Atoi(val)
	case "HOST_PROXY_PORT":
		c.HostProxyPort, _ = strconv.Atoi(val)
	case "HOST_PATRONI_API_PORT":
		c.HostPatroniAPIPort, _ = strconv.Atoi(val)
	case "HOST_ETCD_CLIENT_PORT":
		c.HostEtcdClientPort, _ = strconv.Atoi(val)
	case "HOST_ETCD_PEER_PORT":
		c.HostEtcdPeerPort, _ = strconv.Atoi(val)
	case "POSTGRES_PORT":
		c.PostgresPort, _ = strconv.Atoi(val)
	case "PATRONI_API_PORT":
		c.PatroniAPIPort, _ = strconv.Atoi(val)
	case "ETCD_CLIENT_PORT":
		c.EtcdClientPort, _ = strconv.Atoi(val)
	case "ETCD_PEER_PORT":
		c.EtcdPeerPort, _ = strconv.Atoi(val)
	case "ALLOW_NEW_CLUSTER_BOOTSTRAP":
		c.AllowNewClusterBootstrap = strings.EqualFold(val, "true")
	case "ALLOW_ANY_NODE_BOOTSTRAP":
		c.AllowAnyNodeBootstrap = strings.EqualFold(val, "true")
	case "AUTO_BOOTSTRAP_IF_FRESH":
		c.AutoBootstrapIfFresh = strings.EqualFold(val, "true")
	case "DEAD_CLUSTER_RECOVERY":
		c.DeadClusterRecovery = strings.EqualFold(val, "true")
	case "ALLOW_PG_DATA_WIPE":
		c.AllowPGDataWipe = strings.EqualFold(val, "true")
	case "ETCD_JOIN_MAX_RETRIES":
		c.EtcdJoinMaxRetries, _ = strconv.Atoi(val)
	case "ETCD_JOIN_RETRY_DELAY_SECONDS":
		c.EtcdJoinRetryDelaySeconds, _ = strconv.Atoi(val)
	case "UPDATE_INTERVAL_SECONDS":
		c.UpdateIntervalSeconds, _ = strconv.Atoi(val)
	case "DESIRED_STATE_STABILITY_CYCLES":
		c.DesiredStateStabilityCycles, _ = strconv.Atoi(val)
	case "ETCD_UNAVAILABLE_RECOVERY_CYCLES":
		c.EtcdUnavailableRecoveryCycles, _ = strconv.Atoi(val)
	case "BOOTSTRAP_PEER_CONFIRM_CYCLES":
		c.BootstrapPeerConfirmCycles, _ = strconv.Atoi(val)
	case "BOOTSTRAP_PEER_PROBE_INTERVAL_SECONDS":
		c.BootstrapPeerProbeInterval, _ = strconv.Atoi(val)
	case "BOOTSTRAP_PEER_PROBE_TIMEOUT_SECONDS":
		c.BootstrapPeerProbeTimeout, _ = strconv.Atoi(val)
	case "PATRONI_TTL":
		c.PatroniTTL, _ = strconv.Atoi(val)
	case "PATRONI_LOOP_WAIT":
		c.PatroniLoopWait, _ = strconv.Atoi(val)
	case "PATRONI_RETRY_TIMEOUT":
		c.PatroniRetryTimeout, _ = strconv.Atoi(val)
	case "PATRONI_MAX_LAG":
		c.PatroniMaxLag, _ = strconv.Atoi(val)
	case "PATRONI_MASTER_START_TIMEOUT":
		c.PatroniMasterStartTimeout, _ = strconv.Atoi(val)
	case "PATRONI_MASTER_STOP_TIMEOUT":
		c.PatroniMasterStopTimeout, _ = strconv.Atoi(val)
	case "PATRONI_USE_SLOTS":
		c.PatroniUseSlots = strings.EqualFold(val, "true")
	case "PATRONI_LOG_LEVEL":
		c.PatroniLogLevel = val
	case "PATRONI_SYNCHRONOUS_MODE":
		c.PatroniSynchronousMode = SynchronousMode(val)
	case "PATRONI_SYNCHRONOUS_MODE_STRICT":
		c.PatroniSynchronousModeStrict = strings.EqualFold(val, "true")
	case "PATRONI_SYNCHRONOUS_NODE_COUNT":
		c.PatroniSynchronousNodeCount, _ = strconv.Atoi(val)
	case "PATRONI_FAILSAFE_MODE":
		c.PatroniFailsafeMode = strings.EqualFold(val, "true")
	case "SSL_CERT_VALIDITY_DAYS":
		c.SSLCertValidityDays, _ = strconv.Atoi(val)
	}
}

// WriteClusterEnv persists the relevant fields to /etc/cluster_env so subsequent
// subcommands and the legacy shell scripts can read them.
func (c *Config) WriteClusterEnv() error {
	lines := []string{
		"EXPECTED_POSTGRES_SYSTEM_ID=" + shellQuoteValue(c.ExpectedSystemID),
		"MOVE_FROM=" + shellQuoteValue(c.MoveFrom),
		"MOVE_FROM_PORTS=" + shellQuoteValue(c.MoveFromPorts),
		"CLIENT_ACCESS=" + shellQuoteValue(c.ClientAccess),
		"CLIENT_ADDRESSES=" + shellQuoteValue(c.ClientAddresses),
		"CLUSTER_SEED_IPS=" + shellQuoteValue(c.ClusterSeedIPs),
		"RETIRED_CLUSTER_IPS=" + shellQuoteValue(c.RetiredClusterIPs),
		"MY_NAME=" + c.MyName,
		"MY_IP=" + c.MyIP,
		"ETCD_HOSTS=" + c.EtcdHosts,
		"PATRONI_ETCD_HOSTS=" + c.PatroniEtcdHosts,
		"ETCD_VOTERS=" + c.EtcdVoters,
		"ETCD_INITIAL_CLUSTER=" + c.EtcdInitialCluster,
		fmt.Sprintf("HOST_POSTGRES_PORT=%d", c.HostPostgresPort),
		fmt.Sprintf("HOST_PROXY_PORT=%d", c.HostProxyPort),
		fmt.Sprintf("HOST_PATRONI_API_PORT=%d", c.HostPatroniAPIPort),
		fmt.Sprintf("HOST_ETCD_CLIENT_PORT=%d", c.HostEtcdClientPort),
		fmt.Sprintf("HOST_ETCD_PEER_PORT=%d", c.HostEtcdPeerPort),
		fmt.Sprintf("POSTGRES_PORT=%d", c.PostgresPort),
		fmt.Sprintf("PATRONI_API_PORT=%d", c.PatroniAPIPort),
		fmt.Sprintf("ETCD_CLIENT_PORT=%d", c.EtcdClientPort),
		fmt.Sprintf("ETCD_PEER_PORT=%d", c.EtcdPeerPort),
		"POSTGRES_SUPERUSER_PASSWORD=" + shellQuoteValue(c.PostgresSuperuserPassword),
		"POSTGRES_REPLICATION_PASSWORD=" + shellQuoteValue(c.PostgresReplicationPassword),
		fmt.Sprintf("PATRONI_SYNCHRONOUS_MODE=%s", c.PatroniSynchronousMode),
		fmt.Sprintf("PATRONI_SYNCHRONOUS_MODE_STRICT=%s", strconv.FormatBool(c.PatroniSynchronousModeStrict)),
		fmt.Sprintf("PATRONI_SYNCHRONOUS_NODE_COUNT=%d", c.PatroniSynchronousNodeCount),
		"APP_NAME=" + c.AppName,
		"PATRONI_SCOPE=" + c.PatroniScope,
		fmt.Sprintf("SSL_ENABLED=%s", strconv.FormatBool(c.SSLEnabled)),
		fmt.Sprintf("SSL_CERT_VALIDITY_DAYS=%d", c.SSLCertValidityDays),
		fmt.Sprintf("ALLOW_NEW_CLUSTER_BOOTSTRAP=%s", strconv.FormatBool(c.AllowNewClusterBootstrap)),
		fmt.Sprintf("ALLOW_ANY_NODE_BOOTSTRAP=%s", strconv.FormatBool(c.AllowAnyNodeBootstrap)),
		fmt.Sprintf("AUTO_BOOTSTRAP_IF_FRESH=%s", strconv.FormatBool(c.AutoBootstrapIfFresh)),
		fmt.Sprintf("DEAD_CLUSTER_RECOVERY=%s", strconv.FormatBool(c.DeadClusterRecovery)),
		fmt.Sprintf("ALLOW_PG_DATA_WIPE=%s", strconv.FormatBool(c.AllowPGDataWipe)),
		fmt.Sprintf("ETCD_JOIN_MAX_RETRIES=%d", c.EtcdJoinMaxRetries),
		fmt.Sprintf("ETCD_JOIN_RETRY_DELAY_SECONDS=%d", c.EtcdJoinRetryDelaySeconds),
		fmt.Sprintf("UPDATE_INTERVAL_SECONDS=%d", c.UpdateIntervalSeconds),
		fmt.Sprintf("DESIRED_STATE_STABILITY_CYCLES=%d", c.DesiredStateStabilityCycles),
		fmt.Sprintf("ETCD_UNAVAILABLE_RECOVERY_CYCLES=%d", c.EtcdUnavailableRecoveryCycles),
		fmt.Sprintf("BOOTSTRAP_PEER_CONFIRM_CYCLES=%d", c.BootstrapPeerConfirmCycles),
		fmt.Sprintf("BOOTSTRAP_PEER_PROBE_INTERVAL_SECONDS=%d", c.BootstrapPeerProbeInterval),
		fmt.Sprintf("BOOTSTRAP_PEER_PROBE_TIMEOUT_SECONDS=%d", c.BootstrapPeerProbeTimeout),
		fmt.Sprintf("PATRONI_TTL=%d", c.PatroniTTL),
		fmt.Sprintf("PATRONI_LOOP_WAIT=%d", c.PatroniLoopWait),
		fmt.Sprintf("PATRONI_RETRY_TIMEOUT=%d", c.PatroniRetryTimeout),
		fmt.Sprintf("PATRONI_MAX_LAG=%d", c.PatroniMaxLag),
		fmt.Sprintf("PATRONI_MASTER_START_TIMEOUT=%d", c.PatroniMasterStartTimeout),
		fmt.Sprintf("PATRONI_MASTER_STOP_TIMEOUT=%d", c.PatroniMasterStopTimeout),
		fmt.Sprintf("PATRONI_USE_SLOTS=%s", strconv.FormatBool(c.PatroniUseSlots)),
		"PATRONI_LOG_LEVEL=" + c.PatroniLogLevel,
		fmt.Sprintf("PATRONI_FAILSAFE_MODE=%s", strconv.FormatBool(c.PatroniFailsafeMode)),
	}
	return os.WriteFile(ClusterEnvFile, []byte(strings.Join(lines, "\n")+"\n"), 0o644)
}

// EtcdProtocol returns "https" if SSL is enabled, otherwise "http".
func (c *Config) EtcdProtocol() string {
	if c.SSLEnabled {
		return "https"
	}
	return "http"
}

// SynchronousMode reads PATRONI_SYNCHRONOUS_MODE as Patroni's synchronous_mode:
// quorum (the default: a commit waits for any one replica, and whichever
// replica is furthest ahead may take over), on (a commit waits for the
// synchronous standby, which alone may take over), or off (asynchronous).
func SynchronousMode(val string) string {
	switch strings.ToLower(strings.TrimSpace(val)) {
	case "on", "true", "1", "yes":
		return "on"
	case "off", "false", "0", "no":
		return "off"
	}
	return "quorum"
}

// PatroniSynchronousModeValue is synchronous_mode as Patroni takes it in its
// configuration: a boolean, or the string quorum.
func (c *Config) PatroniSynchronousModeValue() interface{} {
	switch c.PatroniSynchronousMode {
	case "on":
		return true
	case "off":
		return false
	}
	return "quorum"
}

// MoveSource is the app a cluster moves from and its published ports.
type MoveSource struct {
	App      string
	PGPort   int
	APIPort  int
	EtcdPort int
}

// MoveSource returns the source of a move, ok false when the cluster moves
// nothing; an error when MOVE_FROM is set and the source cannot be reached as
// given.
func (c *Config) MoveSource() (src MoveSource, ok bool, err error) {
	if strings.TrimSpace(c.MoveFrom) == "" {
		return MoveSource{}, false, nil
	}
	src.App = strings.TrimSpace(c.MoveFrom)
	if strings.EqualFold(src.App, c.AppName) {
		return MoveSource{}, false, fmt.Errorf("MOVE_FROM names this app, %s", c.AppName)
	}
	parts := strings.Split(c.MoveFromPorts, ",")
	if len(parts) != 3 {
		return MoveSource{}, false, fmt.Errorf("MOVE_FROM_PORTS must be <pg>,<patroni api>,<etcd client>, not %q", c.MoveFromPorts)
	}
	ports := make([]int, 3)
	for i, part := range parts {
		port, convErr := strconv.Atoi(strings.TrimSpace(part))
		if convErr != nil || port < 1 || port > 65535 {
			return MoveSource{}, false, fmt.Errorf("MOVE_FROM_PORTS holds %q, not a port", part)
		}
		ports[i] = port
	}
	src.PGPort, src.APIPort, src.EtcdPort = ports[0], ports[1], ports[2]
	return src, true, nil
}

// List splits a setting that lists values between commas. Empty entries are
// left out; nothing is trimmed.
func List(setting string) []string {
	var out []string
	for _, entry := range strings.Split(setting, ",") {
		if entry != "" {
			out = append(out, entry)
		}
	}
	return out
}
