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
	AppName       string
	PatroniScope  string
	MemberName    string
	MemberAddress string
	HostName      string

	PostgresDB                  string
	PostgresSuperuserPassword   string
	PostgresReplicationPassword string

	TLSEnabled          bool
	TLSCASecret         string
	TLSCertValidityDays int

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

	EtcdHosts                   string // comma-separated IP:port pairs (no scheme)
	PatroniEtcdHosts            string // Patroni's etcd endpoints: its own over loopback, then other members'
	EtcdVoters                  string // the present members' addresses: etcd's started voters when it last had write quorum
	EtcdInitialCluster          string // comma-separated name=URL pairs
	ClusterIPs                  []string
	ExpectedSystemID            string
	KnownMemberAddresses        string
	FencedFormerMemberAddresses string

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
	// when Patroni's configuration is rendered; none when it lists none.
	MoveFromIPs []string
	// MoveSourceSystemID is the source's PostgreSQL identity as a member that
	// may have to copy it read it at its start. It is not this cluster's
	// identity: that one exists once the copy is placed.
	MoveSourceSystemID string

	CreateClusterWhenEmpty              bool
	RebuildEtcdAroundKeptData           bool
	EtcdJoinMaxRetries                  int
	EtcdJoinRetryDelaySeconds           int
	ReconcileIntervalSeconds            int
	MemberListStableCycles              int
	EtcdUnreachableCyclesBeforeRecovery int
	PeerConfirmationCycles              int
	PeerProbeInterval                   int
	PeerProbeTimeout                    int

	PatroniTTL                   int
	PatroniLoopWait              int
	PatroniRetryTimeout          int
	PatroniMaximumLagOnFailover  int
	PatroniPrimaryStartTimeout   int
	PatroniPrimaryStopTimeout    int
	PatroniUseSlots              bool
	PatroniLogLevel              string
	PatroniSynchronousMode       string // quorum, on or off
	PatroniSynchronousModeStrict bool
	PatroniSynchronousNodeCount  int // 0: by the number of members
	PatroniFailsafeMode          bool

	// PrimaryPlacement: a primary far from the other members hands over to one
	// that is not, once that held for PrimaryPlacementHold, at most once in
	// PrimaryPlacementInterval.
	PrimaryPlacement                 bool
	PrimaryPlacementWorseFor         time.Duration
	PrimaryPlacementBetweenHandovers time.Duration

	FluxAPIURL string

	// Proxy
	ProxyEnabled               bool
	ProxyListenPort            int
	ProxyPrimaryLookupInterval int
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
	if v := value(key); v != "" {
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
	v := env(key, "")
	if v == "" {
		return def
	}
	return isTrue(v)
}

// isTrue says whether a switch's value turns it on.
func isTrue(v string) bool {
	v = strings.ToLower(v)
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
		TLSEnabled:                  envBool("TLS_ENABLED", false),
		TLSCASecret:                 env("TLS_CA_SECRET", ""),
		TLSCertValidityDays:         envInt("TLS_CERT_VALIDITY_DAYS", 3650),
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
		// Automatic creation is opt-in and requires full-deployment empty-state
		// agreement. No flag authorizes deletion of existing PostgreSQL data.
		CreateClusterWhenEmpty:              createClusterWhenEmpty(),
		RebuildEtcdAroundKeptData:           envBool("REBUILD_ETCD_AROUND_KEPT_DATA", true),
		EtcdJoinMaxRetries:                  envInt("ETCD_JOIN_MAX_RETRIES", 12),
		EtcdJoinRetryDelaySeconds:           envInt("ETCD_JOIN_RETRY_DELAY_SECONDS", 10),
		ReconcileIntervalSeconds:            envInt("RECONCILE_INTERVAL_SECONDS", 60),
		MemberListStableCycles:              envInt("MEMBER_LIST_STABLE_CYCLES", 3),
		EtcdUnreachableCyclesBeforeRecovery: envInt("ETCD_UNREACHABLE_CYCLES_BEFORE_RECOVERY", 2),
		PeerConfirmationCycles:              envInt("PEER_CONFIRMATION_CYCLES", 3),
		PeerProbeInterval:                   envInt("PEER_PROBE_INTERVAL_SECONDS", 10),
		PeerProbeTimeout:                    envInt("PEER_PROBE_TIMEOUT_SECONDS", 5),
		PatroniTTL:                          envInt("PATRONI_TTL", 30),
		PatroniLoopWait:                     envInt("PATRONI_LOOP_WAIT", 5),
		PatroniRetryTimeout:                 envInt("PATRONI_RETRY_TIMEOUT", 12),
		PatroniMaximumLagOnFailover:         envInt("PATRONI_MAXIMUM_LAG_ON_FAILOVER", 33554432),
		PatroniPrimaryStartTimeout:          envInt("PATRONI_PRIMARY_START_TIMEOUT", 60),
		PatroniPrimaryStopTimeout:           envInt("PATRONI_PRIMARY_STOP_TIMEOUT", 300),
		PatroniUseSlots:                     envBool("PATRONI_USE_SLOTS", true),
		PatroniLogLevel:                     env("PATRONI_LOG_LEVEL", "INFO"),
		PatroniSynchronousMode:              SynchronousMode(value("PATRONI_SYNCHRONOUS_MODE")),
		PatroniSynchronousModeStrict:        envBool("PATRONI_SYNCHRONOUS_MODE_STRICT", false),
		PatroniSynchronousNodeCount:         envInt("PATRONI_SYNCHRONOUS_NODE_COUNT", 0),
		PatroniFailsafeMode:                 envBool("PATRONI_FAILSAFE_MODE", true),
		PrimaryPlacement:                    env("PRIMARY_PLACEMENT", "auto") != "off",
		PrimaryPlacementWorseFor:            time.Duration(max(envInt("PRIMARY_PLACEMENT_WORSE_FOR_SECONDS", 3600), 1)) * time.Second,
		PrimaryPlacementBetweenHandovers:    time.Duration(max(envInt("PRIMARY_PLACEMENT_SECONDS_BETWEEN_HANDOVERS", 86400), 1)) * time.Second,
		FluxAPIURL:                          env("FLUX_API_URL", "https://api.runonflux.io"),
		ExpectedSystemID:                    env("EXPECTED_POSTGRES_SYSTEM_ID", ""),
		MoveFrom:                            env("MOVE_FROM", ""),
		MoveFromPorts:                       env("MOVE_FROM_PORTS", ""),
		ClientAccess:                        env("CLIENT_ACCESS", ""),
		ClientAddresses:                     env("CLIENT_ADDRESSES", ""),
		KnownMemberAddresses:                env("KNOWN_MEMBER_ADDRESSES", ""),
		FencedFormerMemberAddresses:         env("FENCED_FORMER_MEMBER_ADDRESSES", ""),
		ProxyEnabled:                        envBool("PROXY_ENABLED", true),
		ProxyListenPort:                     envInt("PROXY_LISTEN_PORT", 5433),
		ProxyPrimaryLookupInterval:          envInt("PROXY_PRIMARY_LOOKUP_INTERVAL_SECONDS", 3),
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
	case "MOVE_SOURCE_SYSTEM_ID":
		c.MoveSourceSystemID = val
	case "CLIENT_ACCESS":
		c.ClientAccess = val
	case "CLIENT_ADDRESSES":
		c.ClientAddresses = val
	case "KNOWN_MEMBER_ADDRESSES":
		c.KnownMemberAddresses = val
	case "FENCED_FORMER_MEMBER_ADDRESSES":
		c.FencedFormerMemberAddresses = val
	case "MEMBER_NAME":
		c.MemberName = val
	case "MEMBER_ADDRESS":
		c.MemberAddress = val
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
	case "TLS_ENABLED":
		c.TLSEnabled = strings.EqualFold(val, "true")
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
	case "CREATE_CLUSTER_WHEN_EMPTY":
		c.CreateClusterWhenEmpty = strings.EqualFold(val, "true")
	case "REBUILD_ETCD_AROUND_KEPT_DATA":
		c.RebuildEtcdAroundKeptData = strings.EqualFold(val, "true")
	case "ETCD_JOIN_MAX_RETRIES":
		c.EtcdJoinMaxRetries, _ = strconv.Atoi(val)
	case "ETCD_JOIN_RETRY_DELAY_SECONDS":
		c.EtcdJoinRetryDelaySeconds, _ = strconv.Atoi(val)
	case "RECONCILE_INTERVAL_SECONDS":
		c.ReconcileIntervalSeconds, _ = strconv.Atoi(val)
	case "MEMBER_LIST_STABLE_CYCLES":
		c.MemberListStableCycles, _ = strconv.Atoi(val)
	case "ETCD_UNREACHABLE_CYCLES_BEFORE_RECOVERY":
		c.EtcdUnreachableCyclesBeforeRecovery, _ = strconv.Atoi(val)
	case "PEER_CONFIRMATION_CYCLES":
		c.PeerConfirmationCycles, _ = strconv.Atoi(val)
	case "PEER_PROBE_INTERVAL_SECONDS":
		c.PeerProbeInterval, _ = strconv.Atoi(val)
	case "PEER_PROBE_TIMEOUT_SECONDS":
		c.PeerProbeTimeout, _ = strconv.Atoi(val)
	case "PATRONI_TTL":
		c.PatroniTTL, _ = strconv.Atoi(val)
	case "PATRONI_LOOP_WAIT":
		c.PatroniLoopWait, _ = strconv.Atoi(val)
	case "PATRONI_RETRY_TIMEOUT":
		c.PatroniRetryTimeout, _ = strconv.Atoi(val)
	case "PATRONI_MAXIMUM_LAG_ON_FAILOVER":
		c.PatroniMaximumLagOnFailover, _ = strconv.Atoi(val)
	case "PATRONI_PRIMARY_START_TIMEOUT":
		c.PatroniPrimaryStartTimeout, _ = strconv.Atoi(val)
	case "PATRONI_PRIMARY_STOP_TIMEOUT":
		c.PatroniPrimaryStopTimeout, _ = strconv.Atoi(val)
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
	case "TLS_CERT_VALIDITY_DAYS":
		c.TLSCertValidityDays, _ = strconv.Atoi(val)
	}
}

// WriteClusterEnv persists the relevant fields to /etc/cluster_env so subsequent
// subcommands and the legacy shell scripts can read them.
func (c *Config) WriteClusterEnv() error {
	lines := []string{
		"EXPECTED_POSTGRES_SYSTEM_ID=" + shellQuoteValue(c.ExpectedSystemID),
		"MOVE_FROM=" + shellQuoteValue(c.MoveFrom),
		"MOVE_FROM_PORTS=" + shellQuoteValue(c.MoveFromPorts),
		"MOVE_SOURCE_SYSTEM_ID=" + shellQuoteValue(c.MoveSourceSystemID),
		"CLIENT_ACCESS=" + shellQuoteValue(c.ClientAccess),
		"CLIENT_ADDRESSES=" + shellQuoteValue(c.ClientAddresses),
		"KNOWN_MEMBER_ADDRESSES=" + shellQuoteValue(c.KnownMemberAddresses),
		"FENCED_FORMER_MEMBER_ADDRESSES=" + shellQuoteValue(c.FencedFormerMemberAddresses),
		"MEMBER_NAME=" + c.MemberName,
		"MEMBER_ADDRESS=" + c.MemberAddress,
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
		fmt.Sprintf("TLS_ENABLED=%s", strconv.FormatBool(c.TLSEnabled)),
		fmt.Sprintf("TLS_CERT_VALIDITY_DAYS=%d", c.TLSCertValidityDays),
		fmt.Sprintf("CREATE_CLUSTER_WHEN_EMPTY=%s", strconv.FormatBool(c.CreateClusterWhenEmpty)),
		fmt.Sprintf("REBUILD_ETCD_AROUND_KEPT_DATA=%s", strconv.FormatBool(c.RebuildEtcdAroundKeptData)),
		fmt.Sprintf("ETCD_JOIN_MAX_RETRIES=%d", c.EtcdJoinMaxRetries),
		fmt.Sprintf("ETCD_JOIN_RETRY_DELAY_SECONDS=%d", c.EtcdJoinRetryDelaySeconds),
		fmt.Sprintf("RECONCILE_INTERVAL_SECONDS=%d", c.ReconcileIntervalSeconds),
		fmt.Sprintf("MEMBER_LIST_STABLE_CYCLES=%d", c.MemberListStableCycles),
		fmt.Sprintf("ETCD_UNREACHABLE_CYCLES_BEFORE_RECOVERY=%d", c.EtcdUnreachableCyclesBeforeRecovery),
		fmt.Sprintf("PEER_CONFIRMATION_CYCLES=%d", c.PeerConfirmationCycles),
		fmt.Sprintf("PEER_PROBE_INTERVAL_SECONDS=%d", c.PeerProbeInterval),
		fmt.Sprintf("PEER_PROBE_TIMEOUT_SECONDS=%d", c.PeerProbeTimeout),
		fmt.Sprintf("PATRONI_TTL=%d", c.PatroniTTL),
		fmt.Sprintf("PATRONI_LOOP_WAIT=%d", c.PatroniLoopWait),
		fmt.Sprintf("PATRONI_RETRY_TIMEOUT=%d", c.PatroniRetryTimeout),
		fmt.Sprintf("PATRONI_MAXIMUM_LAG_ON_FAILOVER=%d", c.PatroniMaximumLagOnFailover),
		fmt.Sprintf("PATRONI_PRIMARY_START_TIMEOUT=%d", c.PatroniPrimaryStartTimeout),
		fmt.Sprintf("PATRONI_PRIMARY_STOP_TIMEOUT=%d", c.PatroniPrimaryStopTimeout),
		fmt.Sprintf("PATRONI_USE_SLOTS=%s", strconv.FormatBool(c.PatroniUseSlots)),
		"PATRONI_LOG_LEVEL=" + c.PatroniLogLevel,
		fmt.Sprintf("PATRONI_FAILSAFE_MODE=%s", strconv.FormatBool(c.PatroniFailsafeMode)),
	}
	return os.WriteFile(ClusterEnvFile, []byte(strings.Join(lines, "\n")+"\n"), 0o644)
}

// EtcdProtocol returns "https" if SSL is enabled, otherwise "http".
func (c *Config) EtcdProtocol() string {
	if c.TLSEnabled {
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
