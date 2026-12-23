package config

import (
	"os"
	"strconv"
	"strings"

	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
)

func envBoolOr(key string, def bool) bool {
	v := strings.ToLower(strings.TrimSpace(os.Getenv(key)))
	if v == "" {
		return def
	}
	return v == "true" || v == "1" || v == "yes" || v == "on"
}

func envStrOr(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

func envInt64Or(key string, def int64) int64 {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return def
	}
	return n
}

func envIntOr(key string, def int) int {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return def
	}
	return n
}

// InEnvironment says whether the environment this program was started with
// has the setting name, whatever its value.
func InEnvironment(name string) bool {
	_, has := os.LookupEnv(name)
	return has
}

// The settings below are read from the environment each time a program asks,
// not once into a Config: a test, and a program started later, see the
// environment as it then is.

// BackupEnabled is BACKUP_ENABLED: whether this member takes dumps.
func BackupEnabled() bool { return envBoolOr("BACKUP_ENABLED", false) }

// BackupDir is BACKUP_DIR: where dumps are kept.
func BackupDir() string { return envStrOr("BACKUP_DIR", paths.Backups) }

// BackupIntervalSeconds is BACKUP_INTERVAL_SECONDS: the time between two dumps.
func BackupIntervalSeconds() int { return envIntOr("BACKUP_INTERVAL_SECONDS", 86400) }

// BackupRetentionCount is BACKUP_RETENTION_COUNT: how many dumps are kept.
func BackupRetentionCount() int { return envIntOr("BACKUP_RETENTION_COUNT", 1) }

// BackupMaxTotalBytes is BACKUP_MAX_TOTAL_BYTES: the most the kept dumps may
// take together, 0 for no limit.
func BackupMaxTotalBytes() int64 { return envInt64Or("BACKUP_MAX_TOTAL_BYTES", 0) }

// WALArchiveMaxBytes is WAL_ARCHIVE_MAX_BYTES: the most the WAL archive may take.
func WALArchiveMaxBytes() int64 { return envInt64Or("WAL_ARCHIVE_MAX_BYTES", 2<<30) }

// ForceNewClusterCooldownSeconds is FNF_COOLDOWN_SECS: the least time between
// two hints to form a new etcd cluster.
func ForceNewClusterCooldownSeconds() int { return envIntOr("FNF_COOLDOWN_SECS", 300) }

// PostgresMajor is POSTGRES_MAJOR: the major the owner asks for, "" for none.
func PostgresMajor() string { return strings.TrimSpace(os.Getenv("POSTGRES_MAJOR")) }

// DefaultPostgresMajor is DEFAULT_POSTGRES_MAJOR: the image's major for a new
// cluster whose owner names none.
func DefaultPostgresMajor() string { return strings.TrimSpace(os.Getenv("DEFAULT_POSTGRES_MAJOR")) }

// OldestNewClusterMajor is OLDEST_NEW_CLUSTER_MAJOR: the oldest major the
// image creates a new cluster on.
func OldestNewClusterMajor() string { return strings.TrimSpace(os.Getenv("OLDEST_NEW_CLUSTER_MAJOR")) }

// PlacementRecovery is FLUX_PLACEMENT_RECOVERY: whether the placement guard
// may bring a cluster back by itself.
func PlacementRecovery() bool {
	enabled, _ := strconv.ParseBool(os.Getenv("FLUX_PLACEMENT_RECOVERY"))
	return enabled
}

// GivenAppName is APP_NAME as the container was started with it, "" when the
// deployment sets none and the name comes from Flux.
func GivenAppName() string { return os.Getenv("APP_NAME") }

// GivenMyIP is MY_IP as the container was started with it, "" when the
// deployment sets none and the address is looked up.
func GivenMyIP() string { return strings.TrimSpace(os.Getenv("MY_IP")) }
