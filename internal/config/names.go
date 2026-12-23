package config

import (
	"os"
	"sort"
)

// formerNames are the names a setting had in earlier images. An app's
// specification written for one of those still sets them, so a setting that
// its own name does not set is read under a former name.
var formerNames = map[string][]string{
	"CREATE_CLUSTER_WHEN_EMPTY":               {"AUTO_BOOTSTRAP_IF_FRESH", "ALLOW_NEW_CLUSTER_BOOTSTRAP"},
	"ETCD_UNREACHABLE_CYCLES_BEFORE_RECOVERY": {"ETCD_UNAVAILABLE_RECOVERY_CYCLES"},
	"FENCED_FORMER_MEMBER_ADDRESSES":          {"RETIRED_CLUSTER_IPS"},
	"KNOWN_MEMBER_ADDRESSES":                  {"CLUSTER_SEED_IPS"},
	"MEMBER_LIST_STABLE_CYCLES":               {"DESIRED_STATE_STABILITY_CYCLES"},
	"PATRONI_MAXIMUM_LAG_ON_FAILOVER":         {"PATRONI_MAX_LAG"},
	"PATRONI_PRIMARY_START_TIMEOUT":           {"PATRONI_MASTER_START_TIMEOUT"},
	"PATRONI_PRIMARY_STOP_TIMEOUT":            {"PATRONI_MASTER_STOP_TIMEOUT"},
	"PEER_CONFIRMATION_CYCLES":                {"BOOTSTRAP_PEER_CONFIRM_CYCLES"},
	"PEER_PROBE_INTERVAL_SECONDS":             {"BOOTSTRAP_PEER_PROBE_INTERVAL_SECONDS"},
	"PEER_PROBE_TIMEOUT_SECONDS":              {"BOOTSTRAP_PEER_PROBE_TIMEOUT_SECONDS"},
	"PROXY_PRIMARY_LOOKUP_INTERVAL_SECONDS":   {"PROXY_HEALTH_INTERVAL_SECONDS"},
	"REBUILD_ETCD_AROUND_KEPT_DATA":           {"DEAD_CLUSTER_RECOVERY"},
	"RECONCILE_INTERVAL_SECONDS":              {"UPDATE_INTERVAL_SECONDS"},
	"REPLACE_LOST_MAJORITY":                   {"FLUX_PLACEMENT_RECOVERY"},
	"TLS_CA_SECRET":                           {"SSL_PASSPHRASE"},
	"TLS_CERT_VALIDITY_DAYS":                  {"SSL_CERT_VALIDITY_DAYS"},
	"TLS_ENABLED":                             {"SSL_ENABLED"},
}

// lookup is what the environment gives the setting name: the value under its
// own name or, where that is unset or empty, the first of its former names
// that has one. set says whether any of them is in the environment at all.
func lookup(name string) (value string, set bool) {
	for _, n := range append([]string{name}, formerNames[name]...) {
		v, ok := os.LookupEnv(n)
		set = set || ok
		if v != "" {
			return v, true
		}
	}
	return "", set
}

// value is lookup's value alone.
func value(name string) string {
	v, _ := lookup(name)
	return v
}

// FormerName is one setting found in the environment under a former name.
type FormerName struct {
	Former string // the name the environment uses
	Name   string // the setting's name
	// Overruled: the setting's own name is set too, to another value, and
	// that value stands.
	Overruled bool
}

// FormerNamesInUse lists every former name the environment sets, in the
// order of the names.
func FormerNamesInUse() []FormerName {
	var found []FormerName
	for name, formers := range formerNames {
		own, ownSet := os.LookupEnv(name)
		for _, former := range formers {
			if v, ok := os.LookupEnv(former); ok {
				found = append(found, FormerName{Former: former, Name: name, Overruled: ownSet && own != "" && own != v})
			}
		}
	}
	sort.Slice(found, func(i, j int) bool { return found[i].Former < found[j].Former })
	return found
}

// createClusterWhenEmpty is CREATE_CLUSTER_WHEN_EMPTY. Two former names stood
// for this one switch and either of them turned it on, so a specification
// that sets one to true and the other to false still asks for it.
func createClusterWhenEmpty() bool {
	if v, ok := os.LookupEnv("CREATE_CLUSTER_WHEN_EMPTY"); ok && v != "" {
		return isTrue(v)
	}
	for _, former := range formerNames["CREATE_CLUSTER_WHEN_EMPTY"] {
		if isTrue(os.Getenv(former)) {
			return true
		}
	}
	return false
}

// SettingsWithoutEffect are the settings the environment gives a value that
// earlier images acted on and this one does not: neither lets a member create
// a database on its own, and neither lets PostgreSQL's data be deleted.
func SettingsWithoutEffect() []string {
	var set []string
	if value("ALLOW_ANY_NODE_BOOTSTRAP") != "" {
		set = append(set, "ALLOW_ANY_NODE_BOOTSTRAP")
	}
	if value("ALLOW_PG_DATA_WIPE") != "" {
		set = append(set, "ALLOW_PG_DATA_WIPE")
	}
	return set
}
