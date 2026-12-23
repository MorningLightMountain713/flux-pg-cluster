package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"strings"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	"github.com/RunOnFlux/flux-pg-cluster/internal/keys"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
)

// mergePatroniRecoveryConfig repairs settings that are otherwise applied only
// by Patroni's first bootstrap. A physical restore preserves PGDATA but may be
// paired with an older or incomplete DCS snapshot, so these invariants must be
// continuously reconciled.
//
// The settings a cluster has one value of are the spec's (cluster_settings.go).
// specs is how the members' compare: where they differ nothing is written, and
// what an earlier image left to the cluster's creation needs every member's
// agreement.
func mergePatroniRecoveryConfig(raw string, cfg *config.Config, specs agreement) (string, bool, error) {
	root := map[string]interface{}{}
	if strings.TrimSpace(raw) != "" {
		if err := json.Unmarshal([]byte(raw), &root); err != nil {
			return "", false, fmt.Errorf("decode Patroni DCS config: %w", err)
		}
	}
	before, err := json.Marshal(root)
	if err != nil {
		return "", false, fmt.Errorf("encode original Patroni DCS config: %w", err)
	}

	setDefault := func(key string, value interface{}) {
		if _, ok := root[key]; !ok {
			root[key] = value
		}
	}
	set := func(key string, value interface{}) { root[key] = value }
	agreed, undisputed := setDefault, setDefault
	if specs == specsAgree {
		agreed = set
	}
	if specs != specsDiffer {
		undisputed = set
	}
	timers := agreed
	if problem := timersProblem(cfg); problem != "" {
		pkglog.Warnf("the spec's Patroni timers are not applied: %s", problem)
		timers = setDefault
	}
	timers("ttl", cfg.PatroniTTL)
	timers("loop_wait", cfg.PatroniLoopWait)
	timers("retry_timeout", cfg.PatroniRetryTimeout)
	// Patroni requires loop_wait + 2*retry_timeout <= ttl and otherwise cuts
	// loop_wait to 1 s; timers that break the rule take the spec's.
	if !patroniTimersValid(root["ttl"], root["loop_wait"], root["retry_timeout"]) && timersProblem(cfg) == "" {
		root["ttl"], root["loop_wait"], root["retry_timeout"] = cfg.PatroniTTL, cfg.PatroniLoopWait, cfg.PatroniRetryTimeout
	}
	agreed("maximum_lag_on_failover", cfg.PatroniMaxLag)
	agreed("failsafe_mode", cfg.PatroniFailsafeMode)
	agreed("primary_stop_timeout", cfg.PatroniMasterStopTimeout)
	// A cluster created under another replication mode, or by an earlier image,
	// is moved to the spec's by the first member that runs it.
	undisputed("synchronous_mode", cfg.PatroniSynchronousModeValue())
	undisputed("synchronous_mode_strict", cfg.PatroniSynchronousModeStrict)
	undisputed("synchronous_node_count", synchronousNodeCount(cfg))
	// How long a crash recovery may run before failover.
	undisputed("primary_start_timeout", cfg.PatroniMasterStartTimeout)

	postgresql, ok := root["postgresql"].(map[string]interface{})
	if !ok {
		postgresql = map[string]interface{}{}
		root["postgresql"] = postgresql
	}
	postgresql["use_pg_rewind"] = true
	if _, ok := postgresql["use_slots"]; !ok || specs != specsDiffer {
		postgresql["use_slots"] = cfg.PatroniUseSlots
	}
	params, ok := postgresql["parameters"].(map[string]interface{})
	if !ok {
		params = map[string]interface{}{}
		postgresql["parameters"] = params
	}
	if _, ok := params["wal_keep_size"]; !ok {
		params["wal_keep_size"] = "1GB"
	}
	if _, ok := params["max_slot_wal_keep_size"]; !ok {
		params["max_slot_wal_keep_size"] = "2GB"
	}
	if _, ok := params["archive_mode"]; !ok {
		params["archive_mode"] = "always"
	}
	if _, ok := params["archive_command"]; !ok {
		params["archive_command"] = "/app/flux-agent wal-archive %p %f"
	}
	if _, ok := params["password_encryption"]; !ok {
		params["password_encryption"] = passwordEncryption
	}
	if existing := hbaOf(root); lacksRules(existing, cfg.SSLEnabled) {
		postgresql["pg_hba"] = placeRules(existing, initialRules(cfg, pgDataDir()))
	}

	encoded, err := json.Marshal(root)
	if err != nil {
		return "", false, fmt.Errorf("encode Patroni DCS config: %w", err)
	}
	if string(before) == string(encoded) {
		return raw, false, nil
	}
	return string(encoded), true, nil
}

func reconcilePatroniDCSConfig(cfg *config.Config, ec patroniConfigStore, specs agreement) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	written, err := updatePatroniConfig(ctx, ec, keys.PatroniConfig(cfg.PatroniScope), func(raw string) (string, bool, error) {
		if strings.TrimSpace(raw) == "" {
			// Patroni writes /config from its bootstrap and dynamic settings; one
			// built here would carry no PostgreSQL parameters, and Patroni would
			// apply its defaults to every member.
			return "", false, nil
		}
		merged, changed, err := mergePatroniRecoveryConfig(raw, cfg, specs)
		if err != nil {
			return "", false, fmt.Errorf("Patroni DCS recovery reconciliation blocked: %w", err)
		}
		return merged, changed, nil
	})
	if err != nil {
		pkglog.Warnf("reconcile Patroni DCS config: %v", err)
		return
	}
	if written {
		pkglog.Infof("reconciled Patroni's configuration with the spec")
	}
}

// applyDCSConfigThroughPeers reconciles Patroni's DCS config through the
// other members' etcd as this member starts, before its own etcd and Patroni
// run. Members already running then take the spec's replication mode within
// a loop: the first member of a release rolled onto an asynchronous cluster
// moves every member to quorum commit, so no member still running the earlier
// release acknowledges a write no replica holds while the rest are replaced.
func applyDCSConfigThroughPeers(cfg *config.Config) {
	for _, hostPort := range config.List(cfg.EtcdHosts) {
		host, _, err := net.SplitHostPort(hostPort)
		if err != nil || host == cfg.MyIP {
			continue
		}
		ec := etcdmgr.New(fmt.Sprintf("%s://%s", cfg.EtcdProtocol(), hostPort), member.EtcdTLS(cfg))
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		specs, err := memberSpecs(ctx, cfg, ec)
		if err != nil {
			cancel()
			pkglog.Warnf("the members' settings through %s: %v", hostPort, err)
			continue
		}
		if specs == specsAgree {
			specs = specsUnknown // this member has not advertised its own: the others' reconcile decides
		}
		written, err := updatePatroniConfig(ctx, ec, keys.PatroniConfig(cfg.PatroniScope), func(raw string) (string, bool, error) {
			if strings.TrimSpace(raw) == "" {
				return "", false, nil // no cluster config yet: Patroni writes it at bootstrap
			}
			return mergePatroniRecoveryConfig(raw, cfg, specs)
		})
		cancel()
		if err != nil {
			pkglog.Warnf("Patroni DCS config through %s: %v", hostPort, err)
			continue
		}
		if !written {
			return
		}
		pkglog.Infof("applied this release's Patroni DCS config through %s", hostPort)
		return
	}
}
