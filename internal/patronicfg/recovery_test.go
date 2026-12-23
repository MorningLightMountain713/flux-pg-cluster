package patronicfg

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/access"
	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/pgdata"
	"github.com/RunOnFlux/flux-pg-cluster/internal/settings"
	"github.com/RunOnFlux/flux-pg-cluster/internal/testkit"
)

func TestMergePatroniRecoveryConfigPreservesCustomSettings(t *testing.T) {
	cfg := testkit.RecoveryTestConfig()
	raw := `{"ttl":45,"postgresql":{"parameters":{"max_connections":321},"pg_hba":["local all custom peer"]},"custom":{"keep":"me"}}`
	merged, changed, err := mergePatroniRecoveryConfig(raw, cfg, settings.SpecsUnknown)
	if err != nil {
		t.Fatal(err)
	}
	if !changed {
		t.Fatal("expected missing recovery invariants to be added")
	}
	var got map[string]interface{}
	if err := json.Unmarshal([]byte(merged), &got); err != nil {
		t.Fatal(err)
	}
	if got["ttl"].(float64) != 45 {
		t.Fatal("existing dynamic ttl was overwritten")
	}
	if got["custom"].(map[string]interface{})["keep"] != "me" {
		t.Fatal("unrelated dynamic configuration was not preserved")
	}
	pg := got["postgresql"].(map[string]interface{})
	if pg["parameters"].(map[string]interface{})["max_connections"].(float64) != 321 {
		t.Fatal("existing PostgreSQL parameters were overwritten")
	}
	if pg["use_pg_rewind"] != true || len(pg["pg_hba"].([]interface{})) != len(access.InitialRules(cfg, pgdata.DataDir()))+1 {
		t.Fatal("recovery invariants were not applied")
	}
	if !slices.Contains(interfaceStrings(pg["pg_hba"].([]interface{})), "local all postgres peer") {
		t.Fatal("local peer authentication for credential reconciliation was not restored")
	}
	if pg["pg_hba"].([]interface{})[0] != "local all custom peer" {
		t.Fatal("custom HBA rules were overwritten")
	}

	again, changed, err := mergePatroniRecoveryConfig(merged, cfg, settings.SpecsUnknown)
	if err != nil || changed || again != merged {
		t.Fatalf("merge must be idempotent: changed=%v err=%v", changed, err)
	}
}

func interfaceStrings(values []interface{}) []string {
	strings := make([]string, 0, len(values))
	for _, value := range values {
		if text, ok := value.(string); ok {
			strings = append(strings, text)
		}
	}
	return strings
}

func TestPasswordsAreStoredAsSCRAMUnlessTheClusterSaysOtherwise(t *testing.T) {
	for raw, want := range map[string]string{
		`{}`: "scram-sha-256",
		`{"postgresql":{"parameters":{"password_encryption":"md5"}}}`: "md5",
	} {
		merged, _, err := mergePatroniRecoveryConfig(raw, testkit.RecoveryTestConfig(), settings.SpecsAgree)
		if err != nil {
			t.Fatal(err)
		}
		var root struct {
			PostgreSQL struct {
				Parameters map[string]any `json:"parameters"`
			} `json:"postgresql"`
		}
		if err := json.Unmarshal([]byte(merged), &root); err != nil {
			t.Fatal(err)
		}
		if got := root.PostgreSQL.Parameters["password_encryption"]; got != want {
			t.Errorf("%s: %v, want %s", raw, got, want)
		}
	}
}

func TestEmptyDCSConfigurationKeepsConfiguredDurabilityPolicy(t *testing.T) {
	cfg := testkit.RecoveryTestConfig()
	cfg.PatroniSynchronousMode = "on"
	cfg.PatroniSynchronousModeStrict = true
	cfg.PatroniSynchronousNodeCount = 2
	cfg.PatroniFailsafeMode = true
	cfg.PatroniUseSlots = true
	raw, changed, err := mergePatroniRecoveryConfig("", cfg, settings.SpecsUnknown)
	if err != nil || !changed {
		t.Fatalf("create DCS configuration: %v %v", changed, err)
	}
	var got map[string]interface{}
	if err := json.Unmarshal([]byte(raw), &got); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"synchronous_mode", "synchronous_mode_strict", "failsafe_mode"} {
		if got[key] != true {
			t.Fatalf("configured %s lost: %s", key, raw)
		}
	}
	if got["synchronous_node_count"] != float64(2) || got["postgresql"].(map[string]interface{})["use_slots"] != true {
		t.Fatal(raw)
	}
}

// The spec's replication mode is applied to a cluster whose DCS holds another,
// and quorum, the default, reaches Patroni as the string it expects.
func TestSynchronousModeFollowsTheSpec(t *testing.T) {
	cfg := testkit.RecoveryTestConfig()
	cfg.PatroniSynchronousMode = config.SynchronousMode("")
	raw, changed, err := mergePatroniRecoveryConfig(`{"synchronous_mode": false}`, cfg, settings.SpecsUnknown)
	if err != nil || !changed {
		t.Fatalf("%v %v", changed, err)
	}
	var got map[string]interface{}
	if err := json.Unmarshal([]byte(raw), &got); err != nil {
		t.Fatal(err)
	}
	if got["synchronous_mode"] != "quorum" {
		t.Fatalf("an asynchronous cluster must move to quorum commit: %s", raw)
	}
	for in, want := range map[string]string{"": "quorum", "quorum": "quorum", "true": "on", "on": "on", "false": "off", "off": "off"} {
		if got := config.SynchronousMode(in); got != want {
			t.Errorf("SynchronousMode(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestPrimaryStartTimeoutFollowsTheSpec(t *testing.T) {
	cfg := testkit.RecoveryTestConfig()
	cfg.PatroniPrimaryStartTimeout = 60
	raw, changed, err := mergePatroniRecoveryConfig(`{"primary_start_timeout": 300}`, cfg, settings.SpecsUnknown)
	if err != nil || !changed {
		t.Fatalf("%v %v", changed, err)
	}
	var got map[string]interface{}
	if err := json.Unmarshal([]byte(raw), &got); err != nil {
		t.Fatal(err)
	}
	if got["primary_start_timeout"] != float64(60) {
		t.Fatalf("a cluster storing another primary_start_timeout must take the spec's: %s", raw)
	}
}

// A DCS config written by an earlier image carries the client-certificate
// replication rule ahead of a plain-text one; the merge replaces both, so
// replication is accepted only over TLS.
func TestReplicationIsAcceptedOnlyOverTLS(t *testing.T) {
	cfg := testkit.RecoveryTestConfig()
	raw := `{"postgresql":{"pg_hba":["local all postgres peer",` +
		`"hostssl replication replicator 0.0.0.0/0 cert clientcert=verify-full",` +
		`"hostssl all all 0.0.0.0/0 md5","host replication replicator 0.0.0.0/0 md5",` +
		`"host all all 0.0.0.0/0 md5","host app app 10.0.0.0/8 md5"]}}`
	merged, changed, err := mergePatroniRecoveryConfig(raw, cfg, settings.SpecsUnknown)
	if err != nil || !changed {
		t.Fatalf("changed=%v err=%v", changed, err)
	}
	var got map[string]interface{}
	if err := json.Unmarshal([]byte(merged), &got); err != nil {
		t.Fatal(err)
	}
	hba := interfaceStrings(got["postgresql"].(map[string]interface{})["pg_hba"].([]interface{}))
	for _, rule := range hba {
		fields := strings.Fields(rule)
		if fields[0] != "local" && fields[1] == "replication" && fields[0] != "hostssl" {
			t.Fatalf("replication accepted without TLS: %q in %v", rule, hba)
		}
		if strings.Contains(rule, " cert ") {
			t.Fatalf("a certificate rule refuses the replication login before TLS password authentication: %v", hba)
		}
	}
	if !slices.Contains(hba, "hostssl replication replicator 0.0.0.0/0 md5") || !slices.Contains(hba, "host app app 10.0.0.0/8 md5") {
		t.Fatalf("got %v", hba)
	}

	cfg.TLSEnabled = false
	plain, _, err := mergePatroniRecoveryConfig(raw, cfg, settings.SpecsUnknown)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(plain), &got); err != nil {
		t.Fatal(err)
	}
	hba = interfaceStrings(got["postgresql"].(map[string]interface{})["pg_hba"].([]interface{}))
	if !slices.Contains(hba, "host replication replicator 0.0.0.0/0 md5") {
		t.Fatalf("without TLS replication needs its host rule: %v", hba)
	}
}

// A DCS config with timers that break Patroni's rule (which Patroni answers
// by polling every second) takes the spec's; valid timers are kept.
func TestTimersBreakingPatronisRuleTakeTheSpecs(t *testing.T) {
	cfg := testkit.RecoveryTestConfig()
	cfg.PatroniTTL, cfg.PatroniLoopWait, cfg.PatroniRetryTimeout = 30, 5, 12
	merged, _, err := mergePatroniRecoveryConfig(`{"ttl":30,"loop_wait":10,"retry_timeout":30}`, cfg, settings.SpecsUnknown)
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]interface{}
	if err := json.Unmarshal([]byte(merged), &got); err != nil {
		t.Fatal(err)
	}
	if got["loop_wait"] != float64(5) || got["retry_timeout"] != float64(12) || got["ttl"] != float64(30) {
		t.Fatalf("got %v", got)
	}
	merged, _, err = mergePatroniRecoveryConfig(`{"ttl":40,"loop_wait":10,"retry_timeout":15}`, cfg, settings.SpecsUnknown)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(merged), &got); err != nil {
		t.Fatal(err)
	}
	if got["ttl"] != float64(40) || got["retry_timeout"] != float64(15) {
		t.Fatalf("valid timers were replaced: %v", got)
	}
}
