package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestSpecsAgreeOnlyWhenEveryVoterAdvertisesTheSame(t *testing.T) {
	voters := []string{"a", "b", "c"}
	adv := func(b, c string) map[string]memberAdvert {
		return map[string]memberAdvert{"a": {ClusterSettings: "stale"}, "b": {ClusterSettings: b}, "c": {ClusterSettings: c}}
	}
	for _, c := range []struct {
		name string
		got  agreement
		want agreement
	}{
		{"all the same, this member's own by its spec", compareSpecs("x", voters, "a", adv("x", "x")), specsAgree},
		{"one is still to take the new spec", compareSpecs("x", voters, "a", adv("x", "y")), specsDiffer},
		{"one runs an earlier image", compareSpecs("x", voters, "a", adv("x", "")), specsUnknown},
		{"one differs beside an earlier image", compareSpecs("x", voters, "a", adv("", "y")), specsDiffer},
		{"alone", compareSpecs("x", []string{"a"}, "a", nil), specsAgree},
		{"no voters read", compareSpecs("x", nil, "a", nil), specsUnknown},
	} {
		if c.got != c.want {
			t.Errorf("%s: got %d, want %d", c.name, c.got, c.want)
		}
	}
}

func TestARunningClusterFollowsTheSpec(t *testing.T) {
	stored := `{"ttl":30,"loop_wait":5,"retry_timeout":12,"maximum_lag_on_failover":1,"primary_stop_timeout":300,` +
		`"failsafe_mode":true,"synchronous_mode":false,"synchronous_node_count":1,"primary_start_timeout":300,"postgresql":{"use_slots":true}}`
	cfg := recoveryTestConfig()
	cfg.PatroniTTL, cfg.PatroniLoopWait, cfg.PatroniRetryTimeout = 60, 10, 20
	cfg.PatroniMaxLag, cfg.PatroniMasterStopTimeout, cfg.PatroniFailsafeMode = 7, 90, false
	cfg.PatroniSynchronousMode, cfg.PatroniSynchronousNodeCount, cfg.PatroniMasterStartTimeout = "on", 2, 45
	cfg.PatroniUseSlots = false
	merge := func(specs agreement) map[string]any {
		raw, _, err := mergePatroniRecoveryConfig(stored, cfg, specs)
		if err != nil {
			t.Fatal(err)
		}
		var got map[string]any
		if err := json.Unmarshal([]byte(raw), &got); err != nil {
			t.Fatal(err)
		}
		got["use_slots"] = got["postgresql"].(map[string]any)["use_slots"]
		return got
	}
	byAgreement := map[string]any{"ttl": 60., "loop_wait": 10., "retry_timeout": 20., "maximum_lag_on_failover": 7.,
		"primary_stop_timeout": 90., "failsafe_mode": false}
	byAnyMember := map[string]any{"synchronous_mode": true, "synchronous_node_count": 2., "primary_start_timeout": 45., "use_slots": false}
	var before map[string]any
	_ = json.Unmarshal([]byte(stored), &before)
	before["use_slots"] = true
	for _, c := range []struct {
		specs        agreement
		agreed, any_ bool
	}{{specsAgree, true, true}, {specsUnknown, false, true}, {specsDiffer, false, false}} {
		got := merge(c.specs)
		for key, want := range byAgreement {
			if !c.agreed {
				want = before[key]
			}
			if got[key] != want {
				t.Errorf("specs %d: %s = %v, want %v", c.specs, key, got[key], want)
			}
		}
		for key, want := range byAnyMember {
			if !c.any_ {
				want = before[key]
			}
			if got[key] != want {
				t.Errorf("specs %d: %s = %v, want %v", c.specs, key, got[key], want)
			}
		}
	}

	cfg.PatroniRetryTimeout = 26 // 10 + 2 x 26 > 60
	if got := merge(specsAgree); got["ttl"] != 30. || got["loop_wait"] != 5. || got["retry_timeout"] != 12. {
		t.Errorf("timers Patroni cannot run with were applied: %v", got)
	}
}

func TestACommitIsOnAMajorityByDefault(t *testing.T) {
	cfg := recoveryTestConfig()
	for voters, want := range map[string]int{"a": 1, "a,b": 1, "a,b,c": 1, "a,b,c,d": 2, "a,b,c,d,e": 2, "a,b,c,d,e,f,g": 3} {
		cfg.EtcdVoters, cfg.PatroniSynchronousNodeCount = voters, 0
		if got := synchronousNodeCount(cfg); got != want {
			t.Errorf("%s: %d, want %d", voters, got, want)
		}
		if cfg.PatroniSynchronousNodeCount = 4; synchronousNodeCount(cfg) != 4 {
			t.Errorf("%s: the spec's count is not kept", voters)
		}
	}
}

func TestARestartWaitsOutTheLongestPromise(t *testing.T) {
	dir := t.TempDir()
	record := filepath.Join(dir, "record.json")
	cfg := recoveryTestConfig()
	now := time.Unix(1_000_000, 0)
	cluster := func(ttl string) {
		if err := os.WriteFile(filepath.Join(dir, "patroni.dynamic.json"), []byte(`{"ttl":`+ttl+`}`), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	wait := func(spec, want int, when string) {
		t.Helper()
		if cfg.PatroniTTL = spec; promiseSeconds(cfg, dir, record) != want {
			t.Errorf("%s: %d s, want %d", when, promiseSeconds(cfg, dir, record), want)
		}
	}
	recordClusterTTL(record, dir, now)
	wait(30, 30, "nothing read from the cluster yet")
	cluster("60")
	wait(30, 60, "the cluster's is longer than the spec's")
	wait(90, 90, "the spec's is longer than the cluster's")
	recordClusterTTL(record, dir, now)
	cluster("20")
	recordClusterTTL(record, dir, now)
	wait(20, 60, "just lowered")
	recordClusterTTL(record, dir, now.Add(ttlRecordHold-time.Second))
	wait(20, 60, "lowered less than the hold ago")
	recordClusterTTL(record, dir, now.Add(ttlRecordHold))
	wait(20, 20, "lowered long ago")
}
