package patronicfg

import (
	"encoding/json"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/settings"
	"github.com/RunOnFlux/flux-pg-cluster/internal/testkit"
)

func TestARunningClusterFollowsTheSpec(t *testing.T) {
	stored := `{"ttl":30,"loop_wait":5,"retry_timeout":12,"maximum_lag_on_failover":1,"primary_stop_timeout":300,` +
		`"failsafe_mode":true,"synchronous_mode":false,"synchronous_node_count":1,"primary_start_timeout":300,"postgresql":{"use_slots":true}}`
	cfg := testkit.RecoveryTestConfig()
	cfg.PatroniTTL, cfg.PatroniLoopWait, cfg.PatroniRetryTimeout = 60, 10, 20
	cfg.PatroniMaximumLagOnFailover, cfg.PatroniPrimaryStopTimeout, cfg.PatroniFailsafeMode = 7, 90, false
	cfg.PatroniSynchronousMode, cfg.PatroniSynchronousNodeCount, cfg.PatroniPrimaryStartTimeout = "on", 2, 45
	cfg.PatroniUseSlots = false
	merge := func(specs settings.Agreement) map[string]any {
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
		specs        settings.Agreement
		agreed, any_ bool
	}{{settings.SpecsAgree, true, true}, {settings.SpecsUnknown, false, true}, {settings.SpecsDiffer, false, false}} {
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
	if got := merge(settings.SpecsAgree); got["ttl"] != 30. || got["loop_wait"] != 5. || got["retry_timeout"] != 12. {
		t.Errorf("timers Patroni cannot run with were applied: %v", got)
	}
}
