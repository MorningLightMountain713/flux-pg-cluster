package settings

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/testkit"
)

func TestSpecsAgreeOnlyWhenEveryVoterAdvertisesTheSame(t *testing.T) {
	voters := []string{"a", "b", "c"}
	adv := func(b, c string) map[string]MemberAdvert {
		return map[string]MemberAdvert{"a": {ClusterSettings: "stale"}, "b": {ClusterSettings: b}, "c": {ClusterSettings: c}}
	}
	for _, c := range []struct {
		name string
		got  Agreement
		want Agreement
	}{
		{"all the same, this member's own by its spec", compareSpecs("x", voters, "a", adv("x", "x")), SpecsAgree},
		{"one is still to take the new spec", compareSpecs("x", voters, "a", adv("x", "y")), SpecsDiffer},
		{"one runs an earlier image", compareSpecs("x", voters, "a", adv("x", "")), SpecsUnknown},
		{"one differs beside an earlier image", compareSpecs("x", voters, "a", adv("", "y")), SpecsDiffer},
		{"alone", compareSpecs("x", []string{"a"}, "a", nil), SpecsAgree},
		{"no voters read", compareSpecs("x", nil, "a", nil), SpecsUnknown},
	} {
		if c.got != c.want {
			t.Errorf("%s: got %d, want %d", c.name, c.got, c.want)
		}
	}
}

func TestACommitIsOnAMajorityByDefault(t *testing.T) {
	cfg := testkit.RecoveryTestConfig()
	for voters, want := range map[string]int{"a": 1, "a,b": 1, "a,b,c": 1, "a,b,c,d": 2, "a,b,c,d,e": 2, "a,b,c,d,e,f,g": 3} {
		cfg.EtcdVoters, cfg.PatroniSynchronousNodeCount = voters, 0
		if got := SynchronousNodeCount(cfg); got != want {
			t.Errorf("%s: %d, want %d", voters, got, want)
		}
		if cfg.PatroniSynchronousNodeCount = 4; SynchronousNodeCount(cfg) != 4 {
			t.Errorf("%s: the spec's count is not kept", voters)
		}
	}
}

func TestARestartWaitsOutTheLongestPromise(t *testing.T) {
	dir := t.TempDir()
	record := filepath.Join(dir, "record.json")
	cfg := testkit.RecoveryTestConfig()
	now := time.Unix(1_000_000, 0)
	cluster := func(ttl string) {
		if err := os.WriteFile(filepath.Join(dir, "patroni.dynamic.json"), []byte(`{"ttl":`+ttl+`}`), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	wait := func(spec, want int, when string) {
		t.Helper()
		if cfg.PatroniTTL = spec; PromiseSeconds(cfg, dir, record) != want {
			t.Errorf("%s: %d s, want %d", when, PromiseSeconds(cfg, dir, record), want)
		}
	}
	RecordClusterTTL(record, dir, now)
	wait(30, 30, "nothing read from the cluster yet")
	cluster("60")
	wait(30, 60, "the cluster's is longer than the spec's")
	wait(90, 90, "the spec's is longer than the cluster's")
	RecordClusterTTL(record, dir, now)
	cluster("20")
	RecordClusterTTL(record, dir, now)
	wait(20, 60, "just lowered")
	RecordClusterTTL(record, dir, now.Add(ttlRecordHold-time.Second))
	wait(20, 60, "lowered less than the hold ago")
	RecordClusterTTL(record, dir, now.Add(ttlRecordHold))
	wait(20, 20, "lowered long ago")
}
