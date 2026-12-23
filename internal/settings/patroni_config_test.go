package settings

import (
	"context"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/testkit"
)

func TestAPauseKeepsAChangeWrittenBesideIt(t *testing.T) {
	cfg := testkit.RecoveryTestConfig()
	st := &testkit.ConfigStore{Value: `{"ttl":30}`, Rev: 3}
	st.Beside = func(s *testkit.ConfigStore) { s.Write(t, "loop_wait", 5) }
	if err := SetPatroniPause(cfg, st, true); err != nil {
		t.Fatal(err)
	}
	got := testkit.StoredConfig(t, st)
	if got["pause"] != true || got["loop_wait"] != float64(5) {
		t.Fatalf("want the pause and the change beside it, got %s", st.Value)
	}
}

func TestAConfigThatKeepsChangingIsNotWritten(t *testing.T) {
	st := &testkit.ConfigStore{Value: `{"ttl":30}`, Rev: 1}
	var again func(s *testkit.ConfigStore)
	again = func(s *testkit.ConfigStore) { s.Rev++; s.Beside = again }
	st.Beside = again
	written, err := UpdatePatroniConfig(context.Background(), st, "/patroni/pg/config",
		func(string) (string, bool, error) { return `{"ttl":30,"pause":true}`, true, nil })
	if err == nil || written || st.Value != `{"ttl":30}` {
		t.Fatalf("written %v, err %v, value %s: want an error and nothing written", written, err, st.Value)
	}
	if st.Puts != patroniConfigAttempts {
		t.Fatalf("%d writes tried, want %d", st.Puts, patroniConfigAttempts)
	}
}
