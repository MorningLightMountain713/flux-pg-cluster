package patronicfg

import (
	"strings"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/settings"
	"github.com/RunOnFlux/flux-pg-cluster/internal/testkit"
)

func TestAReconcileKeepsAPauseWrittenBesideIt(t *testing.T) {
	cfg := testkit.RecoveryTestConfig()
	st := &testkit.ConfigStore{Value: `{"ttl":30,"postgresql":{"pg_hba":["local all custom peer"]}}`, Rev: 7}
	st.Beside = func(s *testkit.ConfigStore) { s.Write(t, "pause", true) }
	ReconcilePatroniDCSConfig(cfg, st, settings.SpecsUnknown)
	got := testkit.StoredConfig(t, st)
	if got["pause"] != true {
		t.Fatalf("the pause written beside the reconcile was lost: %s", st.Value)
	}
	if !strings.Contains(st.Value, `"use_pg_rewind":true`) {
		t.Fatalf("the reconcile's settings were not written: %s", st.Value)
	}
}
