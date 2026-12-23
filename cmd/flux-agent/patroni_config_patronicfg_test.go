package main

import (
	"strings"
	"testing"
)

func TestAReconcileKeepsAPauseWrittenBesideIt(t *testing.T) {
	cfg := recoveryTestConfig()
	st := &configStore{value: `{"ttl":30,"postgresql":{"pg_hba":["local all custom peer"]}}`, rev: 7}
	st.beside = func(s *configStore) { s.write(t, "pause", true) }
	reconcilePatroniDCSConfig(cfg, st, specsUnknown)
	got := storedConfig(t, st)
	if got["pause"] != true {
		t.Fatalf("the pause written beside the reconcile was lost: %s", st.value)
	}
	if !strings.Contains(st.value, `"use_pg_rewind":true`) {
		t.Fatalf("the reconcile's settings were not written: %s", st.value)
	}
}
