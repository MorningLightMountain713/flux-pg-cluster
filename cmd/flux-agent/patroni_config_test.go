package main

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
)

// configStore holds one key with etcd's revision rule; beside runs once,
// between an edit's read and its write, as another writer would.
type configStore struct {
	value  string
	rev    int64
	beside func(s *configStore)
	puts   int
}

func (s *configStore) GetRevisioned(_ context.Context, _ string) (etcdmgr.RevisionedValue, error) {
	v := etcdmgr.RevisionedValue{Value: s.value, ModRev: s.rev}
	if s.beside != nil {
		b := s.beside
		s.beside = nil
		b(s)
	}
	return v, nil
}

func (s *configStore) PutIfModRev(_ context.Context, _ string, value string, modRev int64) error {
	s.puts++
	if modRev != s.rev {
		return etcdmgr.ErrChanged
	}
	s.value, s.rev = value, s.rev+1
	return nil
}

// write is another writer's change to one top-level field.
func (s *configStore) write(t *testing.T, field string, value any) {
	t.Helper()
	root := map[string]any{}
	if err := json.Unmarshal([]byte(s.value), &root); err != nil {
		t.Fatal(err)
	}
	root[field] = value
	b, _ := json.Marshal(root)
	s.value, s.rev = string(b), s.rev+1
}

func storedConfig(t *testing.T, s *configStore) map[string]any {
	t.Helper()
	root := map[string]any{}
	if err := json.Unmarshal([]byte(s.value), &root); err != nil {
		t.Fatal(err)
	}
	return root
}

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

func TestAPauseKeepsAChangeWrittenBesideIt(t *testing.T) {
	cfg := recoveryTestConfig()
	st := &configStore{value: `{"ttl":30}`, rev: 3}
	st.beside = func(s *configStore) { s.write(t, "loop_wait", 5) }
	if err := setPatroniPause(cfg, st, true); err != nil {
		t.Fatal(err)
	}
	got := storedConfig(t, st)
	if got["pause"] != true || got["loop_wait"] != float64(5) {
		t.Fatalf("want the pause and the change beside it, got %s", st.value)
	}
}

func TestAConfigThatKeepsChangingIsNotWritten(t *testing.T) {
	st := &configStore{value: `{"ttl":30}`, rev: 1}
	var again func(s *configStore)
	again = func(s *configStore) { s.rev++; s.beside = again }
	st.beside = again
	written, err := updatePatroniConfig(context.Background(), st, "/patroni/pg/config",
		func(string) (string, bool, error) { return `{"ttl":30,"pause":true}`, true, nil })
	if err == nil || written || st.value != `{"ttl":30}` {
		t.Fatalf("written %v, err %v, value %s: want an error and nothing written", written, err, st.value)
	}
	if st.puts != patroniConfigAttempts {
		t.Fatalf("%d writes tried, want %d", st.puts, patroniConfigAttempts)
	}
}
