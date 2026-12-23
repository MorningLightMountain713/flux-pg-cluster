package main

import (
	"context"
	"testing"
)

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
