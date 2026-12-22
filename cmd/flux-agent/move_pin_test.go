package main

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
)

// steppedStore is an etcd in memory that runs before, once, in front of the
// request numbered at.
type steppedStore struct {
	values map[string]etcdmgr.RevisionedValue
	rev    int64
	calls  int
	at     int
	before func()
}

func (s *steppedStore) step() {
	s.calls++
	if s.calls == s.at && s.before != nil {
		run := s.before
		s.before = nil
		run()
	}
}

func (s *steppedStore) Get(_ context.Context, key string) (string, error) {
	s.step()
	return s.values[key].Value, nil
}

func (s *steppedStore) GetRevisioned(_ context.Context, key string) (etcdmgr.RevisionedValue, error) {
	s.step()
	return s.values[key], nil
}

func (s *steppedStore) put(key, value string) {
	s.rev++
	s.values[key] = etcdmgr.RevisionedValue{Value: value, ModRev: s.rev}
}

func (s *steppedStore) Set(_ context.Context, key, value string) error {
	s.step()
	s.put(key, value)
	return nil
}

func (s *steppedStore) PutIfModRev(_ context.Context, key, value string, modRev int64) error {
	s.step()
	if s.values[key].ModRev != modRev {
		return etcdmgr.ErrChanged
	}
	s.put(key, value)
	return nil
}

const (
	pinScope   = "target"
	pinPrimary = "10.0.0.1"
)

var pinSources = []string{"10.0.0.1", "10.0.0.2", "10.0.0.9"}

func pinStore() *steppedStore {
	s := &steppedStore{values: map[string]etcdmgr.RevisionedValue{}}
	s.put("/patroni/"+pinScope+"/config", `{"standby_cluster":{"host":"10.0.0.1,10.0.0.2,10.0.0.3","port":5432}}`)
	return s
}

func followedHost(t *testing.T, s *steppedStore) string {
	t.Helper()
	var root map[string]map[string]any
	if err := json.Unmarshal([]byte(s.values["/patroni/"+pinScope+"/config"].Value), &root); err != nil {
		t.Fatal(err)
	}
	return root["standby_cluster"]["host"].(string)
}

func TestAPinOutlivesARefreshOfTheSourcesMembersAtAnyMoment(t *testing.T) {
	cfg := &config.Config{PatroniScope: pinScope}
	pin := func(s *steppedStore) {
		if err := pinToSourcePrimary(s, cfg, moveRecord{SourcePrimary: pinPrimary}); err != nil {
			t.Fatal(err)
		}
	}
	refresh := func(s *steppedStore) {
		if err := refreshSourceHosts(context.Background(), s, cfg, pinSources); err != nil {
			t.Fatal(err)
		}
	}
	for name, c := range map[string]struct{ first, second func(*steppedStore) }{
		"a pin inside a refresh": {refresh, pin}, "a refresh inside a pin": {pin, refresh},
	} {
		for at := 1; ; at++ {
			s := pinStore()
			s.at, s.before = at, func() { c.second(s) }
			c.first(s)
			if s.before != nil { // the first one ended in fewer requests
				if at < 3 {
					t.Fatalf("%s: only %d requests to come between", name, at-1)
				}
				break
			}
			refresh(s) // and the next cycle's
			if got := followedHost(t, s); got != pinPrimary {
				t.Errorf("%s, before request %d: the target follows %s, want %s alone", name, at, got, pinPrimary)
			}
		}
	}
}

func TestARefreshFollowsTheSourcesMembersUntilACutoverStarts(t *testing.T) {
	s, cfg := pinStore(), &config.Config{PatroniScope: pinScope}
	if err := refreshSourceHosts(context.Background(), s, cfg, pinSources); err != nil {
		t.Fatal(err)
	}
	if got := followedHost(t, s); got != "10.0.0.1,10.0.0.2,10.0.0.9" {
		t.Fatalf("the target follows %s", got)
	}
}

func TestAnUnfollowedPinGivesTheHostListBack(t *testing.T) {
	s, cfg := pinStore(), &config.Config{PatroniScope: pinScope, MoveFromIPs: pinSources}
	if err := pinToSourcePrimary(s, cfg, moveRecord{SourcePrimary: pinPrimary}); err != nil {
		t.Fatal(err)
	}
	unpin(s, cfg, moveRecord{Step: moveStepPinning, SourcePrimary: pinPrimary})
	if got := followedHost(t, s); got != "10.0.0.1,10.0.0.2,10.0.0.9" {
		t.Fatalf("the target follows %s", got)
	}
	rec, err := readMoveRecord(context.Background(), s, pinScope)
	if err != nil || rec.Step != moveStepAborted {
		t.Fatalf("%+v %v", rec, err)
	}
}
