package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
)

func TestHighestTimelineKnownCountsEverySource(t *testing.T) {
	claims := map[string]string{"/flux-pg/s/timeline/7/3": "node-a", "/flux-pg/s/timeline/7/5": "node-b"}
	// Patroni's history rows name the timeline switched from: [4, ...] made timeline 5, [6, ...] timeline 7.
	history := `[[1,100,"no recovery target specified","2026-12-20T09:11:42+00:00","n2"],[6,4000,"r","t","n3"]]`
	members := []string{`{"role":"replica","timeline":4}`, `{"role":"primary","timeline":6}`, `not json`}
	if got := highestTimelineKnown(claims, history, members); got != 7 {
		t.Fatalf("highest %d, want 7 (from the history row switching from 6)", got)
	}
	if got := highestTimelineKnown(nil, "", []string{`{"timeline":9}`}); got != 9 {
		t.Fatalf("highest %d from a member key alone, want 9", got)
	}
	if got := highestTimelineKnown(nil, "", nil); got != 1 {
		t.Fatalf("highest %d with nothing known, want 1", got)
	}
}

func TestPlaceholdersAreWrittenOnlyForMissingHistories(t *testing.T) {
	walDir, archive := t.TempDir(), t.TempDir()
	os.WriteFile(filepath.Join(walDir, "00000002.history"), []byte("1\t0/3000000\treal\n"), 0o600)
	os.WriteFile(filepath.Join(archive, "00000003.history"), []byte("real"), 0o600)
	written, err := writeTimelinePlaceholders(walDir, archive, 5)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(written, []uint32{4, 5}) {
		t.Fatalf("wrote %v, want 4 and 5 (2 is in pg_wal, 3 in the archive)", written)
	}
	if b, _ := os.ReadFile(filepath.Join(walDir, "00000002.history")); string(b) != "1\t0/3000000\treal\n" {
		t.Fatalf("an existing history file was overwritten: %q", b)
	}
	b, err := os.ReadFile(filepath.Join(walDir, "00000004.history"))
	if err != nil || !strings.HasPrefix(string(b), "1\t0/0\t") {
		t.Fatalf("placeholder %q (%v): want one line forking from timeline 1 at 0/0", b, err)
	}
	entries, _ := os.ReadDir(walDir)
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	sort.Strings(names)
	if !reflect.DeepEqual(names, []string{"00000002.history", "00000004.history", "00000005.history"}) {
		t.Fatalf("pg_wal holds %v: no temporary file may stay", names)
	}
}

// fakeTimelines is the etcd a promotion reads and claims in.
type fakeTimelines struct {
	revs           map[string]int64   // each claim's revision
	leader         []etcdmgr.KeyEvent // the leader key's history
	histErr        bool
	from           int64
	keys           map[string]string
	failGet        bool
	failClaimsRead bool
	creates        []string
	takenNow       map[string]bool // created by another member just before this one asks
}

func (f *fakeTimelines) GetPrefix(prefix string) (map[string]string, error) {
	if f.failGet || f.failClaimsRead && strings.HasPrefix(prefix, "/flux-pg/") {
		return nil, errors.New("etcd does not answer")
	}
	out := map[string]string{}
	for k, v := range f.keys {
		if strings.HasPrefix(k, prefix) {
			out[k] = v
		}
	}
	return out, nil
}

func (f *fakeTimelines) GetPrefixRevisions(prefix string) (map[string]etcdmgr.RevisionedValue, error) {
	kv, err := f.GetPrefix(prefix)
	if err != nil {
		return nil, err
	}
	out := map[string]etcdmgr.RevisionedValue{}
	for k, v := range kv {
		out[k] = etcdmgr.RevisionedValue{Value: v, ModRev: f.revs[k]}
	}
	return out, nil
}

func (f *fakeTimelines) KeyHistory(key string, fromRev int64) ([]etcdmgr.KeyEvent, error) {
	if f.histErr {
		return nil, errors.New("etcd does not answer")
	}
	f.from = fromRev
	var out []etcdmgr.KeyEvent
	for _, e := range f.leader {
		if e.Rev >= fromRev {
			out = append(out, e)
		}
	}
	return out, nil
}

func (f *fakeTimelines) Get(key string) (string, error) {
	if f.failGet {
		return "", errors.New("etcd does not answer")
	}
	return f.keys[key], nil
}

func (f *fakeTimelines) CreateIfAbsent(key, value string) error {
	f.creates = append(f.creates, key)
	if f.takenNow[key] {
		f.keys[key] = "node-x"
		delete(f.takenNow, key)
	}
	if _, ok := f.keys[key]; ok {
		return fmt.Errorf("%s: %w", key, etcdmgr.ErrExists)
	}
	f.keys[key] = value
	return nil
}

func TestAPromotionClaimsTheNextTimelineAboveEveryKnownOne(t *testing.T) {
	walDir, archive := t.TempDir(), t.TempDir()
	f := &fakeTimelines{keys: map[string]string{
		"/flux-pg/s/timeline/7/3":   "node-a",
		"/patroni/s/history":        `[[3,4000,"r","t","node-c"]]`,
		"/patroni/s/members/node-c": `{"timeline":4}`,
	}}
	tli, err := claimTimeline(f, "s", "7", "node-b", walDir, archive)
	if err != nil || tli != 5 {
		t.Fatalf("claimed %d (%v), want 5", tli, err)
	}
	if f.keys["/flux-pg/s/timeline/7/5"] != "node-b" {
		t.Fatalf("claim not recorded: %v", f.keys)
	}
	for _, n := range []string{"00000002.history", "00000003.history", "00000004.history"} {
		if _, err := os.Stat(filepath.Join(walDir, n)); err != nil {
			t.Fatalf("%s not written: PostgreSQL would stop probing below 5", n)
		}
	}
}

func TestAClaimTakenFirstIsSkipped(t *testing.T) {
	walDir, archive := t.TempDir(), t.TempDir()
	f := &fakeTimelines{keys: map[string]string{"/flux-pg/s/timeline/7/2": "node-a"},
		takenNow: map[string]bool{"/flux-pg/s/timeline/7/3": true}}
	tli, err := claimTimeline(f, "s", "7", "node-b", walDir, archive)
	if err != nil || tli != 4 {
		t.Fatalf("claimed %d (%v), want 4 after 3 was taken first", tli, err)
	}
	if _, err := os.Stat(filepath.Join(walDir, "00000003.history")); err != nil {
		t.Fatal("no history file for the timeline another member took: PostgreSQL would choose it")
	}
}

func TestAPromotionIsRefusedWithoutEtcd(t *testing.T) {
	f := &fakeTimelines{keys: map[string]string{}, failGet: true}
	if _, err := claimTimeline(f, "s", "7", "node-b", t.TempDir(), t.TempDir()); err == nil {
		t.Fatal("claimed a timeline without reading what is known")
	}
}

func TestAClaimAloneSetsTheNextTimeline(t *testing.T) {
	f := &fakeTimelines{keys: map[string]string{"/flux-pg/s/timeline/7/9": "node-a"}}
	tli, err := claimTimeline(f, "s", "7", "node-b", t.TempDir(), t.TempDir())
	if err != nil || tli != 10 || len(f.creates) != 1 {
		t.Fatalf("claimed %d after %d tries (%v), want 10 at once", tli, len(f.creates), err)
	}
}

func TestAPromotionIsRefusedWhenTheClaimsCannotBeRead(t *testing.T) {
	f := &fakeTimelines{keys: map[string]string{}, failClaimsRead: true}
	if _, err := claimTimeline(f, "s", "7", "node-b", t.TempDir(), t.TempDir()); err == nil {
		t.Fatal("claimed a timeline without reading the claims")
	}
}

func put(rev int64, holder string) etcdmgr.KeyEvent { return etcdmgr.KeyEvent{Rev: rev, Value: holder} }

func TestAPromotionCountsLeadersAnEarlierImageLeftNoClaimFor(t *testing.T) {
	// K17: node3 (an earlier image, no claim) took the key and timeline 4, and went within seconds; the history
	// and member keys still show 3. The key went node1, node2, node3, then node2 again (this promotion).
	f := &fakeTimelines{keys: map[string]string{
		"/patroni/s/history":        `[[2,4000,"r","t","node2"]]`,
		"/patroni/s/members/node-2": `{"timeline":3}`,
	}, leader: []etcdmgr.KeyEvent{put(10, "node1"), {Rev: 20, Delete: true}, put(21, "node2"), {Rev: 30, Delete: true},
		put(31, "node3"), {Rev: 40, Delete: true}, put(41, "node2")}}
	tli, err := claimTimeline(f, "s", "7", "node2", t.TempDir(), t.TempDir())
	if err != nil || tli < 5 {
		t.Fatalf("claimed %d (%v): node3's timeline 4 must count as taken", tli, err)
	}
	// Without a claim the first holder counts too: its timeline may be missing from what is otherwise known.
	if tli != 7 || f.from != 1 {
		t.Fatalf("claimed %d replaying from %d: want 3 + node1, node2, node3 (this member's own acquisition left out) + 1 = 7, from the start", tli, f.from)
	}
}

func TestAPromotionCountsLeadersSinceTheLatestClaim(t *testing.T) {
	f := &fakeTimelines{keys: map[string]string{"/flux-pg/s/timeline/7/5": "node1"},
		revs: map[string]int64{"/flux-pg/s/timeline/7/5": 100},
		leader: []etcdmgr.KeyEvent{put(90, "node1"), put(101, "node1"), {Rev: 110, Delete: true}, put(111, "node3"),
			{Rev: 120, Delete: true}, put(121, "node2")}}
	tli, err := claimTimeline(f, "s", "7", "node2", t.TempDir(), t.TempDir())
	if err != nil || tli != 7 || f.from != 100 {
		t.Fatalf("claimed %d replaying from %d (%v): want 5 + node3 + 1 = 7, from the claim's revision", tli, f.from, err)
	}
}

func TestAPromotionRefusesWithoutTheLeaderHistory(t *testing.T) {
	f := &fakeTimelines{keys: map[string]string{}, histErr: true}
	if _, err := claimTimeline(f, "s", "7", "node2", t.TempDir(), t.TempDir()); err == nil {
		t.Fatal("claimed a timeline without the leader key's history")
	}
}
