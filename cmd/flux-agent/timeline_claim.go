package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strconv"

	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	"github.com/RunOnFlux/flux-pg-cluster/internal/files"
)

// A promotion takes findNewestTimeLine(target) + 1, and findNewestTimeLine
// probes N+1.history, N+2.history, ... until one is missing, falling back to
// pg_wal when restore_command finds nothing. A member that promoted and went
// away before any peer held its history file leaves its timeline ID free to
// be chosen again: two branches with one ID, which pg_rewind cannot see. So
// before it promotes, a member writes a history file for every timeline ID
// known for its cluster and claims the next one in etcd.

// timelineStore is the part of etcd a promotion reads and claims in.
type timelineStore interface {
	GetPrefix(prefix string) (map[string]string, error)
	GetPrefixRevisions(prefix string) (map[string]etcdmgr.RevisionedValue, error)
	KeyHistory(key string, fromRev int64) ([]etcdmgr.KeyEvent, error)
	Get(key string) (string, error)
	CreateIfAbsent(key, value string) error
}

// maxTimelineClaims bounds how many IDs a promotion tries when other members
// claim them first.
const maxTimelineClaims = 16

func timelineClaimPrefix(scope, systemID string) string {
	return "/flux-pg/" + scope + "/timeline/" + systemID + "/"
}

// highestTimelineKnown is the highest timeline ID in the claims (keyed by
// ID), Patroni's history (each row names the timeline switched from, so the
// row made the next one) and the members' keys.
func highestTimelineKnown(claims map[string]string, history string, members []string) uint32 {
	highest := uint32(1)
	raise := func(t uint64) {
		if t > uint64(highest) && t < 1<<32 {
			highest = uint32(t)
		}
	}
	for k := range claims {
		if t, err := strconv.ParseUint(path.Base(k), 10, 32); err == nil {
			raise(t)
		}
	}
	var rows [][]any
	if json.Unmarshal([]byte(history), &rows) == nil {
		for _, r := range rows {
			if len(r) > 0 {
				if f, ok := r[0].(float64); ok && f >= 1 {
					raise(uint64(f) + 1)
				}
			}
		}
	}
	for _, m := range members {
		var mk struct {
			Timeline uint64 `json:"timeline"`
		}
		if json.Unmarshal([]byte(m), &mk) == nil {
			raise(mk.Timeline)
		}
	}
	return highest
}

// timelinePlaceholder is the history file written for a timeline ID taken
// elsewhere. Only its existence matters to the promotion. It forks from
// timeline 1 at 0/0, so a standby that rescans for a newer timeline before it
// promotes rejects it (its own timeline is no ancestor, or the fork lies
// before its replay position) and never follows it.
func timelinePlaceholder(tli uint32) string {
	return fmt.Sprintf("1\t0/0\tflux-agent: timeline %d is taken by another member\n", tli)
}

// writeTimelinePlaceholders writes into walDir a history file for every
// timeline ID from 2 to upTo that neither walDir nor archiveDir holds, and
// returns the IDs written. An existing file is never replaced.
func writeTimelinePlaceholders(walDir, archiveDir string, upTo uint32) ([]uint32, error) {
	var written []uint32
	for tli := uint32(2); tli <= upTo; tli++ {
		name := fmt.Sprintf("%08X.history", tli)
		if files.Exists(filepath.Join(walDir, name)) || archiveDir != "" && files.Exists(filepath.Join(archiveDir, name)) {
			continue
		}
		dst := filepath.Join(walDir, name)
		tmp := dst + ".flux-tmp"
		if err := os.WriteFile(tmp, []byte(timelinePlaceholder(tli)), 0o600); err != nil {
			return written, err
		}
		if err := syncPath(tmp); err != nil {
			_ = os.Remove(tmp)
			return written, err
		}
		// Nothing else writes a history file into pg_wal before the promotion, so the check above holds.
		if err := os.Rename(tmp, dst); err != nil {
			_ = os.Remove(tmp)
			return written, err
		}
		written = append(written, tli)
	}
	if len(written) > 0 {
		if err := syncPath(walDir); err != nil {
			return written, err
		}
	}
	return written, nil
}

func syncPath(p string) error {
	f, err := os.Open(p)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

// claimTimeline makes sure this member's promotion takes a timeline ID no
// other promotion took or takes: it writes a history file for every ID known
// for the cluster, then claims the next one, moving past any claimed first.
// It returns the ID claimed; an error refuses the promotion.
func claimTimeline(st timelineStore, scope, systemID, member, walDir, archiveDir string) (uint32, error) {
	prefix := timelineClaimPrefix(scope, systemID)
	revisioned, err := st.GetPrefixRevisions(prefix)
	if err != nil {
		return 0, fmt.Errorf("read timeline claims: %w", err)
	}
	claims := make(map[string]string, len(revisioned))
	for k, v := range revisioned {
		claims[k] = v.Value
	}
	history, err := st.Get("/patroni/" + scope + "/history")
	if err != nil {
		return 0, fmt.Errorf("read Patroni history: %w", err)
	}
	memberKeys, err := st.GetPrefix("/patroni/" + scope + "/members/")
	if err != nil {
		return 0, fmt.Errorf("read member keys: %w", err)
	}
	members := make([]string, 0, len(memberKeys))
	for _, v := range memberKeys {
		members = append(members, v)
	}
	known := highestTimelineKnown(claims, history, members)
	// Members of an earlier image claim nothing, but each of their promotions took the leader key first.
	base, from, holder := known, int64(1), ""
	for k, v := range revisioned {
		if t, err := strconv.ParseUint(path.Base(k), 10, 32); err == nil && uint32(t) >= base && v.ModRev >= from {
			base, from, holder = uint32(t), v.ModRev, v.Value
		}
	}
	events, err := st.KeyHistory("/patroni/"+scope+"/leader", from)
	if err != nil {
		return 0, fmt.Errorf("read the leader key's history: %w", err)
	}
	if implied := base + leaderChanges(events, holder, member); implied > known {
		known = implied
	}
	for i := 0; i < maxTimelineClaims; i++ {
		if _, err := writeTimelinePlaceholders(walDir, archiveDir, known); err != nil {
			return 0, fmt.Errorf("write history files: %w", err)
		}
		next := known + 1
		err := st.CreateIfAbsent(prefix+strconv.FormatUint(uint64(next), 10), member)
		if err == nil {
			return next, nil
		}
		if !errors.Is(err, etcdmgr.ErrExists) {
			return 0, fmt.Errorf("claim timeline %d: %w", next, err)
		}
		known = next
	}
	return 0, fmt.Errorf("every timeline up to %d was claimed first", known)
}

// leaderChanges counts the changes of holder in the leader key's history,
// starting from holder ("" when unknown: the first holder then counts), and
// leaves out a final acquisition by member, which has taken no timeline yet.
func leaderChanges(events []etcdmgr.KeyEvent, holder, member string) uint32 {
	var puts []string
	for _, e := range events {
		if !e.Delete {
			puts = append(puts, e.Value)
		}
	}
	if n := len(puts); n > 0 && puts[n-1] == member {
		puts = puts[:n-1]
	}
	var changes uint32
	for _, p := range puts {
		if p != holder {
			changes++
			holder = p
		}
	}
	return changes
}

// etcdTimelines reads and claims through a member's etcd client.
type etcdTimelines struct {
	ec  *etcdmgr.Client
	ctx context.Context
}

func (e etcdTimelines) GetPrefix(prefix string) (map[string]string, error) {
	return e.ec.GetPrefix(e.ctx, prefix)
}
func (e etcdTimelines) GetPrefixRevisions(prefix string) (map[string]etcdmgr.RevisionedValue, error) {
	return e.ec.GetPrefixRevisions(e.ctx, prefix)
}

func (e etcdTimelines) KeyHistory(key string, fromRev int64) ([]etcdmgr.KeyEvent, error) {
	return e.ec.KeyHistory(e.ctx, key, fromRev)
}

func (e etcdTimelines) Get(key string) (string, error) { return e.ec.Get(e.ctx, key) }
func (e etcdTimelines) CreateIfAbsent(key, value string) error {
	return e.ec.CreateIfAbsent(e.ctx, key, value)
}
