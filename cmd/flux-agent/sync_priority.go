package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/patroni"
)

// A synchronous commit waits one round trip to the synchronous standby, and
// Patroni chooses that standby by each replica's sync_priority tag (highest
// first), otherwise keeping whichever replica already holds the role however
// far away it is. Each replica sets its own priority from its round trip to
// the current primary, so the nearest healthy replica is preferred.

// syncPriorityBucket is the RTT step between priorities.
const syncPriorityBucket = 10 * time.Millisecond

// syncPriorityHysteresis is how far the priority must move before the tag is
// rewritten, so jitter does not move the synchronous standby back and forth.
const syncPriorityHysteresis = 2

// syncPriority falls with the round trip to the primary, by 10 ms buckets; a
// replica the primary cannot be measured from gets the lowest priority, 1.
func syncPriority(rtt time.Duration, measured bool) int {
	if !measured {
		return 1
	}
	p := 1000 - int(rtt/syncPriorityBucket)
	if p < 2 {
		p = 2
	}
	return p
}

func syncPriorityChanged(current, next int) bool {
	d := current - next
	if d < 0 {
		d = -d
	}
	return d >= syncPriorityHysteresis
}

// medianConnectTime is the median time to open a TCP connection to addr over
// samples attempts; ok is false when fewer than half succeed.
func medianConnectTime(ctx context.Context, addr string, samples int) (time.Duration, bool) {
	var times []time.Duration
	dialer := net.Dialer{Timeout: 2 * time.Second}
	for i := 0; i < samples; i++ {
		start := time.Now()
		conn, err := dialer.DialContext(ctx, "tcp", addr)
		if err != nil {
			continue
		}
		times = append(times, time.Since(start))
		_ = conn.Close()
	}
	if len(times)*2 < samples {
		return 0, false
	}
	sort.Slice(times, func(i, j int) bool { return times[i] < times[j] })
	return times[len(times)/2], true
}

// setPatroniTag rewrites one tag in patroni.yml's tags section, reporting
// whether the file changed.
func setPatroniTag(path, key, value string) (bool, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return false, err
	}
	lines := strings.Split(string(data), "\n")
	inTags, changed, found := false, false, false
	for i, line := range lines {
		trimmed := strings.TrimSpace(line)
		if !strings.HasPrefix(line, " ") && trimmed != "" {
			inTags = trimmed == "tags:"
			continue
		}
		if inTags && strings.HasPrefix(trimmed, key+":") {
			found = true
			want := "  " + key + ": " + value
			if line != want {
				lines[i], changed = want, true
			}
		}
	}
	if !found {
		return false, fmt.Errorf("%s has no tags.%s", path, key)
	}
	if !changed {
		return false, nil
	}
	return true, atomicWrite(path, []byte(strings.Join(lines, "\n")))
}

func readPatroniTag(path, key string) (string, bool) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", false
	}
	inTags := false
	for _, line := range strings.Split(string(data), "\n") {
		trimmed := strings.TrimSpace(line)
		if !strings.HasPrefix(line, " ") && trimmed != "" {
			inTags = trimmed == "tags:"
			continue
		}
		if inTags && strings.HasPrefix(trimmed, key+":") {
			return strings.TrimSpace(strings.TrimPrefix(trimmed, key+":")), true
		}
	}
	return "", false
}

// reloadPatroni has supervisord signal Patroni to reload its configuration.
func reloadPatroni() {
	supervisorctl("signal", "HUP", "patroni")
}

// reconcileSyncPriority measures this replica's round trip to the primary and
// sets its sync_priority tag when it has moved by the hysteresis.
func reconcileSyncPriority(cfg *config.Config, patroniYAML string) {
	pc := patroni.New(cfg.SSLEnabled, cfg.PatroniAPIPort)
	defer pc.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	info, err := pc.Cluster(ctx, "127.0.0.1")
	if err != nil {
		return
	}
	var primary *patroni.ClusterMember
	for i, m := range info.Members {
		if m.Role == "leader" || m.Role == "promoted" {
			primary = &info.Members[i]
		}
	}
	if primary == nil || primary.Name == cfg.MyName || primary.Host == "" {
		return
	}
	rtt, ok := medianConnectTime(ctx, net.JoinHostPort(primary.Host, strconv.Itoa(primary.Port)), 5)
	next := syncPriority(rtt, ok)
	current, _ := readPatroniTag(patroniYAML, "sync_priority")
	if n, err := strconv.Atoi(current); err == nil && !syncPriorityChanged(n, next) {
		return
	}
	changed, err := setPatroniTag(patroniYAML, "sync_priority", strconv.Itoa(next))
	if err != nil {
		pkglog.Warnf("sync priority: %v", err)
		return
	}
	if changed {
		pkglog.Infof("sync priority %d (round trip to %s: %v, measured %v)", next, primary.Name, rtt.Round(time.Millisecond), ok)
		reloadPatroni()
	}
}
