package main

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/patroni"
	"github.com/RunOnFlux/flux-pg-cluster/internal/pg"
)

// A primary's timeline leaves the WAL segment it began in as soon as it is
// promoted, so no two timeline switches share a segment.
//
// A walsender serves the end of a historic timeline from that segment of the
// next timeline only, one timeline ahead (walsender.c WalSndSegmentOpen), and
// with archiving on a promotion renames the old timeline's last segment to
// .partial. Two switches in one segment would leave a replica still on the
// first timeline asking for a file no member holds. The switch also completes
// the new timeline's first segment, so it is archived at once.

// timelineSwitchWait bounds how long the role-change callback waits for a
// promoted PostgreSQL to leave recovery.
const timelineSwitchWait = 60 * time.Second

// historySwitchLSN returns the LSN at which the timeline described by a
// timeline history file began: the switch point on its last entry.
func historySwitchLSN(history string) (uint64, error) {
	var last string
	for _, line := range strings.Split(history, "\n") {
		fields := strings.Fields(line)
		if len(fields) >= 2 && !strings.HasPrefix(fields[0], "#") {
			last = fields[1]
		}
	}
	if last == "" {
		return 0, fmt.Errorf("timeline history has no entry")
	}
	at, err := pg.ParseLSN(last)
	return uint64(at), err
}

// timelineStillInFirstSegment reports whether WAL is still being inserted in
// the segment where the current timeline began.
func timelineStillInFirstSegment(insert, began, segmentSize uint64) bool {
	return segmentSize > 0 && insert/segmentSize == began/segmentSize
}

// localSQL runs one statement on this member's PostgreSQL over its socket.
func localSQL(cfg *config.Config, query string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), agentSQLTimeout)
	defer cancel()
	out, err := runAsPostgresContext(ctx, []string{"psql", "-X", "-At", "-v", "ON_ERROR_STOP=1",
		"-h", "/var/run/postgresql", "-p", strconv.Itoa(cfg.PostgresPort), "-d", "postgres", "-c", query})
	if err != nil {
		return "", fmt.Errorf("%w: %s", err, strings.TrimSpace(string(out)))
	}
	return strings.TrimSpace(string(out)), nil
}

// switchOutOfTimelineStart switches this primary to a new WAL segment when its
// timeline is still in the segment it began in. It reports whether PostgreSQL
// was still in recovery, in which case nothing was checked.
func switchOutOfTimelineStart(cfg *config.Config) (inRecovery bool, err error) {
	row, err := localSQL(cfg, "SELECT pg_is_in_recovery(), CASE WHEN pg_is_in_recovery() THEN '' ELSE "+
		"pg_walfile_name(pg_current_wal_insert_lsn()) || ' ' || pg_current_wal_insert_lsn()::text END, "+
		"(SELECT setting FROM pg_settings WHERE name = 'wal_segment_size')")
	if err != nil {
		return false, err
	}
	fields := strings.Split(row, "|")
	if len(fields) != 3 {
		return false, fmt.Errorf("unexpected row %q", row)
	}
	if fields[0] == "t" {
		return true, nil
	}
	wal := strings.Fields(fields[1])
	if len(wal) != 2 || len(wal[0]) < 8 {
		return false, fmt.Errorf("unexpected WAL position %q", fields[1])
	}
	timeline := wal[0][:8]
	if timeline == "00000001" {
		return false, nil
	}
	insert, err := pg.ParseLSN(wal[1])
	if err != nil {
		return false, err
	}
	segmentSize, err := strconv.ParseUint(fields[2], 10, 64)
	if err != nil {
		return false, fmt.Errorf("wal_segment_size %q: %w", fields[2], err)
	}
	history, err := localSQL(cfg, fmt.Sprintf("SELECT pg_read_file('pg_wal/%s.history')", timeline))
	if err != nil {
		return false, err
	}
	began, err := historySwitchLSN(history)
	if err != nil {
		return false, err
	}
	if !timelineStillInFirstSegment(uint64(insert), began, segmentSize) {
		return false, nil
	}
	if _, err := localSQL(cfg, "SELECT pg_switch_wal()"); err != nil {
		return false, err
	}
	pkglog.Infof("timeline %s began at %X/%X in the segment it is writing; switched to a new WAL segment",
		strings.TrimLeft(timeline, "0"), began>>32, uint32(began))
	return false, nil
}

// runOnRoleChange is Patroni's on_role_change callback (action, role, scope).
// On becoming primary it waits for PostgreSQL to leave recovery and switches
// out of the timeline's first segment, then moves etcd's leadership off this
// member if it leads. The daemon repeats both every cycle, so a callback
// Patroni cuts short loses nothing.
func runOnRoleChange(args []string) {
	if len(args) < 2 || (args[1] != "primary" && args[1] != "master") {
		return
	}
	cfg := config.FromEnv()
	if err := config.LoadClusterEnv(cfg); err != nil {
		pkglog.Warnf("on_role_change: cannot load %s: %v", config.ClusterEnvFile, err)
	}
	// A new primary hands etcd's leadership away as soon as it leads, not only
	// at the daemon's next reconcile.
	defer moveEtcdLeaderOffPrimary(cfg, localEtcd(cfg))
	deadline := time.Now().Add(timelineSwitchWait)
	for {
		inRecovery, err := switchOutOfTimelineStart(cfg)
		if err == nil && !inRecovery {
			return
		}
		if time.Now().After(deadline) {
			if err != nil {
				pkglog.Warnf("on_role_change: %v", err)
			} else {
				pkglog.Warnf("on_role_change: PostgreSQL still in recovery after %s", timelineSwitchWait)
			}
			return
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// reconcileTimelineSegment is the daemon's pass of the same rule, on a member
// its Patroni reports primary.
func reconcileTimelineSegment(cfg *config.Config) {
	pc := patroni.New(cfg.SSLEnabled, cfg.PatroniAPIPort)
	defer pc.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	info, err := pc.GetInfo(ctx, "127.0.0.1")
	if err != nil || (info.Role != "primary" && info.Role != "master") {
		return
	}
	if _, err := switchOutOfTimelineStart(cfg); err != nil {
		pkglog.Warnf("timeline segment check: %v", err)
	}
}
