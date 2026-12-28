package move

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	"github.com/RunOnFlux/flux-pg-cluster/internal/keys"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
	"github.com/RunOnFlux/flux-pg-cluster/internal/pg"
	"github.com/RunOnFlux/flux-pg-cluster/internal/settings"
	"github.com/RunOnFlux/flux-pg-cluster/internal/wal"
)

// Budgets of the cutover's waits: each longer than what it waits for.
const (
	movePinBudget      = 5 * time.Minute  // the standby leader reconnects to one host
	moveDemoteBudget   = 3 * time.Minute  // Patroni demotes the source with a fast shutdown
	moveCatchUpBudget  = 10 * time.Minute // the target replays the source's last WAL
	movePromoteBudget  = 3 * time.Minute  // Patroni promotes the standby leader
	moveCutoverPollGap = 2 * time.Second
)

// sourceEtcdSSLOpts reaches the source's etcd with the client certificate
// derived from the shared passphrase and the source's name.
func sourceEtcdSSLOpts(cfg *config.Config) []string {
	if !cfg.TLSEnabled {
		return nil
	}
	return []string{"--cert=" + paths.SourceCerts + "/etcd/client.crt", "--key=" + paths.SourceCerts + "/etcd/client.key",
		"--cacert=" + paths.SourceCerts + "/ca/ca.crt"}
}

// moveCutover holds what one cutover run works with.
type moveCutover struct {
	cfg      *config.Config
	src      config.MoveSource
	local    *etcdmgr.Client
	source   *etcdmgr.Client
	srcScope string
	targets  []string
}

// moveStore is where a target keeps its move record, beside Patroni's config.
type moveStore interface {
	settings.PatroniConfigStore
	Get(ctx context.Context, key string) (string, error)
	Set(ctx context.Context, key, value string) error
}

func writeMoveRecord(st moveStore, scope string, rec moveRecord) error {
	rec.At = time.Now().UTC().Format(time.RFC3339)
	b, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return st.Set(ctx, keys.Move(scope), string(b))
}

func readMoveRecord(ctx context.Context, st moveStore, scope string) (moveRecord, error) {
	raw, err := st.Get(ctx, keys.Move(scope))
	var rec moveRecord
	if err != nil || strings.TrimSpace(raw) == "" {
		return rec, err
	}
	return rec, json.Unmarshal([]byte(raw), &rec)
}

func (m *moveCutover) record(rec moveRecord) error {
	return writeMoveRecord(m.local, m.cfg.PatroniScope, rec)
}

func (m *moveCutover) readRecord() (moveRecord, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return readMoveRecord(ctx, m.local, m.cfg.PatroniScope)
}

// pinToSourcePrimary has the target follow rec.SourcePrimary alone. The record
// comes first: refreshSourceHosts, which every member's agent runs, reads it
// after the config and then leaves the host.
func pinToSourcePrimary(st moveStore, cfg *config.Config, rec moveRecord) error {
	rec.Step = moveStepPinning
	if err := writeMoveRecord(st, cfg.PatroniScope, rec); err != nil {
		return err
	}
	return editConfig(st, cfg.PatroniScope, func(raw string) (string, bool, error) { return withStandbyHost(raw, rec.SourcePrimary) })
}

// unpin has the target follow any of the source's members again and records
// the cutover as aborted.
func unpin(st moveStore, cfg *config.Config, rec moveRecord) {
	hosts := strings.Join(cfg.MoveFromIPs, ",")
	_ = editConfig(st, cfg.PatroniScope, func(raw string) (string, bool, error) { return withStandbyHost(raw, hosts) })
	rec.Step = moveStepAborted
	_ = writeMoveRecord(st, cfg.PatroniScope, rec)
}

// editConfig applies edit to a cluster's Patroni config, revision compared.
func editConfig(st settings.PatroniConfigStore, scope string, edit func(string) (string, bool, error)) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, err := settings.UpdatePatroniConfig(ctx, st, keys.PatroniConfig(scope), edit)
	return err
}

// sourcePrimary is the source member that runs as primary, or "".
func (m *moveCutover) sourcePrimary() string {
	for _, ip := range m.cfg.MoveFromIPs {
		if out, err := member.SourceSQL(m.cfg, m.src, ip, "SELECT NOT pg_is_in_recovery()"); err == nil && out == "t" {
			return ip
		}
	}
	return ""
}

// standbyLeader is the target member streaming from host, or "" (host "" for any source member).
func (m *moveCutover) standbyLeader(host string) string {
	for _, ip := range m.targets {
		out, err := member.PeerSQL(m.cfg, ip, "SELECT coalesce((SELECT sender_host FROM pg_stat_wal_receiver WHERE status = 'streaming'), '')")
		out = strings.TrimSpace(out)
		if err == nil && out != "" && (out == host || host == "" && slices.Contains(m.cfg.MoveFromIPs, out)) {
			return ip
		}
	}
	return ""
}

func waitFor(budget time.Duration, what string, done func() bool) error {
	deadline := time.Now().Add(budget)
	for time.Now().Before(deadline) {
		if done() {
			return nil
		}
		time.Sleep(moveCutoverPollGap)
	}
	return fmt.Errorf("%s: not within %s", what, budget)
}

// RunMoveCutover is the owner's cutover from the source to this cluster. It
// takes over only once this cluster has replayed every write the demoted
// source acknowledged; otherwise it gives the source back its writes.
func RunMoveCutover(args []string) {
	params := moveCloneArgs(args)
	cfg, err := member.Load()
	if err != nil {
		pkglog.Fatalf("cutover config: %v", err)
	}
	if params["confirm"] != cfg.AppName {
		pkglog.Fatalf("move-cutover --confirm=%s: confirm with this app's name", cfg.AppName)
	}
	src, moving, err := cfg.MoveSource()
	if err != nil || !moving {
		pkglog.Fatalf("this app moves from no other: %v", err)
	}
	m := &moveCutover{cfg: cfg, src: src,
		local: member.Etcd(cfg)}
	if cfg.MoveFromIPs, err = member.DiscoverAppIPs(cfg, src.App); err != nil {
		pkglog.Fatalf("the source's members: %v", err)
	}
	if m.targets, err = member.DiscoverClusterIPs(cfg); err != nil {
		pkglog.Fatalf("this cluster's members: %v", err)
	}
	for _, ip := range cfg.MoveFromIPs {
		c := etcdmgr.New(fmt.Sprintf("%s://%s:%d", cfg.EtcdProtocol(), ip, src.EtcdPort), sourceEtcdSSLOpts(cfg))
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		held, err := c.GetPrefix(ctx, keys.PatroniRoot)
		cancel()
		if err == nil {
			if m.srcScope, err = sourceScopeFromKeys(held); err != nil {
				pkglog.Fatalf("%v", err)
			}
			m.source = c
			break
		}
	}
	if m.source == nil {
		pkglog.Fatalf("no etcd member of %s answered", src.App)
	}
	if err := m.run(); err != nil {
		pkglog.Fatalf("MOVE CUTOVER: %v", err)
	}
	pkglog.Infof("MOVE CUTOVER done: %s took over from %s", cfg.AppName, src.App)
	os.Exit(0)
}

func (m *moveCutover) run() error {
	rec, err := m.readRecord()
	if err != nil {
		return fmt.Errorf("read the move record: %w", err)
	}
	if rec.Step == moveStepDone {
		return nil
	}
	if !moveStepReached(rec, moveStepPinned) {
		if rec.SourcePrimary = m.sourcePrimary(); rec.SourcePrimary == "" {
			return fmt.Errorf("the source has no primary to take over from")
		}
		host := rec.SourcePrimary
		if err := pinToSourcePrimary(m.local, m.cfg, rec); err != nil {
			return fmt.Errorf("pin the standby leader to %s: %w", host, err)
		}
		if err := waitFor(movePinBudget, "the standby leader streaming from "+host, func() bool { return m.standbyLeader(host) != "" }); err != nil {
			unpin(m.local, m.cfg, rec)
			return err
		}
		rec.Step = moveStepPinned
		if err := m.record(rec); err != nil {
			return err
		}
		pkglog.Infof("MOVE CUTOVER: following %s alone", host)
	}
	if !moveStepReached(rec, moveStepClaimed) {
		if err := m.copyTimelineClaim(rec.SourcePrimary); err != nil {
			return fmt.Errorf("copy the source's timeline claims: %w", err)
		}
		rec.Step = moveStepClaimed
		if err := m.record(rec); err != nil {
			return err
		}
	}
	if !moveStepReached(rec, moveStepDemoted) {
		targets, port, name := m.targets, m.cfg.HostPostgresPort, "flux-moved-"+m.src.App
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		err := m.source.Set(ctx, keys.MovedTo(m.srcScope),
			movedToValue(m.cfg.AppName, m.cfg.HostPostgresPort, m.cfg.HostPatroniAPIPort, m.cfg.HostEtcdClientPort, m.cfg.HostProxyPort))
		cancel()
		if err != nil {
			return fmt.Errorf("tell the source where it moves: %w", err)
		}
		if err := editConfig(m.source, m.srcScope, func(raw string) (string, bool, error) {
			return withStandbyCluster(raw, targets, port, name)
		}); err != nil {
			return fmt.Errorf("demote the source: %w", err)
		}
		if err := waitFor(moveDemoteBudget, "the source's primary demoted", func() bool {
			out, err := member.SourceSQL(m.cfg, m.src, rec.SourcePrimary, "SELECT pg_is_in_recovery()")
			return err == nil && out == "t"
		}); err != nil {
			return m.abort(rec, err)
		}
		out, err := member.SourceSQL(m.cfg, m.src, rec.SourcePrimary, "SELECT checkpoint_lsn FROM pg_control_checkpoint()")
		if err != nil {
			return m.abort(rec, fmt.Errorf("read the demoted source's checkpoint: %w", err))
		}
		rec.CheckpointLSN, rec.Step = out, moveStepDemoted
		if err := m.record(rec); err != nil {
			return err
		}
		pkglog.Infof("MOVE CUTOVER: source demoted; every acknowledged write precedes %s", rec.CheckpointLSN)
	}
	if !moveStepReached(rec, moveStepCaughtUp) {
		var leader string
		if err := waitFor(moveCatchUpBudget, "the target replaying past "+rec.CheckpointLSN, func() bool {
			if leader = m.standbyLeader(rec.SourcePrimary); leader == "" {
				return false
			}
			out, err := member.PeerSQL(m.cfg, leader, "SELECT pg_last_wal_replay_lsn()")
			ok, lsnErr := pg.LSNAtLeast(strings.TrimSpace(out), rec.CheckpointLSN)
			return err == nil && lsnErr == nil && ok
		}); err != nil {
			return m.abort(rec, err)
		}
		rec.Step = moveStepCaughtUp
		if err := m.record(rec); err != nil {
			return err
		}
	}
	if err := editConfig(m.local, m.cfg.PatroniScope, withoutStandbyCluster); err != nil {
		return fmt.Errorf("promote this cluster: %w", err)
	}
	if err := waitFor(movePromoteBudget, "this cluster's primary", func() bool {
		for _, ip := range m.targets {
			if out, err := member.PeerSQL(m.cfg, ip, "SELECT NOT pg_is_in_recovery()"); err == nil && strings.TrimSpace(out) == "t" {
				return true
			}
		}
		return false
	}); err != nil {
		return err
	}
	rec.Step = moveStepDone
	return m.record(rec)
}

// abort gives the source back its writes: before the target took over, a
// demoted source is made a cluster of its own again.
func (m *moveCutover) abort(rec moveRecord, cause error) error {
	if err := editConfig(m.source, m.srcScope, withoutStandbyCluster); err != nil {
		return fmt.Errorf("%v; and the source could not be made writable again: %w", cause, err)
	}
	unpin(m.local, m.cfg, rec)
	return fmt.Errorf("aborted, the source takes writes again: %w", cause)
}

// copyTimelineClaim claims, in this cluster, the highest timeline ID the
// source knows, so this cluster's promotion takes one above every ID the
// source used (README timeline claims).
func (m *moveCutover) copyTimelineClaim(primary string) error {
	sysid, err := member.SourceSQL(m.cfg, m.src, primary, "SELECT system_identifier FROM pg_control_system()")
	if err != nil {
		return err
	}
	current, err := member.SourceSQL(m.cfg, m.src, primary, "SELECT timeline_id FROM pg_control_checkpoint()")
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	claims, err := m.source.GetPrefix(ctx, keys.Timelines(m.srcScope, sysid))
	if err != nil {
		return err
	}
	history, err := m.source.Get(ctx, keys.PatroniHistory(m.srcScope))
	if err != nil {
		return err
	}
	memberKeys, err := m.source.GetPrefix(ctx, keys.PatroniMembers(m.srcScope))
	if err != nil {
		return err
	}
	members := make([]string, 0, len(memberKeys))
	for _, v := range memberKeys {
		members = append(members, v)
	}
	highest := wal.HighestTimelineKnown(claims, history, members)
	if t, err := strconv.ParseUint(strings.TrimSpace(current), 10, 32); err == nil && uint32(t) > highest {
		highest = uint32(t)
	}
	key := keys.Timelines(m.cfg.PatroniScope, sysid) + strconv.FormatUint(uint64(highest), 10)
	if err := m.local.CreateIfAbsent(ctx, key, "moved-from-"+m.src.App); err != nil && !errors.Is(err, etcdmgr.ErrExists) {
		return err
	}
	pkglog.Infof("MOVE CUTOVER: the source knows timelines up to %d; claimed here", highest)
	return nil
}
