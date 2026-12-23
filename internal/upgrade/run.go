package upgrade

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/access"
	"github.com/RunOnFlux/flux-pg-cluster/internal/backup"
	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	"github.com/RunOnFlux/flux-pg-cluster/internal/files"
	"github.com/RunOnFlux/flux-pg-cluster/internal/identity"
	"github.com/RunOnFlux/flux-pg-cluster/internal/keys"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
	"github.com/RunOnFlux/flux-pg-cluster/internal/patronicfg"
	"github.com/RunOnFlux/flux-pg-cluster/internal/pg"
	"github.com/RunOnFlux/flux-pg-cluster/internal/pgdata"
	"github.com/RunOnFlux/flux-pg-cluster/internal/placement"
	"github.com/RunOnFlux/flux-pg-cluster/internal/proc"
	"github.com/RunOnFlux/flux-pg-cluster/internal/settings"
)

// ReconcileMajorUpgrade advertises this member's image, then takes this
// member's next step of a major upgrade. It reports whether an upgrade is in
// flight, when the rest of the daemon's cycle must stand aside.
func ReconcileMajorUpgrade(cfg *config.Config, ec *etcdmgr.Client, links *placement.SharedLinks) bool {
	plan, err := pgdata.CurrentPostgresPlan()
	if err != nil {
		pkglog.Errorf("major upgrade: %v", err)
		return false
	}
	settings.AdvertiseImage(cfg, ec, plan, links.RoundTrips())
	view, raw, err := gatherUpgradeView(cfg, ec, plan)
	if err != nil {
		pkglog.Warnf("major upgrade: %v", err)
		return view.Record != nil && upgradeActive(view.Record)
	}
	act, why := decideUpgrade(view)
	if why != "" && (view.Record != nil || plan.UpgradeTo != "") {
		pkglog.Infof("major upgrade: %s", why)
	}
	if act != actNone {
		pkglog.Section("MAJOR UPGRADE: " + string(act))
		if err := runUpgradeAction(cfg, ec, view, raw, act); err != nil {
			pkglog.Errorf("major upgrade %s: %v", act, err)
		}
	}
	return upgradeActive(view.Record) || act == actBegin
}

func gatherUpgradeView(cfg *config.Config, ec *etcdmgr.Client, plan pgdata.PostgresMajorPlan) (upgradeView, string, error) {
	v := upgradeView{Me: cfg.MyName, Plan: plan, Adverts: map[string]settings.MemberAdvert{}, Acks: map[string]string{}, Now: time.Now().Unix()}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	raw, err := ec.Get(ctx, keys.Upgrade(cfg.PatroniScope))
	if err != nil {
		return v, "", fmt.Errorf("read upgrade record: %w", err)
	}
	if strings.TrimSpace(raw) != "" {
		var r upgradeRecord
		if err := settings.DecodeEtcdJSON(raw, &r); err != nil {
			return v, raw, fmt.Errorf("upgrade record unreadable: %w", err)
		}
		v.Record = &r
	}
	members, err := ec.MemberList(ctx)
	if err != nil {
		return v, raw, err
	}
	for _, m := range members {
		if m.Name == "" || m.IsLearner || m.Unstarted {
			continue
		}
		v.Members = append(v.Members, m.Name)
		if a, err := ec.Get(ctx, keys.Image(cfg.PatroniScope, m.Name)); err == nil && a != "" {
			var adv settings.MemberAdvert
			if settings.DecodeEtcdJSON(a, &adv) == nil {
				v.Adverts[m.Name] = adv
			}
		}
		if a, err := ec.Get(ctx, keys.UpgradeAck(cfg.PatroniScope, m.Name)); err == nil {
			v.Acks[m.Name] = strings.TrimSpace(a)
		}
	}
	pc := member.Patroni(cfg)
	defer pc.Close()
	v.FailoverHeld = !proc.Running(proc.Patroni) || files.Exists(paths.PatroniHeld)
	if info, err := pc.GetInfo(ctx, "127.0.0.1"); err == nil {
		v.Primary = info.State == "running" && (info.Role == "primary" || info.Role == "master")
		v.FailoverHeld = v.FailoverHeld || info.Pause
	}
	if paused, err := settings.PatroniPaused(ctx, cfg, ec); err == nil {
		v.DCSPaused = paused
	} else {
		return v, raw, err
	}
	if v.StandbyCluster, err = settings.PatroniStandbyCluster(ctx, cfg, ec); err != nil {
		return v, raw, err
	}
	if c, err := pc.Cluster(ctx, "127.0.0.1"); err == nil {
		healthy := len(c.Members) == len(v.Members)
		for _, m := range c.Members {
			if m.State != "running" && m.State != "streaming" {
				healthy = false
			}
		}
		v.Healthy = healthy
	}
	if files.Exists(filepath.Join(pgdata.DataDir(), "global", "pg_control")) {
		v.LocalSID, _ = identity.ReadPGSystemID(pgdata.DataDir())
	}
	return v, raw, nil
}

func runUpgradeAction(cfg *config.Config, ec *etcdmgr.Client, v upgradeView, raw string, act upgradeAction) error {
	switch act {
	case actBegin:
		return beginUpgrade(cfg, ec, v, raw)
	case actPause:
		return settings.SetPatroniPause(cfg, ec, true)
	case actAckPaused:
		return setAck(cfg, ec, "paused")
	case actSeal:
		return sealLeader(cfg, ec, v, raw)
	case actStopSelf:
		return stopReplicaAtStopLSN(cfg, ec, *v.Record)
	case actAbort:
		why := fmt.Sprintf("not every replica replayed %s and stopped within %d s", v.Record.StopLSN, stopTimeout)
		for _, m := range v.Members {
			if v.Acks[m] == ackBehind {
				why = fmt.Sprintf("%s cannot replay %s: its PostgreSQL is not running", m, v.Record.StopLSN)
				break
			}
		}
		return setStep(cfg, ec, raw, *v.Record, stepAborted, why)
	case actUpgrade:
		return upgradeLeader(cfg, ec, v, raw)
	case actStartNew:
		return startNewMajor(cfg, ec, v, raw)
	case actRecloneSelf:
		return recloneSelf(cfg, ec, v)
	case actFinish:
		return finishUpgrade(cfg, ec, v, raw)
	case actStartOld:
		if !proc.Running(proc.Patroni) {
			dir, err := pgdata.NewClusterDataDir()
			if err != nil {
				return err
			}
			plan, err := pgdata.CurrentPostgresPlan()
			if err != nil {
				return err
			}
			if err := patronicfg.RenderPatroniConfig(paths.PatroniTemplate, paths.PatroniConfig, cfg, filepath.Join(paths.PostgresRoot, plan.Run, "bin"), dir); err != nil {
				return err
			}
			proc.Start(proc.Patroni)
		}
		return setAck(cfg, ec, "aborted")
	}
	return nil
}

// beginUpgrade reads what the new cluster must share with the old, takes a
// fresh dump, and records the upgrade at stepStopping.
func beginUpgrade(cfg *config.Config, ec *etcdmgr.Client, v upgradeView, raw string) error {
	from, to := v.Plan.Run, v.Plan.UpgradeTo
	row, err := pg.LocalBatch(cfg.PostgresPort, localeQueryFor(from)+";")
	if err != nil {
		return fmt.Errorf("read template1 locale: %v: %s", err, row)
	}
	control, err := pg.ReadControl(filepath.Join(paths.PostgresRoot, from, "bin"), pgdata.DataDir())
	if err != nil {
		return err
	}
	locale, err := parseLocaleRow(string(row), control.Fields["Data page checksum version"] != "0")
	if err != nil {
		return err
	}
	r := upgradeRecord{From: from, To: to, FromSystemID: v.LocalSID, Leader: v.Me,
		Keep: keptReplica(v.Members, v.Me), Step: stepStopping, Locale: locale, Updated: time.Now().Unix()}
	if refusal := liveUpgradeCheck(cfg, r); refusal != "" {
		// Nothing has stopped: every member acknowledges the abort where it runs.
		r.Step, r.Error = stepAborted, refusal
		if err := createRecord(cfg, ec, v, raw, r); err != nil {
			return err
		}
		return errors.New(refusal)
	}
	dump, err := preUpgradeDump(cfg, from, to)
	if err != nil {
		return fmt.Errorf("pre-upgrade dump: %w", err)
	}
	pkglog.Infof("pre-upgrade dump: %s", dump)
	r.Updated = time.Now().Unix()
	return createRecord(cfg, ec, v, raw, r)
}

// createRecord clears every member's acknowledgement and writes r as the
// upgrade record in place of raw, the record this begin replaces.
func createRecord(cfg *config.Config, ec *etcdmgr.Client, v upgradeView, raw string, r upgradeRecord) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, m := range v.Members {
		_ = ec.RM(ctx, keys.UpgradeAck(cfg.PatroniScope, m))
	}
	enc, err := settings.EncodeEtcdJSON(r)
	if err != nil {
		return err
	}
	if strings.TrimSpace(raw) == "" {
		return ec.CreateIfAbsent(ctx, keys.Upgrade(cfg.PatroniScope), enc)
	}
	return ec.CompareAndSwap(ctx, keys.Upgrade(cfg.PatroniScope), strings.TrimSpace(raw), enc)
}

// liveUpgradeCheck runs pg_upgrade --check against the running primary and a
// scratch cluster of the new major, and returns why the upgrade is refused,
// or "". A refusal found here costs no outage.
func liveUpgradeCheck(cfg *config.Config, r upgradeRecord) string {
	oldBin := filepath.Join(paths.PostgresRoot, r.From, "bin")
	newBin := filepath.Join(paths.PostgresRoot, r.To, "bin")
	dir := paths.UpgradeCheck
	defer os.RemoveAll(dir)
	if err := os.RemoveAll(dir); err != nil {
		return "pg_upgrade --check: " + err.Error()
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "pg_upgrade --check: " + err.Error()
	}
	if err := pgdata.CopyOwnership(pgdata.DataDir(), dir); err != nil {
		return "pg_upgrade --check: " + err.Error()
	}
	if out, err := runAsPostgres(upgradeInitdbArgs(r.To, newBin, dir, r.Locale)); err != nil {
		return fmt.Sprintf("pg_upgrade --check: initdb: %v: %s", err, tail(out))
	}
	args := pgUpgradeLiveCheckArgs(oldBin, newBin, pgdata.DataDir(), dir, paths.PostgresSockets, cfg.PostgresPort)
	if out, err := runAsPostgres(args); err != nil {
		return fmt.Sprintf("pg_upgrade --check (live): %v: %s", err, tail(out))
	}
	return ""
}

// sealLeader shuts the leader's PostgreSQL down cleanly while failover is
// paused, and records its shutdown checkpoint as StopLSN: the last write any
// replica must hold before it stops. Data that was not shut down cleanly (the
// leader restarted mid-stop) aborts the upgrade.
func sealLeader(cfg *config.Config, ec *etcdmgr.Client, v upgradeView, raw string) error {
	r := *v.Record
	if err := stopPatroni(cfg); err != nil {
		return err
	}
	control, err := pg.ReadControl(filepath.Join(paths.PostgresRoot, r.From, "bin"), pgdata.DataDir())
	if err != nil {
		return err
	}
	if state := control.State; state != "shut down" {
		return setStep(cfg, ec, raw, r, stepAborted, "the leader's PostgreSQL was not shut down cleanly: "+state)
	}
	r.StopLSN = control.CheckpointLSN
	pkglog.Infof("leader shut down at %s", r.StopLSN)
	return setStepRecord(cfg, ec, raw, r, stepStopping, "")
}

// stopReplicaAtStopLSN stops this replica once it has replayed the leader's
// shutdown checkpoint, and acknowledges "stopped". A replica that is not
// running confirms it from its own last restartpoint, and one whose
// restartpoint is short of StopLSN acknowledges ackBehind: nothing starts its
// PostgreSQL while the step lasts.
func stopReplicaAtStopLSN(cfg *config.Config, ec *etcdmgr.Client, r upgradeRecord) error {
	var at string
	running := identity.PostgresListening(cfg)
	if running {
		out, err := pg.LocalBatch(cfg.PostgresPort, "SELECT pg_last_wal_replay_lsn();")
		if err != nil {
			return fmt.Errorf("read replay position: %v: %s", err, out)
		}
		at = strings.TrimSpace(string(out))
	} else {
		control, err := pg.ReadControl(filepath.Join(paths.PostgresRoot, r.From, "bin"), pgdata.DataDir())
		if err != nil {
			return err
		}
		at = control.CheckpointLSN
	}
	reached, err := pg.LSNAtLeast(at, r.StopLSN)
	if err != nil {
		return err
	}
	if !reached {
		pkglog.Infof("replayed %s of the leader's %s", at, r.StopLSN)
		if !running {
			return setAck(cfg, ec, ackBehind)
		}
		return nil
	}
	if err := stopPatroni(cfg); err != nil {
		return err
	}
	return setAck(cfg, ec, "stopped")
}

// upgradeLeader stops the leader's Patroni, checks the new major against the
// old data directory and links it. An upgrade begins only once every member
// runs the versioned layout. Everything before the link aborts cleanly; a
// failure from the link on is recorded and starts nothing.
func upgradeLeader(cfg *config.Config, ec *etcdmgr.Client, v upgradeView, raw string) error {
	r := *v.Record
	if r.Step == stepUpgrading {
		return setStep(cfg, ec, raw, r, stepFailed, "the leader restarted while linking; the kept replica holds the old data")
	}
	if pgdata.RootLayout() {
		return setStep(cfg, ec, raw, r, stepAborted, "this member's data is still at the volume's root")
	}
	if err := stopPatroni(cfg); err != nil {
		return err
	}
	oldDir := pgdata.NewDataDir(paths.PostgresMount, r.From)
	// The old directory stays the active one until the new major is linked,
	// so a restart part way finds its data while both directories exist.
	if err := files.WriteAtomic(filepath.Join(paths.PostgresMount, pgdata.ActiveDataFile), []byte(filepath.Base(oldDir)+"\n")); err != nil {
		return err
	}
	newDir := pgdata.NewDataDir(paths.PostgresMount, r.To)
	oldBin := filepath.Join(paths.PostgresRoot, r.From, "bin")
	newBin := filepath.Join(paths.PostgresRoot, r.To, "bin")
	if err := os.RemoveAll(newDir); err != nil { // a previous attempt that never linked
		return err
	}
	socketDir := paths.UpgradeSockets
	for _, d := range []string{newDir, socketDir} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			return err
		}
		if err := pgdata.CopyOwnership(oldDir, d); err != nil {
			return err
		}
	}
	if out, err := runAsPostgres(upgradeInitdbArgs(r.To, newBin, newDir, r.Locale)); err != nil {
		_ = os.RemoveAll(newDir)
		return setStep(cfg, ec, raw, r, stepAborted, fmt.Sprintf("initdb: %v: %s", err, tail(out)))
	}
	if out, err := runAsPostgres(pgUpgradeArgs(oldBin, newBin, oldDir, newDir, socketDir, true)); err != nil {
		_ = os.RemoveAll(newDir)
		return setStep(cfg, ec, raw, r, stepAborted, fmt.Sprintf("pg_upgrade --check: %v: %s", err, tail(out)))
	}
	r2 := r
	r2.Step, r2.Updated = stepUpgrading, time.Now().Unix()
	raw, err := writeRecord(cfg, ec, raw, r2)
	if err != nil {
		return err
	}
	if out, err := runAsPostgres(pgUpgradeArgs(oldBin, newBin, oldDir, newDir, socketDir, false)); err != nil {
		return setStep(cfg, ec, raw, r2, stepFailed, fmt.Sprintf("pg_upgrade --link: %v: %s", err, tail(out)))
	}
	control, err := pg.ReadControl(newBin, newDir)
	if err != nil {
		return setStep(cfg, ec, raw, r2, stepFailed, err.Error())
	}
	newSID := control.SystemID
	// Patroni logs in to the new cluster before it applies its own rules, as
	// at a normal creation.
	if err := os.WriteFile(filepath.Join(newDir, "pg_hba.conf"), []byte(strings.Join(access.InitialRules(cfg, pgdata.DataDir()), "\n")+"\n"), 0o600); err != nil {
		return setStep(cfg, ec, raw, r2, stepFailed, err.Error())
	}
	if err := pgdata.CopyOwnership(oldDir, filepath.Join(newDir, "pg_hba.conf")); err != nil {
		return setStep(cfg, ec, raw, r2, stepFailed, err.Error())
	}
	if err := carryAgentState(cfg, oldDir, newDir, r.FromSystemID, newSID); err != nil {
		return setStep(cfg, ec, raw, r2, stepFailed, "carry the agent's state: "+err.Error())
	}
	if err := files.WriteAtomic(filepath.Join(paths.PostgresMount, pgdata.ActiveDataFile), []byte(filepath.Base(newDir)+"\n")); err != nil {
		return setStep(cfg, ec, raw, r2, stepFailed, err.Error())
	}
	r2.ToSystemID = newSID
	return setStepRecord(cfg, ec, raw, r2, stepStarting, "")
}

// startNewMajor starts Patroni on the new major under its new identity, then
// refreshes planner statistics and lets the replicas reclone.
func startNewMajor(cfg *config.Config, ec *etcdmgr.Client, v upgradeView, raw string) error {
	r := *v.Record
	newDir := pgdata.NewDataDir(paths.PostgresMount, r.To)
	newBin := filepath.Join(paths.PostgresRoot, r.To, "bin")
	if !proc.Running(proc.Patroni) {
		if err := clearPatroniIdentity(cfg, ec); err != nil {
			return fmt.Errorf("clear Patroni's state for the old identity: %w", err)
		}
		if err := patronicfg.RenderPatroniConfig(paths.PatroniTemplate, paths.PatroniConfig, cfg, newBin, newDir); err != nil {
			return err
		}
		proc.Start(proc.Patroni)
		return nil
	}
	if !v.Primary || v.LocalSID != r.ToSystemID {
		return nil // still starting
	}
	if out, err := runAsPostgres([]string{filepath.Join(newBin, "vacuumdb"), "--all", "--analyze-in-stages",
		"-h", paths.PostgresSockets, "-p", fmt.Sprint(cfg.PostgresPort)}); err != nil {
		pkglog.Warnf("refresh planner statistics: %v: %s", err, tail(out))
	}
	proc.Restart(proc.Proxy, proc.Backup)
	return setStepRecord(cfg, ec, raw, r, stepRecloning, "")
}

// recloneSelf drops this replica's old data and lets Patroni clone the new
// primary. It acknowledges once the replica streams under the new identity.
func recloneSelf(cfg *config.Config, ec *etcdmgr.Client, v upgradeView) error {
	r := *v.Record
	switch v.LocalSID {
	case r.ToSystemID:
		if isStreamingReplica(cfg) {
			return setAck(cfg, ec, "recloned")
		}
		if !proc.Running(proc.Patroni) {
			proc.Start(proc.Patroni)
		}
		return nil
	case "":
		if !proc.Running(proc.Patroni) {
			proc.Start(proc.Patroni) // cloning
		}
		return nil
	case r.FromSystemID:
	default:
		return fmt.Errorf("local data is cluster %s, neither %s nor %s; preserving it", v.LocalSID, r.FromSystemID, r.ToSystemID)
	}
	if err := stopPatroni(cfg); err != nil {
		return err
	}
	if err := dropOldData(paths.PostgresMount); err != nil {
		return err
	}
	if err := identity.SaveReplacementIdentity(cfg, paths.PostgresMount, paths.ReplacementIdentity, r.ToSystemID, member.CandidateIPs(cfg), []string{r.FromSystemID}); err != nil {
		return err
	}
	newDir := pgdata.NewDataDir(paths.PostgresMount, r.To)
	if err := patronicfg.RenderPatroniConfig(paths.PatroniTemplate, paths.PatroniConfig, cfg, filepath.Join(paths.PostgresRoot, r.To, "bin"), newDir); err != nil {
		return err
	}
	proc.Start(proc.Patroni)
	return nil
}

// finishUpgrade removes the leader's old data, which pg_upgrade --link has
// left as a second name for the new files, and records the upgrade done.
func finishUpgrade(cfg *config.Config, ec *etcdmgr.Client, v upgradeView, raw string) error {
	r := *v.Record
	old := pgdata.NewDataDir(paths.PostgresMount, r.From)
	if old != pgdata.DataDir() {
		if err := os.RemoveAll(old); err != nil {
			return err
		}
	}
	return setStepRecord(cfg, ec, raw, r, stepDone, "")
}

// dropOldData empties the volume of a replica whose data is the old cluster.
func dropOldData(mount string) error {
	entries, err := os.ReadDir(mount)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if err := os.RemoveAll(filepath.Join(mount, e.Name())); err != nil {
			return err
		}
	}
	return nil
}

// carryAgentState copies the agent's state into the new data directory and
// records the new identity with the old one in its lineage.
func carryAgentState(cfg *config.Config, oldDir, newDir, oldSID, newSID string) error {
	if err := copyTree(filepath.Join(oldDir, ".flux-agent"), filepath.Join(newDir, ".flux-agent")); err != nil {
		return err
	}
	h, err := identity.ReadHistory(newDir)
	if err != nil {
		return err
	}
	if !slices.Contains(h.Lineage, oldSID) {
		h.Lineage = append(h.Lineage, oldSID)
	}
	h.Version, h.SystemID = identity.HistoryVersionFor(h.Lineage), newSID
	b, err := json.MarshalIndent(h, "", "  ")
	if err != nil {
		return err
	}
	if err := files.WriteAtomic(identity.HistoryPath(newDir), b); err != nil {
		return err
	}
	return chownTree(filepath.Join(newDir, ".flux-agent"), newDir)
}

func setAck(cfg *config.Config, ec *etcdmgr.Client, step string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return ec.Set(ctx, keys.UpgradeAck(cfg.PatroniScope, cfg.MyName), step)
}

func writeRecord(cfg *config.Config, ec *etcdmgr.Client, raw string, r upgradeRecord) (string, error) {
	enc, err := settings.EncodeEtcdJSON(r)
	if err != nil {
		return raw, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := ec.CompareAndSwap(ctx, keys.Upgrade(cfg.PatroniScope), strings.TrimSpace(raw), enc); err != nil {
		return raw, err
	}
	return enc, nil
}

func setStep(cfg *config.Config, ec *etcdmgr.Client, raw string, r upgradeRecord, step upgradeStep, why string) error {
	if err := setStepRecord(cfg, ec, raw, r, step, why); err != nil {
		return err
	}
	if why != "" {
		return errors.New(why)
	}
	return nil
}

// setStepRecord records step. Failover resumes before an aborted upgrade's
// members restart the old major and before the leader starts the new one; a
// failed upgrade keeps it paused.
func setStepRecord(cfg *config.Config, ec *etcdmgr.Client, raw string, r upgradeRecord, step upgradeStep, why string) error {
	if step == stepAborted || step == stepStarting {
		if err := settings.SetPatroniPause(cfg, ec, false); err != nil {
			return fmt.Errorf("resume failover: %w", err)
		}
	}
	r.Step, r.Error, r.Updated = step, why, time.Now().Unix()
	_, err := writeRecord(cfg, ec, raw, r)
	return err
}

// stopPatroni stops Patroni and shuts PostgreSQL down cleanly: Patroni does
// that itself unless failover is paused, when pg_ctl does.
func stopPatroni(cfg *config.Config) error {
	proc.Stop(proc.Patroni)
	for i := 0; i < 120; i++ {
		if !proc.Running(proc.Patroni) {
			break
		}
		time.Sleep(time.Second)
	}
	if proc.Running(proc.Patroni) {
		return errors.New("Patroni did not stop")
	}
	if identity.PostgresListening(cfg) {
		dir := pgdata.DataDir()
		major, err := os.ReadFile(filepath.Join(dir, "PG_VERSION"))
		if err != nil {
			return err
		}
		pgCtl := filepath.Join(paths.PostgresRoot, strings.TrimSpace(string(major)), "bin", "pg_ctl")
		if out, err := runAsPostgres([]string{pgCtl, "stop", "-D", dir, "-m", "fast", "-w", "-t", "120"}); err != nil {
			return fmt.Errorf("pg_ctl stop: %v: %s", err, tail(out))
		}
	}
	for i := 0; i < 30; i++ {
		if !identity.PostgresListening(cfg) {
			return nil
		}
		time.Sleep(time.Second)
	}
	return errors.New("PostgreSQL did not stop")
}

func isStreamingReplica(cfg *config.Config) bool {
	pc := member.Patroni(cfg)
	defer pc.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	info, err := pc.GetInfo(ctx, "127.0.0.1")
	return err == nil && info.Role == "replica" && (info.State == "streaming" || info.State == "running")
}

// runAsPostgres runs args, a program and its arguments, as the postgres user.
func runAsPostgres(args []string) ([]byte, error) {
	return pg.Run(context.Background(), args[0], args[1:]...)
}

func preUpgradeDump(cfg *config.Config, from, to string) (string, error) {
	dir := config.EnvStrOr("BACKUP_DIR", paths.Backups)
	path := filepath.Join(dir, fmt.Sprintf("pre-upgrade-%s-to-%s-%s.sql.gz", from, to, time.Now().UTC().Format("20060102T150405Z")))
	tmp := path + ".partial"
	if err := backup.WriteDump(cfg, filepath.Join(paths.PostgresRoot, from, "bin", "pg_dumpall"), tmp); err != nil {
		_ = os.Remove(tmp)
		return "", err
	}
	if err := backup.VerifyDump(tmp); err != nil {
		_ = os.Remove(tmp)
		return "", err
	}
	return path, os.Rename(tmp, path)
}

func copyTree(from, to string) error {
	return filepath.Walk(from, func(p string, info os.FileInfo, err error) error {
		if err != nil {
			if os.IsNotExist(err) && p == from {
				return nil
			}
			return err
		}
		rel, err := filepath.Rel(from, p)
		if err != nil {
			return err
		}
		dst := filepath.Join(to, rel)
		if info.IsDir() {
			return os.MkdirAll(dst, info.Mode().Perm())
		}
		in, err := os.Open(p)
		if err != nil {
			return err
		}
		defer in.Close()
		out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, info.Mode().Perm())
		if err != nil {
			return err
		}
		if _, err := io.Copy(out, in); err != nil {
			out.Close()
			return err
		}
		return out.Close()
	})
}

func chownTree(root, likeDir string) error {
	if os.Geteuid() != 0 {
		return nil
	}
	uid, gid, err := pgdata.OwnerOf(likeDir)
	if err != nil {
		return err
	}
	return filepath.Walk(root, func(p string, _ os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		return os.Lchown(p, uid, gid)
	})
}

func tail(b []byte) string {
	s := strings.TrimSpace(string(b))
	if len(s) > 600 {
		s = s[len(s)-600:]
	}
	return s
}

// UpgradeHoldsPatroni says why this member's Patroni must not start yet, or ""
// when it may. An unreadable record holds it: an upgrade may be in flight.
func UpgradeHoldsPatroni(cfg *config.Config) string {
	ec := member.Etcd(cfg)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	raw, err := ec.Get(ctx, keys.Upgrade(cfg.PatroniScope))
	if err != nil {
		return "cannot read the upgrade record: " + err.Error()
	}
	if strings.TrimSpace(raw) == "" {
		return ""
	}
	var r upgradeRecord
	if err := settings.DecodeEtcdJSON(raw, &r); err != nil {
		return "upgrade record unreadable: " + err.Error()
	}
	if !patroniMayStart(&r, cfg.MyName) {
		return fmt.Sprintf("the major upgrade to %s is at %s", r.To, r.Step)
	}
	return ""
}

// clearPatroniIdentity removes Patroni's DCS keys that belong to the old
// system identifier, so Patroni initialises them from the upgraded data. Its
// dynamic configuration (/config: parameters, pg_hba, timers) is kept.
func clearPatroniIdentity(cfg *config.Config, ec *etcdmgr.Client) error {
	prefix := keys.Patroni(cfg.PatroniScope) + "/"
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for _, key := range []string{"initialize", "leader", "history", "status", "failover", "sync", "failsafe"} {
		if err := ec.RM(ctx, prefix+key); err != nil {
			return err
		}
	}
	for _, dir := range []string{"members/", "optime/"} {
		if err := ec.RMRecursive(ctx, prefix+dir); err != nil {
			return err
		}
	}
	return nil
}
