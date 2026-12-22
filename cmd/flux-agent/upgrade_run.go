package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/patroni"
)

func upgradeKeyBase(cfg *config.Config) string   { return "/flux-pg/" + cfg.PatroniScope }
func upgradeRecordKey(cfg *config.Config) string { return upgradeKeyBase(cfg) + "/upgrade" }
func upgradeAckKey(cfg *config.Config, m string) string {
	return upgradeKeyBase(cfg) + "/upgrade-ack/" + m
}
func memberAdvertKey(cfg *config.Config, m string) string {
	return upgradeKeyBase(cfg) + "/image/" + m
}

// Values are base64 JSON: the etcd transactions take no quotes.
func encodeEtcdJSON(v any) (string, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(b), nil
}

func decodeEtcdJSON(raw string, v any) error {
	b, err := base64.StdEncoding.DecodeString(strings.TrimSpace(raw))
	if err != nil {
		return err
	}
	return json.Unmarshal(b, v)
}

// reconcileMajorUpgrade advertises this member's image, then takes this
// member's next step of a major upgrade. It reports whether an upgrade is in
// flight, when the rest of the daemon's cycle must stand aside.
func reconcileMajorUpgrade(cfg *config.Config, ec *etcdmgr.Client) bool {
	plan, err := currentPostgresPlan()
	if err != nil {
		pkglog.Errorf("major upgrade: %v", err)
		return false
	}
	advertiseImage(cfg, ec, plan)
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

func advertiseImage(cfg *config.Config, ec *etcdmgr.Client, plan postgresMajorPlan) {
	v, err := encodeEtcdJSON(memberAdvert{Version: version, Majors: availablePostgresMajors(postgresRoot),
		DataMajor: plan.Run, Target: plan.UpgradeTo, RESTClientCert: cfg.SSLEnabled,
		LayoutConvert: true, RootLayout: rootLayout(), Links: memberLinks.roundTrips(),
		ClusterSettings: clusterSettings(cfg)})
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := ec.SetWithTTL(ctx, memberAdvertKey(cfg, cfg.MyName), v, advertTTL(cfg)); err != nil {
		pkglog.Warnf("advertise image: %v", err)
	}
}

// advertTTL outlives the member's Patroni key by three agent cycles: a member
// that stops leaves Patroni's member list before its advert expires, so a
// member listed as running without an advert runs an image that writes none.
func advertTTL(cfg *config.Config) int {
	return promiseSeconds(cfg, pgDataDir(), ttlRecordFile) + 3*cfg.UpdateIntervalSeconds + 10
}

func gatherUpgradeView(cfg *config.Config, ec *etcdmgr.Client, plan postgresMajorPlan) (upgradeView, string, error) {
	v := upgradeView{Me: cfg.MyName, Plan: plan, Adverts: map[string]memberAdvert{}, Acks: map[string]string{}, Now: time.Now().Unix()}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	raw, err := ec.Get(ctx, upgradeRecordKey(cfg))
	if err != nil {
		return v, "", fmt.Errorf("read upgrade record: %w", err)
	}
	if strings.TrimSpace(raw) != "" {
		var r upgradeRecord
		if err := decodeEtcdJSON(raw, &r); err != nil {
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
		if a, err := ec.Get(ctx, memberAdvertKey(cfg, m.Name)); err == nil && a != "" {
			var adv memberAdvert
			if decodeEtcdJSON(a, &adv) == nil {
				v.Adverts[m.Name] = adv
			}
		}
		if a, err := ec.Get(ctx, upgradeAckKey(cfg, m.Name)); err == nil {
			v.Acks[m.Name] = strings.TrimSpace(a)
		}
	}
	pc := patroni.New(cfg.SSLEnabled, cfg.PatroniAPIPort)
	defer pc.Close()
	v.FailoverHeld = !patroniRunning() || fileExists(patroniHeldFile)
	if info, err := pc.GetInfo(ctx, "127.0.0.1"); err == nil {
		v.Primary = info.State == "running" && (info.Role == "primary" || info.Role == "master")
		v.FailoverHeld = v.FailoverHeld || info.Pause
	}
	if paused, err := patroniPaused(ctx, cfg, ec); err == nil {
		v.DCSPaused = paused
	} else {
		return v, raw, err
	}
	if v.StandbyCluster, err = patroniStandbyCluster(ctx, cfg, ec); err != nil {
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
	if fileExists(filepath.Join(pgDataDir(), "global", "pg_control")) {
		v.LocalSID, _ = readPGSystemID(pgDataDir())
	}
	return v, raw, nil
}

func runUpgradeAction(cfg *config.Config, ec *etcdmgr.Client, v upgradeView, raw string, act upgradeAction) error {
	switch act {
	case actBegin:
		return beginUpgrade(cfg, ec, v, raw)
	case actPause:
		return setPatroniPause(cfg, ec, true)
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
		if !patroniRunning() {
			// The data may have moved into the versioned layout before the abort.
			resetDataDirCache()
			dir, err := newClusterDataDir()
			if err != nil {
				return err
			}
			plan, err := currentPostgresPlan()
			if err != nil {
				return err
			}
			if err := renderPatroniConfig("/app/patroni.yml.tpl", "/etc/patroni/patroni.yml", cfg, filepath.Join(postgresRoot, plan.Run, "bin"), dir); err != nil {
				return err
			}
			supervisorctl("start", "patroni")
		}
		return setAck(cfg, ec, "aborted")
	}
	return nil
}

// beginUpgrade reads what the new cluster must share with the old, takes a
// fresh dump, and records the upgrade at stepStopping.
func beginUpgrade(cfg *config.Config, ec *etcdmgr.Client, v upgradeView, raw string) error {
	from, to := v.Plan.Run, v.Plan.UpgradeTo
	row, err := localPSQL(cfg.PostgresPort, localeQueryFor(from)+";")
	if err != nil {
		return fmt.Errorf("read template1 locale: %v: %s", err, row)
	}
	control, err := pgControlData(filepath.Join(postgresRoot, from, "bin"), pgDataDir())
	if err != nil {
		return err
	}
	locale, err := parseLocaleRow(string(row), control["Data page checksum version"] != "0")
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
		_ = ec.RM(ctx, upgradeAckKey(cfg, m))
	}
	enc, err := encodeEtcdJSON(r)
	if err != nil {
		return err
	}
	if strings.TrimSpace(raw) == "" {
		return ec.CreateIfAbsent(ctx, upgradeRecordKey(cfg), enc)
	}
	return ec.CompareAndSwap(ctx, upgradeRecordKey(cfg), strings.TrimSpace(raw), enc)
}

// liveUpgradeCheck runs pg_upgrade --check against the running primary and a
// scratch cluster of the new major, and returns why the upgrade is refused,
// or "". A refusal found here costs no outage.
func liveUpgradeCheck(cfg *config.Config, r upgradeRecord) string {
	oldBin := filepath.Join(postgresRoot, r.From, "bin")
	newBin := filepath.Join(postgresRoot, r.To, "bin")
	dir := "/tmp/flux-pg-upgrade-check"
	defer os.RemoveAll(dir)
	if err := os.RemoveAll(dir); err != nil {
		return "pg_upgrade --check: " + err.Error()
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "pg_upgrade --check: " + err.Error()
	}
	if err := copyOwnership(pgDataDir(), dir); err != nil {
		return "pg_upgrade --check: " + err.Error()
	}
	if out, err := runAsPostgres(upgradeInitdbArgs(r.To, newBin, dir, r.Locale)); err != nil {
		return fmt.Sprintf("pg_upgrade --check: initdb: %v: %s", err, tail(out))
	}
	args := pgUpgradeLiveCheckArgs(oldBin, newBin, pgDataDir(), dir, "/var/run/postgresql", cfg.PostgresPort)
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
	if err := stopPatroni(); err != nil {
		return err
	}
	control, err := pgControlData(filepath.Join(postgresRoot, r.From, "bin"), pgDataDir())
	if err != nil {
		return err
	}
	if state := control["Database cluster state"]; state != "shut down" {
		return setStep(cfg, ec, raw, r, stepAborted, "the leader's PostgreSQL was not shut down cleanly: "+state)
	}
	r.StopLSN = control["Latest checkpoint location"]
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
	running := postgresListening(cfg)
	if running {
		out, err := localPSQL(cfg.PostgresPort, "SELECT pg_last_wal_replay_lsn();")
		if err != nil {
			return fmt.Errorf("read replay position: %v: %s", err, out)
		}
		at = strings.TrimSpace(string(out))
	} else {
		control, err := pgControlData(filepath.Join(postgresRoot, r.From, "bin"), pgDataDir())
		if err != nil {
			return err
		}
		at = control["Latest checkpoint location"]
	}
	reached, err := lsnAtLeast(at, r.StopLSN)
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
	if err := stopPatroni(); err != nil {
		return err
	}
	return setAck(cfg, ec, "stopped")
}

// lsnAtLeast compares two PostgreSQL LSNs written as hi/lo hex.
func lsnAtLeast(lsn, target string) (bool, error) {
	a, err := parseLSN(lsn)
	if err != nil {
		return false, err
	}
	b, err := parseLSN(target)
	if err != nil {
		return false, err
	}
	return a >= b, nil
}

func parseLSN(s string) (uint64, error) {
	hi, lo, ok := strings.Cut(strings.TrimSpace(s), "/")
	if !ok {
		return 0, fmt.Errorf("LSN %q", s)
	}
	h, err := strconv.ParseUint(hi, 16, 32)
	if err != nil {
		return 0, fmt.Errorf("LSN %q: %w", s, err)
	}
	l, err := strconv.ParseUint(lo, 16, 32)
	if err != nil {
		return 0, fmt.Errorf("LSN %q: %w", s, err)
	}
	return h<<32 | l, nil
}

func patroniConfigKey(cfg *config.Config) string { return "/patroni/" + cfg.PatroniScope + "/config" }

// patroniPaused reports whether Patroni's cluster-wide pause is set in the DCS.
func patroniPaused(ctx context.Context, cfg *config.Config, ec *etcdmgr.Client) (bool, error) {
	raw, err := ec.Get(ctx, patroniConfigKey(cfg))
	if err != nil {
		return false, fmt.Errorf("read Patroni DCS config: %w", err)
	}
	if strings.TrimSpace(raw) == "" {
		return false, nil
	}
	var root map[string]any
	if err := json.Unmarshal([]byte(raw), &root); err != nil {
		return false, fmt.Errorf("Patroni DCS config unreadable: %w", err)
	}
	return root["pause"] == true, nil
}

// standbyClusterIn reports whether a Patroni config makes its cluster a
// standby of another.
func standbyClusterIn(raw string) (bool, error) {
	if strings.TrimSpace(raw) == "" {
		return false, nil
	}
	var root map[string]any
	if err := json.Unmarshal([]byte(raw), &root); err != nil {
		return false, fmt.Errorf("Patroni DCS config unreadable: %w", err)
	}
	_, ok := root["standby_cluster"].(map[string]any)
	return ok, nil
}

// patroniStandbyCluster reports whether this cluster follows another: a move's
// target until its cutover, its source after.
func patroniStandbyCluster(ctx context.Context, cfg *config.Config, ec *etcdmgr.Client) (bool, error) {
	raw, err := ec.Get(ctx, patroniConfigKey(cfg))
	if err != nil {
		return false, fmt.Errorf("read Patroni DCS config: %w", err)
	}
	return standbyClusterIn(raw)
}

// setPatroniPause sets or clears Patroni's cluster-wide pause: while it is
// set no member's Patroni fails over, starts or stops PostgreSQL.
func setPatroniPause(cfg *config.Config, ec patroniConfigStore, pause bool) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := updatePatroniConfig(ctx, ec, patroniConfigKey(cfg), func(raw string) (string, bool, error) {
		root := map[string]any{}
		if strings.TrimSpace(raw) != "" {
			if err := json.Unmarshal([]byte(raw), &root); err != nil {
				return "", false, fmt.Errorf("Patroni DCS config unreadable: %w", err)
			}
		}
		if (root["pause"] == true) == pause {
			return "", false, nil
		}
		if pause {
			root["pause"] = true
		} else {
			delete(root, "pause")
		}
		encoded, err := json.Marshal(root)
		return string(encoded), err == nil, err
	})
	return err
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
	if rootLayout() {
		return setStep(cfg, ec, raw, r, stepAborted, "this member's data is still at the volume's root")
	}
	if err := stopPatroni(); err != nil {
		return err
	}
	oldDir := newDataDir(postgresMount, r.From)
	// The old directory stays the active one until the new major is linked,
	// so a restart part way finds its data while both directories exist.
	if err := atomicWrite(filepath.Join(postgresMount, activeDataFile), []byte(filepath.Base(oldDir)+"\n")); err != nil {
		return err
	}
	resetDataDirCache()
	newDir := newDataDir(postgresMount, r.To)
	oldBin := filepath.Join(postgresRoot, r.From, "bin")
	newBin := filepath.Join(postgresRoot, r.To, "bin")
	if err := os.RemoveAll(newDir); err != nil { // a previous attempt that never linked
		return err
	}
	socketDir := "/tmp/flux-pg-upgrade"
	for _, d := range []string{newDir, socketDir} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			return err
		}
		if err := copyOwnership(oldDir, d); err != nil {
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
	control, err := pgControlData(newBin, newDir)
	if err != nil {
		return setStep(cfg, ec, raw, r2, stepFailed, err.Error())
	}
	newSID := control["Database system identifier"]
	// Patroni logs in to the new cluster before it applies its own rules, as
	// at a normal creation.
	if err := os.WriteFile(filepath.Join(newDir, "pg_hba.conf"), []byte(strings.Join(requiredPatroniHBA(cfg.SSLEnabled), "\n")+"\n"), 0o600); err != nil {
		return setStep(cfg, ec, raw, r2, stepFailed, err.Error())
	}
	if err := copyOwnership(oldDir, filepath.Join(newDir, "pg_hba.conf")); err != nil {
		return setStep(cfg, ec, raw, r2, stepFailed, err.Error())
	}
	if err := carryAgentState(cfg, oldDir, newDir, r.FromSystemID, newSID); err != nil {
		return setStep(cfg, ec, raw, r2, stepFailed, "carry the agent's state: "+err.Error())
	}
	if err := atomicWrite(filepath.Join(postgresMount, activeDataFile), []byte(filepath.Base(newDir)+"\n")); err != nil {
		return setStep(cfg, ec, raw, r2, stepFailed, err.Error())
	}
	resetDataDirCache()
	r2.ToSystemID = newSID
	return setStepRecord(cfg, ec, raw, r2, stepStarting, "")
}

// startNewMajor starts Patroni on the new major under its new identity, then
// refreshes planner statistics and lets the replicas reclone.
func startNewMajor(cfg *config.Config, ec *etcdmgr.Client, v upgradeView, raw string) error {
	r := *v.Record
	resetDataDirCache()
	newDir := newDataDir(postgresMount, r.To)
	newBin := filepath.Join(postgresRoot, r.To, "bin")
	if !patroniRunning() {
		if err := clearPatroniIdentity(cfg, ec); err != nil {
			return fmt.Errorf("clear Patroni's state for the old identity: %w", err)
		}
		if err := renderPatroniConfig("/app/patroni.yml.tpl", "/etc/patroni/patroni.yml", cfg, newBin, newDir); err != nil {
			return err
		}
		supervisorctl("start", "patroni")
		return nil
	}
	if !v.Primary || v.LocalSID != r.ToSystemID {
		return nil // still starting
	}
	if out, err := runAsPostgres([]string{filepath.Join(newBin, "vacuumdb"), "--all", "--analyze-in-stages",
		"-h", "/var/run/postgresql", "-p", fmt.Sprint(cfg.PostgresPort)}); err != nil {
		pkglog.Warnf("refresh planner statistics: %v: %s", err, tail(out))
	}
	supervisorctl("restart", "proxy", "backup")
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
		if !patroniRunning() {
			supervisorctl("start", "patroni")
		}
		return nil
	case "":
		if !patroniRunning() {
			supervisorctl("start", "patroni") // cloning
		}
		return nil
	case r.FromSystemID:
	default:
		return fmt.Errorf("local data is cluster %s, neither %s nor %s; preserving it", v.LocalSID, r.FromSystemID, r.ToSystemID)
	}
	if err := stopPatroni(); err != nil {
		return err
	}
	if err := dropOldData(postgresMount); err != nil {
		return err
	}
	resetDataDirCache()
	if err := saveReplacementIdentity(cfg, postgresMount, replacementIdentityFile, r.ToSystemID, candidateIPs(cfg), []string{r.FromSystemID}); err != nil {
		return err
	}
	newDir := newDataDir(postgresMount, r.To)
	if err := renderPatroniConfig("/app/patroni.yml.tpl", "/etc/patroni/patroni.yml", cfg, filepath.Join(postgresRoot, r.To, "bin"), newDir); err != nil {
		return err
	}
	supervisorctl("start", "patroni")
	return nil
}

// finishUpgrade removes the leader's old data, which pg_upgrade --link has
// left as a second name for the new files, and records the upgrade done.
func finishUpgrade(cfg *config.Config, ec *etcdmgr.Client, v upgradeView, raw string) error {
	r := *v.Record
	old := newDataDir(postgresMount, r.From)
	if old != pgDataDir() {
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
	h, err := readHistory(newDir)
	if err != nil {
		return err
	}
	if !containsString(h.Lineage, oldSID) {
		h.Lineage = append(h.Lineage, oldSID)
	}
	h.Version, h.SystemID = historyVersionFor(h.Lineage), newSID
	b, err := json.MarshalIndent(h, "", "  ")
	if err != nil {
		return err
	}
	if err := atomicWrite(historyPath(newDir), b); err != nil {
		return err
	}
	return chownTree(filepath.Join(newDir, ".flux-agent"), newDir)
}

func setAck(cfg *config.Config, ec *etcdmgr.Client, step string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return ec.Set(ctx, upgradeAckKey(cfg, cfg.MyName), step)
}

func writeRecord(cfg *config.Config, ec *etcdmgr.Client, raw string, r upgradeRecord) (string, error) {
	enc, err := encodeEtcdJSON(r)
	if err != nil {
		return raw, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := ec.CompareAndSwap(ctx, upgradeRecordKey(cfg), strings.TrimSpace(raw), enc); err != nil {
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
		if err := setPatroniPause(cfg, ec, false); err != nil {
			return fmt.Errorf("resume failover: %w", err)
		}
	}
	r.Step, r.Error, r.Updated = step, why, time.Now().Unix()
	_, err := writeRecord(cfg, ec, raw, r)
	return err
}

func patroniRunning() bool {
	out, _ := exec.Command("supervisorctl", "status", "patroni").Output()
	return strings.Contains(string(out), "RUNNING")
}

// stopPatroni stops Patroni and shuts PostgreSQL down cleanly: Patroni does
// that itself unless failover is paused, when pg_ctl does.
func stopPatroni() error {
	supervisorctl("stop", "patroni")
	for i := 0; i < 120; i++ {
		if !patroniRunning() {
			break
		}
		time.Sleep(time.Second)
	}
	if patroniRunning() {
		return errors.New("Patroni did not stop")
	}
	if postgresListening(config.FromEnv()) {
		dir := pgDataDir()
		major, err := os.ReadFile(filepath.Join(dir, "PG_VERSION"))
		if err != nil {
			return err
		}
		pgCtl := filepath.Join(postgresRoot, strings.TrimSpace(string(major)), "bin", "pg_ctl")
		if out, err := runAsPostgres([]string{pgCtl, "stop", "-D", dir, "-m", "fast", "-w", "-t", "120"}); err != nil {
			return fmt.Errorf("pg_ctl stop: %v: %s", err, tail(out))
		}
	}
	for i := 0; i < 30; i++ {
		if !postgresListening(config.FromEnv()) {
			return nil
		}
		time.Sleep(time.Second)
	}
	return errors.New("PostgreSQL did not stop")
}

func isStreamingReplica(cfg *config.Config) bool {
	pc := patroni.New(cfg.SSLEnabled, cfg.PatroniAPIPort)
	defer pc.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	info, err := pc.GetInfo(ctx, "127.0.0.1")
	return err == nil && info.Role == "replica" && (info.State == "streaming" || info.State == "running")
}

func runAsPostgres(args []string) ([]byte, error) {
	return runAsPostgresContext(context.Background(), args)
}

func runAsPostgresContext(ctx context.Context, args []string) ([]byte, error) {
	if os.Geteuid() == 0 {
		args = append([]string{"runuser", "-u", "postgres", "--"}, args...)
	}
	cmd := exec.CommandContext(ctx, args[0], args[1:]...)
	cmd.WaitDelay = time.Second // runuser's child can keep the output open
	cmd.Dir = "/tmp"
	return cmd.CombinedOutput()
}

func pgControlData(bin, dir string) (map[string]string, error) {
	out, err := exec.Command(filepath.Join(bin, "pg_controldata"), dir).Output()
	if err != nil {
		return nil, fmt.Errorf("pg_controldata %s: %w", dir, err)
	}
	fields := map[string]string{}
	for _, line := range strings.Split(string(out), "\n") {
		if k, val, ok := strings.Cut(line, ":"); ok {
			fields[strings.TrimSpace(k)] = strings.TrimSpace(val)
		}
	}
	return fields, nil
}

func preUpgradeDump(cfg *config.Config, from, to string) (string, error) {
	dir := envStrOr("BACKUP_DIR", "/var/lib/postgresql/backups")
	path := filepath.Join(dir, fmt.Sprintf("pre-upgrade-%s-to-%s-%s.sql.gz", from, to, time.Now().UTC().Format("20060102T150405Z")))
	tmp := path + ".partial"
	if err := writeDump(cfg, filepath.Join(postgresRoot, from, "bin", "pg_dumpall"), tmp); err != nil {
		_ = os.Remove(tmp)
		return "", err
	}
	if err := verifyDump(tmp); err != nil {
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
	uid, gid, err := ownerOf(likeDir)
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

// upgradeHoldsPatroni says why this member's Patroni must not start yet, or ""
// when it may. An unreadable record holds it: an upgrade may be in flight.
func upgradeHoldsPatroni(cfg *config.Config) string {
	ec := etcdmgr.New(fmt.Sprintf("%s://127.0.0.1:%d", cfg.EtcdProtocol(), cfg.EtcdClientPort), etcdSSLOpts(cfg))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	raw, err := ec.Get(ctx, upgradeRecordKey(cfg))
	if err != nil {
		return "cannot read the upgrade record: " + err.Error()
	}
	if strings.TrimSpace(raw) == "" {
		return ""
	}
	var r upgradeRecord
	if err := decodeEtcdJSON(raw, &r); err != nil {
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
	prefix := "/patroni/" + cfg.PatroniScope + "/"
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
