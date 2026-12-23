package move

import (
	"context"
	"errors"
	"os"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	"github.com/RunOnFlux/flux-pg-cluster/internal/files"
	"github.com/RunOnFlux/flux-pg-cluster/internal/fluxapi"
	"github.com/RunOnFlux/flux-pg-cluster/internal/keys"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
	"github.com/RunOnFlux/flux-pg-cluster/internal/settings"
)

// moveCloneLeaseTTL is how long the copier's lease outlives its last renewal.
const moveCloneLeaseTTL = 60

// InitObservation is one sighting of Patroni's initialize key and the copier's lease.
type InitObservation struct {
	Exists     bool
	Value      string
	ModRev     int64
	LeaseAlive bool
}

// initializeKeyStranded reports whether a moving cluster's initialize key was
// left by a copier that is gone: empty (Patroni writes the system identifier
// once a bootstrap ends), with no copier's lease, unchanged across two
// sightings a cycle apart. Patroni gives that key no lease, so no other member
// would ever copy.
func initializeKeyStranded(prev, cur InitObservation) bool {
	stranded := func(o InitObservation) bool { return o.Exists && o.Value == "" && !o.LeaseAlive }
	return stranded(prev) && stranded(cur) && prev.ModRev == cur.ModRev
}

// ReconcileMoveInitialize releases a moving cluster's initialize key left by a
// copier that is gone, so the next Patroni cycle races to copy again.
func ReconcileMoveInitialize(cfg *config.Config, ec *etcdmgr.Client, last *InitObservation) {
	if _, moving, _ := cfg.MoveSource(); !moving {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	init, err := ec.GetRevisioned(ctx, keys.PatroniInitialize(cfg.PatroniScope))
	if err != nil {
		return
	}
	lease, err := ec.GetRevisioned(ctx, keys.MoveClone(cfg.PatroniScope))
	if err != nil {
		return
	}
	cur := InitObservation{Exists: init.ModRev != 0, Value: init.Value, ModRev: init.ModRev, LeaseAlive: lease.ModRev != 0}
	prev := *last
	*last = cur
	if !initializeKeyStranded(prev, cur) {
		return
	}
	err = ec.DeleteIfModRev(ctx, keys.PatroniInitialize(cfg.PatroniScope), cur.ModRev)
	switch {
	case err == nil:
		pkglog.Warnf("MOVE: the copy stopped with its copier; released Patroni's initialize key for another member to copy")
	case errors.Is(err, etcdmgr.ErrChanged):
	default:
		pkglog.Warnf("release Patroni's initialize key: %v", err)
	}
}

// holdMoveCloneLease renews the copier's lease until stop is closed.
func holdMoveCloneLease(cfg *config.Config, stop <-chan struct{}) {
	ec := member.Etcd(cfg)
	renew := func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := ec.SetWithTTL(ctx, keys.MoveClone(cfg.PatroniScope), cfg.MemberName, moveCloneLeaseTTL); err != nil {
			pkglog.Warnf("renew the copy's lease: %v", err)
		}
	}
	renew()
	t := time.NewTicker(moveCloneLeaseTTL / 4 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case <-t.C:
			renew()
		}
	}
}

// ReconcileMoveSourceHosts keeps a following target pointed at its source's
// current members.
func ReconcileMoveSourceHosts(cfg *config.Config, ec *etcdmgr.Client) {
	src, moving, _ := cfg.MoveSource()
	if !moving {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	ips, err := fluxapi.New(cfg.FluxAPIURL).ListIPs(ctx, src.App)
	if err != nil || len(ips) == 0 {
		return
	}
	rec, err := readMoveRecord(ctx, ec, cfg.PatroniScope)
	if err != nil {
		return
	}
	following := ips
	if rec.Step == moveStepDone {
		following = nil
	}
	if err := member.RecordMoveSourceIPs(following); err != nil {
		pkglog.Warnf("record the source's members for WAL restores: %v", err)
	}
	if err := refreshSourceHosts(ctx, ec, cfg, ips); err != nil {
		pkglog.Warnf("follow the source's members: %v", err)
	}
}

// refreshSourceHosts points a following target at ips. It reads the move record
// after the config it edits: a cutover that starts in between has changed the
// config by the time this writes, and the write is refused.
func refreshSourceHosts(ctx context.Context, st moveStore, cfg *config.Config, ips []string) error {
	_, err := settings.UpdatePatroniConfig(ctx, st, keys.PatroniConfig(cfg.PatroniScope), func(raw string) (string, bool, error) {
		rec, err := readMoveRecord(ctx, st, cfg.PatroniScope)
		if err != nil {
			return "", false, err
		}
		return followSourceHosts(raw, ips, rec)
	})
	return err
}

// ReconcileMovedTo makes a source that moved away follow its target: it
// derives the target's certificates, trusts its CA, and keeps
// standby_cluster.host on the target's members.
func ReconcileMovedTo(cfg *config.Config, ec *etcdmgr.Client) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	raw, err := ec.Get(ctx, keys.MovedTo(cfg.PatroniScope))
	if err != nil {
		return
	}
	to, ok, err := ParseMovedTo(raw)
	if err != nil {
		pkglog.Warnf("%v", err)
	}
	if !ok {
		return
	}
	if cfg.TLSEnabled {
		if !files.Exists(paths.TargetCerts + "/ca/ca.crt") {
			if err := member.RunCertsScript(paths.CertsScript, cfg, to.App, paths.TargetCerts); err != nil {
				pkglog.Warnf("certificates of %s, which this cluster moved to: %v", to.App, err)
				return
			}
			pkglog.Infof("certificates of %s, which this cluster moved to, derived", to.App)
		}
		if _, err := refreshPeerCABundle(paths.PeerCABundle, member.PeerCAs(cfg)); err != nil {
			pkglog.Warnf("peer CA bundle: %v", err)
		}
	}
	ips, err := fluxapi.New(cfg.FluxAPIURL).ListIPs(ctx, to.App)
	if err != nil || len(ips) == 0 {
		return
	}
	if _, err := settings.UpdatePatroniConfig(ctx, ec, keys.PatroniConfig(cfg.PatroniScope), func(raw string) (string, bool, error) {
		return withStandbyHosts(raw, ips)
	}); err != nil {
		pkglog.Warnf("follow %s's members: %v", to.App, err)
	}
}

// refreshPeerCABundle rewrites the bundle at path when the CAs it should hold
// changed; it reports whether it did.
func refreshPeerCABundle(path string, cas []string) (bool, error) {
	tmp := path + ".next"
	if err := member.WritePeerCABundle(tmp, cas...); err != nil {
		return false, err
	}
	next, _ := os.ReadFile(tmp)
	if cur, err := os.ReadFile(path); err == nil && string(cur) == string(next) {
		return false, os.Remove(tmp)
	}
	return true, os.Rename(tmp, path)
}
