package main

import (
	"context"
	"errors"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
)

// moveCloneLeaseTTL is how long the copier's lease outlives its last renewal.
const moveCloneLeaseTTL = 60

func moveCloneLeaseKey(scope string) string    { return "/flux-pg/" + scope + "/move/clone" }
func patroniInitializeKey(scope string) string { return "/patroni/" + scope + "/initialize" }

// initObservation is one sighting of Patroni's initialize key and the copier's lease.
type initObservation struct {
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
func initializeKeyStranded(prev, cur initObservation) bool {
	stranded := func(o initObservation) bool { return o.Exists && o.Value == "" && !o.LeaseAlive }
	return stranded(prev) && stranded(cur) && prev.ModRev == cur.ModRev
}

var lastInitObservation initObservation

// reconcileMoveInitialize releases a moving cluster's initialize key left by a
// copier that is gone, so the next Patroni cycle races to copy again.
func reconcileMoveInitialize(cfg *config.Config, ec *etcdmgr.Client) {
	if _, moving, _ := cfg.MoveSource(); !moving {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	init, err := ec.GetRevisioned(ctx, patroniInitializeKey(cfg.PatroniScope))
	if err != nil {
		return
	}
	lease, err := ec.GetRevisioned(ctx, moveCloneLeaseKey(cfg.PatroniScope))
	if err != nil {
		return
	}
	cur := initObservation{Exists: init.ModRev != 0, Value: init.Value, ModRev: init.ModRev, LeaseAlive: lease.ModRev != 0}
	prev := lastInitObservation
	lastInitObservation = cur
	if !initializeKeyStranded(prev, cur) {
		return
	}
	err = ec.DeleteIfModRev(ctx, patroniInitializeKey(cfg.PatroniScope), cur.ModRev)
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
	ec := localEtcd(cfg)
	renew := func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := ec.SetWithTTL(ctx, moveCloneLeaseKey(cfg.PatroniScope), cfg.MyName, moveCloneLeaseTTL); err != nil {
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
