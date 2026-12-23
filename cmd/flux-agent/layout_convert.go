package main

import (
	"context"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	"github.com/RunOnFlux/flux-pg-cluster/internal/files"
	"github.com/RunOnFlux/flux-pg-cluster/internal/keys"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
	"github.com/RunOnFlux/flux-pg-cluster/internal/patroni"
	"github.com/RunOnFlux/flux-pg-cluster/internal/proc"
)

// A cluster whose data is at the volume's root is moved, one member at a time,
// into the versioned layout (pg<major>/ beside the WAL archive), so every
// cluster runs one layout. A member converts once every voting member runs a
// release that converts (no member is left facing a layout it cannot read), no
// major upgrade is in flight, the Flux membership is stable and the cluster is
// healthy; replicas convert
// first, one at a time under the cluster's conversion lease, and the primary
// hands over to a converted quorum standby before it converts as a replica.
// The move is the journaled one a major upgrade uses: renames on one
// filesystem, finished at the next start if interrupted.

// layoutLeaseStale is how old a lease may be before another member takes it:
// its holder died and did not come back to clear it.
const layoutLeaseStale = 30 * time.Minute

// rootLayout reports whether this member's cluster is at the volume's root.
func rootLayout() bool {
	return pgDataDir() == paths.PostgresMount && files.Exists(filepath.Join(paths.PostgresMount, "PG_VERSION"))
}

type layoutAction string

const (
	layoutNone       layoutAction = ""
	layoutConvert    layoutAction = "convert"
	layoutSwitchover layoutAction = "switchover"
	layoutRelease    layoutAction = "release"
)

// layoutView is one member's observation for the conversion.
type layoutView struct {
	Me            string
	Root          bool   // this member's data is at the root
	Role          string // this member's Patroni role
	Streaming     bool   // this member is a replica receiving WAL, or the running primary
	Members       []string
	Adverts       map[string]memberAdvert
	UpgradeActive bool
	Stable        bool     // the Flux membership has held for the stability cycles
	Healthy       bool     // every member running, every replica streaming
	Standbys      []string // members a switchover may go to (quorum or sync standbys)
	LeaseHolder   string   // "" when no member holds the lease
	LeaseAge      time.Duration
	// StandbyCluster: the cluster follows another (a move); it converts after.
	StandbyCluster bool
}

// decideLayout returns this member's next step and, for a switchover, its
// candidate.
func decideLayout(v layoutView) (layoutAction, string) {
	if !v.Root {
		if v.LeaseHolder == v.Me && v.Streaming {
			return layoutRelease, ""
		}
		return layoutNone, ""
	}
	if len(v.Members) == 0 || v.UpgradeActive || !v.Stable || !v.Healthy || v.StandbyCluster {
		return layoutNone, ""
	}
	for _, m := range v.Members {
		if !v.Adverts[m].LayoutConvert {
			return layoutNone, ""
		}
	}
	if v.Role == "primary" || v.Role == "master" {
		for _, m := range v.Members {
			if m != v.Me && v.Adverts[m].RootLayout {
				return layoutNone, "" // replicas first
			}
		}
		for _, s := range v.Standbys {
			if !v.Adverts[s].RootLayout {
				return layoutSwitchover, s
			}
		}
		return layoutNone, ""
	}
	if v.Role != "replica" {
		return layoutNone, ""
	}
	if v.LeaseHolder != "" && v.LeaseHolder != v.Me && v.LeaseAge < layoutLeaseStale {
		return layoutNone, ""
	}
	return layoutConvert, ""
}

func encodeLease(member string, at time.Time) string {
	return member + "@" + strconv.FormatInt(at.Unix(), 10)
}

func decodeLease(raw string, now time.Time) (string, time.Duration) {
	member, at, ok := strings.Cut(strings.TrimSpace(raw), "@")
	if !ok {
		return "", 0
	}
	n, err := strconv.ParseInt(at, 10, 64)
	if err != nil {
		return member, layoutLeaseStale
	}
	return member, now.Sub(time.Unix(n, 0))
}

// reconcileLayout takes this member's next conversion step. Nothing changes
// when the cluster cannot be read.
func reconcileLayout(cfg *config.Config, ec *etcdmgr.Client, stable bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	v := layoutView{Me: cfg.MyName, Root: rootLayout(), Stable: stable, Adverts: map[string]memberAdvert{}}
	pc := patroni.New(cfg.SSLEnabled, cfg.PatroniAPIPort)
	defer pc.Close()
	info, err := pc.GetInfo(ctx, "127.0.0.1")
	if err != nil {
		return
	}
	v.Role = info.Role
	v.Streaming = (info.Role == "replica" && info.ReplicationState == "streaming") ||
		((info.Role == "primary" || info.Role == "master") && info.State == "running")
	raw, err := ec.Get(ctx, keys.LayoutConvert(cfg.PatroniScope))
	if err != nil {
		return
	}
	v.LeaseHolder, v.LeaseAge = decodeLease(raw, time.Now())
	if v.StandbyCluster, err = patroniStandbyCluster(ctx, cfg, ec); err != nil {
		return
	}
	if v.Root {
		list, err := ec.MemberList(ctx)
		if err != nil {
			return
		}
		for _, m := range list {
			if m.Name == "" || m.IsLearner || m.Unstarted {
				continue
			}
			v.Members = append(v.Members, m.Name)
			a, err := ec.Get(ctx, keys.Image(cfg.PatroniScope, m.Name))
			if err != nil {
				return
			}
			var adv memberAdvert
			if a != "" && decodeEtcdJSON(a, &adv) == nil {
				v.Adverts[m.Name] = adv
			}
		}
		if rec, err := ec.Get(ctx, keys.Upgrade(cfg.PatroniScope)); err != nil {
			return
		} else if strings.TrimSpace(rec) != "" {
			var r upgradeRecord
			v.UpgradeActive = decodeEtcdJSON(rec, &r) != nil || upgradeActive(&r)
		}
		c, err := pc.Cluster(ctx, "127.0.0.1")
		if err != nil {
			return
		}
		v.Healthy = len(c.Members) == len(v.Members)
		for _, m := range c.Members {
			if m.State != "running" && m.State != "streaming" {
				v.Healthy = false
			}
			if m.Role == "quorum_standby" || m.Role == "sync_standby" {
				v.Standbys = append(v.Standbys, m.Name)
			}
		}
	}
	act, candidate := decideLayout(v)
	switch act {
	case layoutRelease:
		if err := ec.RM(ctx, keys.LayoutConvert(cfg.PatroniScope)); err == nil {
			pkglog.Infof("layout: converted and streaming; conversion lease released")
		}
	case layoutSwitchover:
		pkglog.Infof("layout: every replica runs the versioned layout; handing over to %s before converting", candidate)
		// No named candidate: Patroni promotes a named one without comparing WAL,
		// and every replica runs the versioned layout.
		if err := pc.Switchover(ctx, "127.0.0.1", v.Me, ""); err != nil {
			pkglog.Warnf("layout: switchover: %v", err)
		}
	case layoutConvert:
		lease := encodeLease(v.Me, time.Now())
		if v.LeaseHolder == "" {
			err = ec.CreateIfAbsent(ctx, keys.LayoutConvert(cfg.PatroniScope), lease)
		} else {
			err = ec.CompareAndSwap(ctx, keys.LayoutConvert(cfg.PatroniScope), strings.TrimSpace(raw), lease)
		}
		if err != nil {
			return
		}
		pkglog.Section("LAYOUT CONVERSION")
		if err := convertToVersionedLayout(cfg); err != nil {
			pkglog.Errorf("layout: %v", err)
		}
	}
}

// convertToVersionedLayout stops Patroni (PostgreSQL shuts down cleanly),
// moves the root cluster into pg<major>/, renders Patroni's configuration for
// it and starts Patroni again.
func convertToVersionedLayout(cfg *config.Config) error {
	major, err := dataPostgresMajor(paths.PostgresMount)
	if err != nil {
		return err
	}
	if err := stopPatroni(); err != nil {
		return err
	}
	dir, err := moveRootCluster(paths.PostgresMount, major)
	if err != nil {
		proc.Start(proc.Patroni)
		return err
	}
	pkglog.Infof("layout: moved PostgreSQL %s into %s", major, dir)
	if err := renderPatroniConfig(paths.PatroniTemplate, paths.PatroniConfig, cfg,
		filepath.Join(paths.PostgresRoot, major, "bin"), dir); err != nil {
		return err
	}
	proc.Start(proc.Patroni)
	return nil
}
