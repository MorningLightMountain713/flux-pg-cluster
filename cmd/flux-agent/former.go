package main

import (
	"context"
	"os"
	"slices"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	"github.com/RunOnFlux/flux-pg-cluster/internal/keys"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/patroni"
)

// A cluster remembers every address it ever had. Those it has replaced are its
// former members: they never answer again, and a recovery does not wait for
// them. Each member records them for itself, and only once its own data holds
// everything a former member can have held.

// recordFormerMembers brings this member's record up to date with etcd's member
// list, read with write quorum, and the addresses Flux lists. A replica has until
// ctx ends to reach the primary's position.
func recordFormerMembers(ctx context.Context, cfg *config.Config, ec *etcdmgr.Client, dataDir string, members []etcdmgr.Member, listed []string) error {
	return updateHistory(dataDir, func(h *clusterHistory) {
		absent := absentMembers(h.Members, members, listed)
		h.Former = intersect(h.Former, absent)
		if slices.Equal(h.Former, absent) {
			return
		}
		// The primary is asked after the member list was read: what it holds
		// includes every write the absent members can have acknowledged.
		if !holdsWhatThePrimaryDoes(ctx, cfg, ec, members, h.SystemID) {
			return
		}
		// Catching up takes a while; an address may have come back meanwhile.
		now, err := ec.MemberList(ctx)
		if err != nil {
			pkglog.Warnf("former members: %v", err)
			return
		}
		h.Former = absentMembers(absent, now, listed)
		pkglog.Infof("former members, not waited for in a recovery: %v", h.Former)
	})
}

// dropReturnedMembers takes the addresses Flux lists off the record. It needs no
// quorum: a member that is back may be one a recovery must wait for.
func dropReturnedMembers(dataDir string, listed []string) error {
	return updateHistory(dataDir, func(h *clusterHistory) {
		h.Former = absentMembers(h.Former, nil, listed)
	})
}

func formerMembers(dataDir string) []string {
	h, err := readHistory(dataDir)
	if err != nil && !os.IsNotExist(err) {
		pkglog.Warnf("former members: %v", err)
	}
	return h.Former
}

// absentMembers is which of ips neither etcd's member list nor listed names.
// None can be said to be absent while etcd has a member without an address.
func absentMembers(ips []string, members []etcdmgr.Member, listed []string) []string {
	present := unionIPs(listed)
	for _, m := range members {
		ip := extractHostFromURL(m.PeerURLs)
		if ip == "" {
			return nil
		}
		present = append(present, ip)
	}
	var absent []string
	for _, ip := range unionIPs(ips) {
		if !slices.Contains(present, ip) {
			absent = append(absent, ip)
		}
	}
	return absent
}

func intersect(a, b []string) []string {
	var both []string
	for _, s := range a {
		if slices.Contains(b, s) {
			both = append(both, s)
		}
	}
	return both
}

// holdsWhatThePrimaryDoes reports whether this member's data has reached the
// position the primary has now. The primary was elected as a holder of every
// acknowledged write. The leader key does not prove one: it outlives its holder,
// which may be back under its name with an empty volume.
func holdsWhatThePrimaryDoes(ctx context.Context, cfg *config.Config, ec *etcdmgr.Client, members []etcdmgr.Member, systemID string) bool {
	leader, err := ec.Get(ctx, keys.PatroniLeader(cfg.PatroniScope))
	if err != nil {
		pkglog.Warnf("read the leader key: %v", err)
		return false
	}
	ip := voterAddress(members, leader)
	if ip == "" {
		return false
	}
	primary, err := patroniInfo(ctx, cfg, ip)
	if err != nil || !isRunningPrimary(primary, systemID) {
		return false
	}
	if ip == cfg.MyIP {
		return true
	}
	for {
		if mine, err := patroniInfo(ctx, cfg, cfg.MyIP); err == nil && hasReached(mine, primary) {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(500 * time.Millisecond): // what is under way arrives
		}
	}
}

// voterAddress is the address of the started voting member of that name, or "".
func voterAddress(members []etcdmgr.Member, name string) string {
	m := etcdmgr.FindByName(members, name)
	if name == "" || m == nil || m.IsLearner || m.Unstarted {
		return ""
	}
	return extractHostFromURL(m.PeerURLs)
}

func patroniInfo(ctx context.Context, cfg *config.Config, ip string) (*patroni.NodeInfo, error) {
	host, port := patroniProbeTarget(cfg, ip)
	pc := patroni.New(cfg.SSLEnabled, port)
	defer pc.Close()
	return pc.GetInfo(ctx, host)
}

func isRunningPrimary(n *patroni.NodeInfo, systemID string) bool {
	return n.State == "running" && n.DatabaseSystemIdentifier == systemID && n.Xlog.Location != nil // which a replica has not
}

func hasReached(replica, primary *patroni.NodeInfo) bool {
	return replica.DatabaseSystemIdentifier == primary.DatabaseSystemIdentifier && replica.Timeline == primary.Timeline &&
		replica.Xlog.ReplayedLocation != nil && *replica.Xlog.ReplayedLocation >= *primary.Xlog.Location
}

// silentFormers names the members a recovery does not wait for: they do not
// answer, this member records them as former, and so does every answering holder
// of data that remembers them. Another's record may be newer than this one's.
func silentFormers(local nodeIdentity, results []peerIdentityResult) map[string]bool {
	silent := map[string]bool{}
	for _, r := range results {
		if r.Err != nil && slices.Contains(local.FormerMembers, r.IP) {
			silent[nodeNameFromIP(r.IP)] = true
		}
	}
	for _, r := range results {
		if r.Err != nil || r.Identity.PGDataEmpty {
			continue
		}
		former := nodeNames(r.Identity.FormerMembers)
		for _, name := range r.Identity.MembershipView {
			if !slices.Contains(former, name) {
				delete(silent, name)
			}
		}
	}
	return silent
}

// presentView is the members a node remembers, without the silent former ones
// and without those it alone knew and records as former.
func presentView(node nodeIdentity, expected []string, silent map[string]bool) []string {
	former := nodeNames(node.FormerMembers)
	var view []string
	for _, name := range node.MembershipView {
		if !silent[name] && (slices.Contains(expected, name) || !slices.Contains(former, name)) {
			view = append(view, name)
		}
	}
	return view
}

func nodeNames(ips []string) []string {
	names := make([]string, 0, len(ips))
	for _, ip := range ips {
		names = append(names, nodeNameFromIP(ip))
	}
	return names
}
