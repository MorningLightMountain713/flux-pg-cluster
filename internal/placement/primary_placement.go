package placement

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	"github.com/RunOnFlux/flux-pg-cluster/internal/keys"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
	"github.com/RunOnFlux/flux-pg-cluster/internal/patroni"
	"github.com/RunOnFlux/flux-pg-cluster/internal/pg"
	"github.com/RunOnFlux/flux-pg-cluster/internal/settings"
	"github.com/RunOnFlux/flux-pg-cluster/internal/version"
)

// A commit waits for the nearest synchronous_node_count replicas, so a primary
// far from every other member makes each write wait for the long link. Such a
// primary hands over to a member that has another near it.
const (
	// placementGainMS and placementGainFactor are the least a hand-over must
	// take off a commit's round trip, both.
	placementGainMS     = 50
	placementGainFactor = 2
)

// primaryView is what the primary's agent knows of the cluster's links and
// clients.
type primaryView struct {
	Me        string
	Members   []string
	NodeCount int                       // replicas a commit waits for
	RTT       map[string]map[string]int // ms, by the member that measured it and the other end
	Clients   map[string]int            // client connections by the member they come from
	Elsewhere int                       // client connections from anywhere else
}

// link is the round trip between two members, the lower of what its two ends
// measured: a busy uplink lengthens its own member's figures.
func (v primaryView) link(a, b string) (int, bool) {
	ab, ba := v.RTT[a][b], v.RTT[b][a]
	if ab == 0 || ba != 0 && ba < ab {
		ab = ba
	}
	return ab, ab != 0
}

// commitRTT is how long a commit on a member waits for its replicas.
func (v primaryView) commitRTT(on string) (int, bool) {
	var rtts []int
	for _, m := range v.Members {
		if m == on {
			continue
		}
		rtt, ok := v.link(on, m)
		if !ok {
			return 0, false
		}
		rtts = append(rtts, rtt)
	}
	n := min(max(v.NodeCount, 1), len(rtts))
	if n == 0 {
		return 0, false
	}
	sort.Ints(rtts)
	return rtts[n-1], true
}

// clientRTT is the sum over client connections of the round trip to a primary
// on a member.
func (v primaryView) clientRTT(on string) int {
	sum := 0
	for from, n := range v.Clients {
		if from != on {
			rtt, _ := v.link(from, on)
			sum += n * rtt
		}
	}
	return sum
}

// commitGain reports whether every other member would take enough off a
// commit's wait, with the commit round trips here and on the worst of them.
// Every one, because Patroni's switchover without a named candidate, the only
// kind that compares WAL and counts votes, may promote any that has caught up.
func (v primaryView) commitGain() (gain bool, here, there int) {
	here, ok := v.commitRTT(v.Me)
	if !ok {
		return false, 0, 0
	}
	for _, m := range v.Members {
		if m == v.Me {
			continue
		}
		rtt, ok := v.commitRTT(m)
		if !ok || here-rtt < placementGainMS || here < placementGainFactor*rtt {
			return false, here, 0
		}
		there = max(there, rtt)
	}
	return true, here, there
}

// clientsKeep is why the view's clients keep this primary where it is, or ""
// when they do not: most of them come from no member, or their round trips
// would sum to more with another member primary.
func (v primaryView) clientsKeep() string {
	known := 0
	for _, n := range v.Clients {
		known += n
	}
	if v.Elsewhere > known {
		return fmt.Sprintf("%d of its client connections came from no member and %d from members", v.Elsewhere, known)
	}
	here := v.clientRTT(v.Me)
	for _, m := range v.Members {
		if there := v.clientRTT(m); m != v.Me && there > here {
			return fmt.Sprintf("its clients' round trips sum to %d ms here and would to %d ms with %s primary", here, there, m)
		}
	}
	return ""
}

// placementCheck is what one reconcile found.
type placementCheck struct {
	known       bool        // the cluster was healthy and could be read
	gain        bool        // every other member would take enough off a commit's wait
	here, there int         // commit round trips in ms: here, and at most elsewhere
	view        primaryView // the links, and the clients connected at this check
}

// PlacementHold is how long a commit has waited longer on this primary, and
// the clients its checks found in that time.
type PlacementHold struct {
	since     time.Time
	last      time.Time      // the last check that found it so
	clients   map[string]int // client connections by member, summed over the checks
	elsewhere int            // and those from anywhere else
}

// PlacementState is what the cycle keeps about this primary's placement.
type PlacementState struct {
	Hold        PlacementHold
	handingOver atomic.Bool // while a hand-over is under way
}

// observe takes one check and reports whether a hand-over is due. The hold
// lasts while every check that could tell finds the commit gain, none of them
// more than maxGap apart. A check that could not tell, for a member that does
// not stream or an answer that did not come, decides nothing: over a lossy
// link some always fail. Once the gain has lasted hold, the clients of all its
// checks together decide: a client that connects per request is in some checks
// and not in others. Kept by them, the hold ends and the next check begins
// another. It logs when a hold begins and why it ends.
func (h *PlacementHold) observe(now time.Time, c placementCheck, hold, maxGap time.Duration) bool {
	end := func(why string) {
		if !h.since.IsZero() {
			pkglog.Infof("primary placement: this member stays primary: %s", why)
		}
		*h = PlacementHold{}
	}
	if !h.since.IsZero() && now.Sub(h.last) > maxGap {
		end("the cluster was not healthy for " + now.Sub(h.last).Round(time.Second).String())
	}
	if !c.known {
		return false
	}
	if !c.gain {
		end("a commit would not wait enough less on every other member")
		return false
	}
	h.last = now
	if h.since.IsZero() {
		h.since, h.clients = now, map[string]int{}
		pkglog.Infof("primary placement: a commit waits %d ms here and at most %d ms on any other member; "+
			"handing over if that lasts %s and its clients in that time are no further from another member", c.here, c.there, hold)
	}
	for from, n := range c.view.Clients {
		h.clients[from] += n
	}
	h.elsewhere += c.view.Elsewhere
	if now.Sub(h.since) < hold {
		return false
	}
	over := c.view
	over.Clients, over.Elsewhere = h.clients, h.elsewhere
	if why := over.clientsKeep(); why != "" {
		end("over the last " + now.Sub(h.since).Round(time.Second).String() + " " + why)
		return false
	}
	return true
}

// placementDue reports whether the last hand-over, "member@unix time" in etcd,
// is at least interval ago. A time in the future is a wrong clock's: it counts
// from now at the latest, and is waited out once.
func placementDue(record string, now time.Time, interval time.Duration) bool {
	if record == "" {
		return true
	}
	_, at, _ := strings.Cut(record, "@")
	unix, err := strconv.ParseInt(strings.TrimSpace(at), 10, 64)
	if err != nil {
		return true
	}
	age := now.Sub(time.Unix(unix, 0))
	return age >= interval || age < -interval
}

// ReconcilePrimaryPlacement hands this primary over to a better placed member.
func ReconcilePrimaryPlacement(cfg *config.Config, ec *etcdmgr.Client, stable bool, st *PlacementState) {
	if !cfg.PrimaryPlacement || st.handingOver.Load() {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var c placementCheck
	if stable {
		c = checkPlacement(ctx, cfg, ec)
	}
	interval := time.Duration(cfg.ReconcileIntervalSeconds) * time.Second
	if !st.Hold.observe(time.Now(), c, cfg.PrimaryPlacementWorseFor, 3*interval+time.Minute) {
		return
	}
	last, err := ec.Get(ctx, keys.PrimaryPlacement(cfg.PatroniScope))
	if err != nil || !placementDue(strings.TrimSpace(last), time.Now(), cfg.PrimaryPlacementBetweenHandovers) {
		return
	}
	pkglog.Infof("primary placement: a commit waited %d ms here for %s and would wait at most %d ms elsewhere; "+
		"filling the WAL segment before the hand-over", c.here, cfg.PrimaryPlacementWorseFor, c.there)
	st.Hold = PlacementHold{}
	// Beside the reconcile loop: filling the WAL segment takes minutes over a
	// slow link.
	st.handingOver.Store(true)
	own := *cfg
	go func() {
		defer st.handingOver.Store(false)
		handOver(&own, ec)
	}()
}

func checkPlacement(ctx context.Context, cfg *config.Config, ec *etcdmgr.Client) placementCheck {
	pc := member.Patroni(cfg)
	defer pc.Close()
	v, ok := gatherPlacement(ctx, cfg, ec, pc)
	if !ok {
		return placementCheck{}
	}
	gain, here, there := v.commitGain()
	return placementCheck{known: true, gain: gain, here: here, there: there, view: v}
}

const (
	// confirmTries and confirmPause bound the look after the WAL segment is
	// filled: a check that cannot tell is asked again that often, that far apart.
	confirmTries = 24
	confirmPause = 5 * time.Second
)

// confirmGain is the look after the WAL segment is filled: the first check
// that can tell decides. One that cannot, for a replica that has fallen behind
// the filling or an answer that did not come, is asked again, as in the hold:
// the minutes spent filling are not thrown away for it.
func confirmGain(check func() placementCheck, pause func(time.Duration), tries int) (c placementCheck, why string) {
	for range tries {
		if c = check(); c.known {
			if !c.gain {
				return c, "a commit would no longer wait enough less on every other member"
			}
			return c, ""
		}
		pause(confirmPause)
	}
	return c, "the cluster could not be read"
}

// handOver fills the current WAL segment, checks once more that the cluster is
// healthy and a commit still waits longer here, records the hand-over and asks
// Patroni for a switchover. The clients were weighed over the hold. The record
// is what allows one hand-over an interval, so it is written only for a
// switchover that is asked for.
func handOver(cfg *config.Config, ec *etcdmgr.Client) {
	ctx, cancel := context.WithTimeout(context.Background(), segmentFillBudget+5*time.Minute)
	defer cancel()
	if err := fillSegment(ctx, func(q string) (string, error) { return pg.LocalQuery(cfg.PostgresPort, q) }, time.Sleep); err != nil {
		pkglog.Warnf("primary placement: fill the WAL segment: %v; not handing over", err)
		return
	}
	c, why := confirmGain(func() placementCheck {
		checkCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		return checkPlacement(checkCtx, cfg, ec)
	}, time.Sleep, confirmTries)
	if why != "" {
		pkglog.Infof("primary placement: not handing over: %s", why)
		return
	}
	key := keys.PrimaryPlacement(cfg.PatroniScope)
	last, err := ec.Get(ctx, key)
	if last = strings.TrimSpace(last); err != nil || !placementDue(last, time.Now(), cfg.PrimaryPlacementBetweenHandovers) {
		pkglog.Infof("primary placement: not handing over: another hand-over was recorded meanwhile")
		return
	}
	record := fmt.Sprintf("%s@%d", cfg.MemberName, time.Now().Unix())
	if last == "" {
		err = ec.CreateIfAbsent(ctx, key, record)
	} else {
		err = ec.CompareAndSwap(ctx, key, last, record)
	}
	if err != nil {
		pkglog.Warnf("primary placement: record the hand-over: %v", err)
		return
	}
	pkglog.Infof("primary placement: a commit waits %d ms here and would wait at most %d ms elsewhere; handing over", c.here, c.there)
	// Patroni answers once the new primary leads.
	pc := patroni.NewPatient(cfg.TLSEnabled, cfg.PatroniAPIPort, time.Minute)
	defer pc.Close()
	if err := pc.Switchover(ctx, "127.0.0.1", cfg.MemberName, ""); err != nil {
		pkglog.Warnf("primary placement: switchover: %v", err)
	}
}

const (
	// segmentLeft is how much of its WAL segment a primary may leave unused
	// when it hands over.
	segmentLeft = 512 << 10
	// segmentPiece is written at once: commits behind it wait until a replica
	// has it.
	segmentPiece      = 32 << 10
	segmentFillBudget = 15 * time.Minute
)

// fillSegment uses up the current WAL segment but for segmentLeft. With
// archiving on, PostgreSQL switches to a new segment as it shuts down and sends
// every replica the whole of the old one, unused rest included, before it is
// down: at 165 ms and 1 % loss, half a minute for a part of its 16 MB. Written
// beforehand, in pieces and only while every replica keeps up, it costs no time
// without a primary.
func fillSegment(ctx context.Context, sql func(string) (string, error), sleep func(time.Duration)) error {
	ctx, cancel := context.WithTimeout(ctx, segmentFillBudget)
	defer cancel()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		row, err := sql("SELECT s.size - pg_wal_lsn_diff(pg_current_wal_insert_lsn(), '0/0') % s.size, " +
			"(SELECT coalesce(max(pg_wal_lsn_diff(pg_current_wal_insert_lsn(), flush_lsn)), 0) FROM pg_stat_replication) " +
			"FROM (SELECT setting::bigint AS size FROM pg_settings WHERE name = 'wal_segment_size') s")
		if err != nil {
			return err
		}
		l, b, _ := strings.Cut(strings.TrimSpace(row), "|")
		left, err1 := strconv.ParseInt(l, 10, 64)
		behind, err2 := strconv.ParseInt(b, 10, 64)
		if err1 != nil || err2 != nil {
			return fmt.Errorf("unexpected row %q", row)
		}
		switch {
		case behind > segmentPiece:
			sleep(200 * time.Millisecond)
		case left <= segmentLeft:
			return nil
		default:
			if _, err := sql(fmt.Sprintf("SELECT pg_logical_emit_message(true, 'flux-agent', repeat('x', %d))",
				min(segmentPiece, left-segmentLeft/2))); err != nil {
				return err
			}
		}
	}
}

// gatherPlacement reads the cluster, and reports false unless it could and this
// member is the primary of a healthy cluster with nothing else under way.
func gatherPlacement(ctx context.Context, cfg *config.Config, ec *etcdmgr.Client, pc *patroni.Client) (primaryView, bool) {
	v := primaryView{Me: cfg.MemberName, NodeCount: settings.SynchronousNodeCount(cfg), RTT: map[string]map[string]int{}}
	if cfg.PatroniSynchronousModeValue() == false { // commits wait for no replica
		return v, false
	}
	info, err := pc.GetInfo(ctx, "127.0.0.1")
	if err != nil || info.Role != "primary" || info.State != "running" || info.Pause {
		return v, false
	}
	c, err := pc.Cluster(ctx, "127.0.0.1")
	if err != nil {
		return v, false
	}
	list, err := ec.MemberList(ctx)
	if err != nil || !everyMemberServes(cfg.MemberName, c.Members, list) {
		return v, false
	}
	if standby, err := settings.PatroniStandbyCluster(ctx, cfg, ec); err != nil || standby {
		return v, false
	}
	if lease, err := ec.Get(ctx, keys.LayoutConvert(cfg.PatroniScope)); err != nil || strings.TrimSpace(lease) != "" {
		return v, false
	}
	byAddress := map[string]string{}
	for _, m := range c.Members {
		v.Members = append(v.Members, m.Name)
		byAddress[m.Host] = m.Name
		raw, err := ec.Get(ctx, keys.Image(cfg.PatroniScope, m.Name))
		var adv settings.MemberAdvert
		if err != nil || raw == "" || settings.DecodeEtcdJSON(raw, &adv) != nil {
			return v, false
		}
		// Another image or a major upgrade is on its way through the members.
		if adv.Version != version.Number || adv.Target != "" || adv.RootLayout {
			return v, false
		}
		v.RTT[m.Name] = adv.Links
	}
	rows, err := pg.LocalQuery(cfg.PostgresPort, "SELECT host(client_addr), count(*) FROM pg_stat_activity WHERE backend_type = 'client backend' "+
		"AND client_addr IS NOT NULL AND application_name NOT LIKE 'Patroni%' AND application_name <> "+pg.Literal(member.AgentApplicationName)+" GROUP BY 1")
	if err != nil {
		return v, false
	}
	v.Clients, v.Elsewhere = locateClients(rows, v.Me, byAddress, readTunnels(paths.ProxyTunnels))
	return v, true
}

// everyMemberServes reports whether me leads, every other etcd member runs in
// Patroni, streams, and is in the synchronous quorum.
func everyMemberServes(me string, members []patroni.ClusterMember, etcd []etcdmgr.Member) bool {
	serves := map[string]bool{}
	for _, m := range members {
		if m.Name == me {
			serves[me] = m.Role == "leader" && m.State == "running"
		} else {
			serves[m.Name] = m.State == "streaming" && (m.Role == "quorum_standby" || m.Role == "sync_standby")
		}
	}
	for _, m := range etcd {
		if m.Unstarted || m.IsLearner || !serves[m.Name] {
			return false
		}
	}
	return len(etcd) == len(members)
}

// readTunnels is how many clients this member's proxy takes in tunnels, by the
// address each comes from; none when the proxy wrote nothing.
func readTunnels(path string) map[string]int {
	tunnels := map[string]int{}
	if b, err := os.ReadFile(path); err == nil {
		_ = json.Unmarshal(b, &tunnels)
	}
	return tunnels
}

// locateClients counts client connections, "address|count" rows, by member. A
// member's proxy connects from that member's address, or in a tunnel, which
// PostgreSQL sees at loopback; this member's own clients come from loopback, and
// an app's beside it on its host from a private address.
func locateClients(rows, me string, byAddress map[string]string, tunnels map[string]int) (clients map[string]int, elsewhere int) {
	clients = map[string]int{}
	for _, row := range strings.Split(rows, "\n") {
		address, count, _ := strings.Cut(strings.TrimSpace(row), "|")
		n, err := strconv.Atoi(count)
		if err != nil {
			continue
		}
		ip := net.ParseIP(address)
		switch {
		case byAddress[address] != "":
			clients[byAddress[address]] += n
		case ip != nil && ip.IsLoopback():
			for from, open := range tunnels {
				if name := byAddress[from]; name != "" {
					open = min(open, n)
					clients[name] += open
					n -= open
				}
			}
			clients[me] += n
		case ip != nil && ip.IsPrivate():
			clients[me] += n
		default:
			elsewhere += n
		}
	}
	return clients, elsewhere
}
