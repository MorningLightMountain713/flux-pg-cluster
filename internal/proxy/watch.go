package proxy

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/fence"
	"github.com/RunOnFlux/flux-pg-cluster/internal/identity"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
	"github.com/RunOnFlux/flux-pg-cluster/internal/patroni"
	"github.com/RunOnFlux/flux-pg-cluster/internal/pgdata"
)

// The proxy asks every member on its own, so a slow or lossy link delays only
// that member's answers, and routes on the latest of them: what an answer says
// counts at once, and only a lasting silence counts as nothing.
const (
	// answerBudget is how long one answer may take: TCP, TLS and the request
	// are three round trips, more with lost packets.
	answerBudget = 8 * time.Second
	// askedAtOnce is how many requests to one member may be under way, so one
	// that waits for a lost packet does not hold up the next.
	askedAtOnce = 2
	// silence is how old a member's latest answer may be, for the default
	// health interval. A primary cut off from the cluster is stopped by its
	// fence, not by the proxies, and none is promoted beside it before that.
	silence = 10 * time.Second
)

// answer is what a member's Patroni last said.
type answer struct {
	at    time.Time
	info  *patroni.NodeInfo
	leads bool // it holds the leader key
}

// proxyView is what the proxy knows about the cluster.
type proxyView struct {
	id      string   // the database this cluster is pinned to
	members []string // the current members; answers may come from former ones too
	answers map[string]answer
	limit   time.Duration // how old an answer may be
}

func (v proxyView) fresh(now time.Time) map[string]answer {
	out := map[string]answer{}
	for ip, a := range v.answers {
		if now.Sub(a.at) <= v.limit {
			out[ip] = a
		}
	}
	return out
}

// majority reports whether most of the current members answer. A proxy cut off
// from them could be beside a primary the rest has already replaced.
func (v proxyView) majority(now time.Time) (answering int, ok bool) {
	fresh := v.fresh(now)
	for _, ip := range v.members {
		if _, ok := fresh[ip]; ok {
			answering++
		}
	}
	return answering, seesMajority(answering, len(v.members))
}

// primary is the member that leads this cluster's database, or "". Of several,
// the newest timeline's was promoted last: another's answer is from before
// that, or comes from a primary that does not know yet. Two on one timeline, or
// one of another database, are a conflict and route nowhere.
func (v proxyView) primary(now time.Time) string {
	if _, ok := v.majority(now); !ok || v.id == "" {
		return ""
	}
	found, timeline, tie := "", -1, false
	for ip, a := range v.fresh(now) {
		if !a.leads || a.info.State != "running" {
			continue
		}
		if a.info.DatabaseSystemIdentifier != v.id {
			return ""
		}
		switch {
		case a.info.Timeline > timeline:
			found, timeline, tie = ip, a.info.Timeline, false
		case a.info.Timeline == timeline:
			tie = true
		}
	}
	if tie {
		return ""
	}
	return found
}

// memberAnswer is one request's outcome.
type memberAnswer struct {
	ip     string
	answer answer
	err    error
}

// proxyWatch keeps the proxy's view current and applies each change.
type proxyWatch struct {
	cfg      *config.Config
	target   *atomic.Value // the address new connections go to
	sessions *proxySessions

	view    proxyView
	asking  map[string]int
	results chan memberAnswer
	moved   string // the target of a move away, while this cluster has no primary
	movedAt time.Time
	seeking bool
	movedTo chan string
	stopped chan struct{}
}

func newProxyWatch(cfg *config.Config, target *atomic.Value, sessions *proxySessions) *proxyWatch {
	interval := time.Duration(max(cfg.ProxyPrimaryLookupInterval, 1)) * time.Second
	return &proxyWatch{cfg: cfg, target: target, sessions: sessions, asking: map[string]int{},
		results: make(chan memberAnswer), movedTo: make(chan string), stopped: make(chan struct{}),
		view: proxyView{answers: map[string]answer{}, limit: max(silence, 3*interval+time.Second)}}
}

// run asks and applies until ctx ends.
func (w *proxyWatch) run(ctx context.Context) {
	defer close(w.stopped)
	ticker := time.NewTicker(time.Duration(max(w.cfg.ProxyPrimaryLookupInterval, 1)) * time.Second)
	defer ticker.Stop()
	w.ask(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			w.ask(ctx)
			w.apply(ctx, true)
		case r := <-w.results:
			w.take(r)
			w.apply(ctx, false)
		case to := <-w.movedTo:
			w.seeking, w.moved, w.movedAt = false, to, time.Now()
			w.apply(ctx, false)
		}
	}
}

// ask reloads the membership and sends each member a request. The membership
// comes from /etc/cluster_env through a copy: the acceptor reads the shared
// configuration.
func (w *proxyWatch) ask(ctx context.Context) {
	cfg := *w.cfg
	if err := config.LoadClusterEnv(&cfg); err != nil {
		pkglog.Warnf("proxy: could not reload %s: %v", config.ClusterEnvFile, err)
	}
	ips, err := identity.DiscoveryIPsAt(&cfg, pgdata.DataDir(), member.CandidateIPs(&cfg))
	if err != nil {
		w.view.id = ""
		return
	}
	if w.view.id, err = identity.ExpectedSystemID(&cfg); err != nil {
		pkglog.Warnf("proxy blocked: %v", err)
		return
	}
	// The majority is of the present members; ips also holds every member this
	// one remembers.
	w.view.members = member.PresentMembers(&cfg)
	for ip := range w.view.answers {
		if !slices.Contains(ips, ip) {
			delete(w.view.answers, ip)
		}
	}
	for _, ip := range ips {
		if w.asking[ip] < askedAtOnce {
			w.asking[ip]++
			go func() {
				a, err := askMember(ctx, &cfg, ip)
				select {
				case w.results <- memberAnswer{ip, a, err}:
				case <-w.stopped:
				}
			}()
		}
	}
}

// askMember asks one member's Patroni whether it leads.
func askMember(ctx context.Context, cfg *config.Config, ip string) (answer, error) {
	ctx, cancel := context.WithTimeout(ctx, answerBudget)
	defer cancel()
	host, port := member.PatroniProbeTarget(cfg, ip)
	pc := patroni.NewPatient(cfg.TLSEnabled, port, answerBudget)
	defer pc.Close()
	asked := time.Now()
	info, leads, err := pc.Primary(ctx, host)
	return answer{at: asked, info: info, leads: leads}, err
}

// take records an answer. An answer counts from when it was asked for, so one
// that was overtaken by a later request's changes nothing. A refused connection
// is an answer too: nothing serves Patroni's API there.
func (w *proxyWatch) take(r memberAnswer) {
	w.asking[r.ip]--
	if last, ok := w.view.answers[r.ip]; ok && last.at.After(r.answer.at) {
		return
	}
	switch {
	case r.err == nil:
		w.view.answers[r.ip] = r.answer
	case errors.Is(r.err, syscall.ECONNREFUSED):
		delete(w.view.answers, r.ip)
	}
}

// apply routes by the current view. onTick also looks for the target of a move
// away when this cluster has no primary.
func (w *proxyWatch) apply(ctx context.Context, onTick bool) {
	now := time.Now()
	w.stopIfReplaced(ctx, now)
	found := w.view.primary(now)
	answering, majority := w.view.majority(now)
	if found == "" && majority && w.view.id != "" {
		if now.Sub(w.movedAt) <= w.view.limit {
			found = w.moved
		}
		if onTick && !w.seeking {
			w.seeking = true
			cfg, id := *w.cfg, w.view.id
			go func() {
				mctx, cancel := context.WithTimeout(ctx, movedToLookupBudget)
				defer cancel()
				to := movedToPrimary(mctx, &cfg, id)
				select {
				case w.movedTo <- to:
				case <-w.stopped:
				}
			}()
		}
	}
	prev, _ := w.target.Load().(string)
	if !majority && prev != "" {
		pkglog.Warnf("proxy: %d of %d members answer, no majority; not routing", answering, len(w.view.members))
	}
	if found != prev {
		w.target.Store(found)
		pkglog.Infof("proxy: verified primary changed: %q -> %q", prev, found)
	}
	w.sessions.apply(found)
}

// stopIfReplaced stops this member's PostgreSQL when another member leads on a
// newer timeline. The latest answer about this member can be from before it was
// promoted itself, so it is asked once more.
func (w *proxyWatch) stopIfReplaced(ctx context.Context, now time.Time) {
	by := replacedBy(w.cfg.MemberAddress, w.view.fresh(now))
	if by == "" {
		return
	}
	again, err := askMember(ctx, w.cfg, w.cfg.MemberAddress)
	if err != nil {
		return
	}
	w.view.answers[w.cfg.MemberAddress] = again
	if replacedBy(w.cfg.MemberAddress, w.view.fresh(time.Now())) != by {
		return
	}
	timeline := w.view.answers[by].info.Timeline
	if err := fence.Stop(paths.FenceSocket); err != nil {
		pkglog.Warnf("proxy: %s replaced this primary on timeline %d; stopping PostgreSQL: %v", by, timeline, err)
		return
	}
	pkglog.Warnf("proxy: %s replaced this primary on timeline %d; PostgreSQL stopped", by, timeline)
}

// replacedBy names a member that holds the leader key as primary on a newer
// timeline of the database this member still runs as primary, or "". A primary
// is on an older timeline than another only after that one was promoted in its
// place, so a member that does not answer, or answers late, says nothing.
func replacedBy(me string, answers map[string]answer) string {
	mine, ok := answers[me]
	if !ok || mine.info.State != "running" || mine.info.Role != "primary" || mine.info.Timeline <= 0 ||
		mine.info.DatabaseSystemIdentifier == "" {
		return ""
	}
	for ip, a := range answers {
		if ip != me && a.leads && a.info.State == "running" && a.info.Timeline > mine.info.Timeline &&
			a.info.DatabaseSystemIdentifier == mine.info.DatabaseSystemIdentifier {
			return ip
		}
	}
	return ""
}
