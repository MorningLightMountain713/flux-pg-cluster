package wal

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	"github.com/RunOnFlux/flux-pg-cluster/internal/keys"
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
)

// Under quorum commit Patroni's /sync key names the leader and the members
// that confirm its writes. A member that takes the leader key writes itself
// into /sync in its next cycle, not before it promotes: until then /sync names
// the leader before it, and Patroni lets the member /sync names promote with
// no other member answering. A leader that ends within its first cycle so
// leaves the leader before it free to promote without what the short-lived
// leader acknowledged. Before a promotion, a member that /sync names, and
// after whose /sync another member took the leader key, therefore needs other
// members' answers, as a member that /sync does not name as leader does. Only
// a leader writes /sync, so a promotion refused here leaves the next attempt
// the same question.

// syncState is Patroni's /sync key.
type syncState struct {
	Leader string
	Voters []string // the members that confirm the leader's writes
	Quorum int      // how many of them a member that would lead must hear
}

// parseSyncState reads the /sync key; ok is false for a key that is empty or
// unreadable.
func parseSyncState(raw string) (state syncState, ok bool) {
	var key struct {
		Leader      string  `json:"leader"`
		SyncStandby *string `json:"sync_standby"`
		Quorum      int     `json:"quorum"`
	}
	if strings.TrimSpace(raw) == "" || json.Unmarshal([]byte(raw), &key) != nil {
		return syncState{}, false
	}
	state = syncState{Leader: key.Leader, Quorum: key.Quorum}
	if key.SyncStandby != nil {
		for _, name := range strings.Split(*key.SyncStandby, ",") {
			if name = strings.TrimSpace(name); name != "" {
				state.Voters = append(state.Voters, name)
			}
		}
	}
	return state, true
}

// tookKeySince is the member, other than member, that took the leader key
// last among events, the key's versions since /sync was last written; "" when
// none did, or when etcd no longer has those versions.
func tookKeySince(events []etcdmgr.KeyEvent, member string) string {
	for i := len(events) - 1; i >= 0; i-- {
		if !events[i].Delete && events[i].Value != member {
			return events[i].Value
		}
	}
	return ""
}

// walAt is how far a member's PostgreSQL has come.
type walAt struct {
	Timeline int
	LSN      uint64
}

func (p walAt) after(q walAt) bool {
	return p.Timeline > q.Timeline || p.Timeline == q.Timeline && p.LSN > q.LSN
}

// peerAnswer is another member whose Patroni answered with its PostgreSQL
// running, and how far that has come.
type peerAnswer struct {
	Name string
	At   walAt
}

// promotionAloneRefused says why member, about to promote from mine, must not,
// or "". held is tookKeySince's answer; mineKnown is false when member's own
// position could not be read. A member that /sync does not name as leader has
// had Patroni's own vote, and one after whose /sync nobody took the key is the
// leader /sync means. Otherwise the member that took the key confirmed each of
// its writes on itself and on some of the other members, so its own answer
// settles that member lacks nothing, and so do the answers of as many of
// /sync's members as its quorum asks, at least one. A member that answers from
// further on refuses the promotion whoever it is.
func promotionAloneRefused(member string, state syncState, held string, mine walAt, mineKnown bool, answers []peerAnswer) string {
	if held == "" || state.Leader != member {
		return ""
	}
	why := fmt.Sprintf("%s took the leader key after Patroni's /sync, which names this member as leader, was last written", held)
	if !mineKnown {
		return why + ": this member's own WAL position is unreadable"
	}
	votes := 0
	heldAnswered := false
	for _, a := range answers {
		if a.At.after(mine) {
			return fmt.Sprintf("%s: %s is further on (timeline %d at %X/%X, this member timeline %d at %X/%X)", why, a.Name,
				a.At.Timeline, a.At.LSN>>32, a.At.LSN&0xffffffff, mine.Timeline, mine.LSN>>32, mine.LSN&0xffffffff)
		}
		if a.Name == held {
			heldAnswered = true
		}
		for _, voter := range state.Voters {
			if voter == a.Name {
				votes++
			}
		}
	}
	need := max(state.Quorum, 1)
	if heldAnswered || votes >= need {
		return ""
	}
	return fmt.Sprintf("%s: it needs the answer of %s or of %d of %s, and has %d", why, held, need, strings.Join(state.Voters, ", "), votes)
}

// refusePromotionAlone gathers what promotionAloneRefused decides by: /sync
// and the leader key's versions since it was written, from etcd, this
// member's position from its own Patroni, and the other members' only when
// the first two call for them.
func refusePromotionAlone(ctx context.Context, cfg *config.Config, ec *etcdmgr.Client) (string, error) {
	key, err := ec.GetRevisioned(ctx, keys.PatroniSync(cfg.PatroniScope))
	if err != nil {
		return "", fmt.Errorf("read Patroni's /sync: %w", err)
	}
	state, ok := parseSyncState(key.Value)
	if !ok || state.Leader != cfg.MemberName {
		return "", nil
	}
	events, err := ec.KeyHistory(ctx, keys.PatroniLeader(cfg.PatroniScope), key.ModRev+1)
	if err != nil {
		return "", fmt.Errorf("read the leader key's history: %w", err)
	}
	held := tookKeySince(events, cfg.MemberName)
	if held == "" {
		return "", nil
	}
	own := member.Patroni(cfg)
	defer own.Close()
	var mine walAt
	info, err := own.GetInfo(ctx, "127.0.0.1")
	lsn, mineKnown := uint64(0), false
	if err == nil && info != nil {
		lsn, mineKnown = info.WALPosition()
		mine = walAt{Timeline: info.Timeline, LSN: lsn}
	}
	return promotionAloneRefused(cfg.MemberName, state, held, mine, mineKnown, otherMembersAnswers(ctx, cfg)), nil
}

// otherMembersAnswers asks every other member's Patroni at once and returns
// those that answered with PostgreSQL running.
func otherMembersAnswers(ctx context.Context, cfg *config.Config) []peerAnswer {
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	peers := member.PeerPatroni(cfg)
	defer peers.Close()
	var answers []peerAnswer
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, ip := range member.CandidateIPs(cfg) {
		if ip == cfg.MemberAddress {
			continue
		}
		wg.Add(1)
		go func(ip string) {
			defer wg.Done()
			info, err := peers.GetInfo(ctx, ip)
			if err != nil || info == nil {
				return
			}
			if lsn, ok := info.WALPosition(); ok {
				mu.Lock()
				answers = append(answers, peerAnswer{Name: member.NodeNameFromIP(ip), At: walAt{Timeline: info.Timeline, LSN: lsn}})
				mu.Unlock()
			}
		}(ip)
	}
	wg.Wait()
	return answers
}
