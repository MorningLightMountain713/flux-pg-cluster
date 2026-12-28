package settings

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	"github.com/RunOnFlux/flux-pg-cluster/internal/files"
	"github.com/RunOnFlux/flux-pg-cluster/internal/keys"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
	"github.com/RunOnFlux/flux-pg-cluster/internal/pgdata"
)

// The settings a cluster has one value of live in Patroni's configuration in
// etcd, and the spec decides them: a changed spec changes a running cluster.
// Members take a new spec one after another, so each advertises the settings
// of its own, and they are written once every voting member has the same.
// Until then nobody writes them, or two specs would overwrite each other at
// every cycle. The leader key's ttl also needs it: a member that restarts waits
// out the longest promise it can have given (PromiseSeconds), which it knows
// only while no member raises the ttl above its own spec's.

// clusterSettings is this member's spec, as it is compared with the others'.
func clusterSettings(cfg *config.Config) string {
	return fmt.Sprintf("ttl=%d loop_wait=%d retry_timeout=%d max_lag=%d start_timeout=%d stop_timeout=%d "+
		"failsafe=%t synchronous=%s strict=%t count=%d slots=%t access=%q addresses=%q",
		cfg.PatroniTTL, cfg.PatroniLoopWait, cfg.PatroniRetryTimeout, cfg.PatroniMaximumLagOnFailover,
		cfg.PatroniPrimaryStartTimeout, cfg.PatroniPrimaryStopTimeout, cfg.PatroniFailsafeMode,
		cfg.PatroniSynchronousMode, cfg.PatroniSynchronousModeStrict, cfg.PatroniSynchronousNodeCount, cfg.PatroniUseSlots,
		cfg.ClientAccess, cfg.ClientAddresses)
}

// Agreement is how the voting members' specs compare.
type Agreement int

const (
	// SpecsUnknown: a member advertises no settings. It runs an earlier image,
	// or has not advertised yet.
	SpecsUnknown Agreement = iota
	SpecsAgree
	SpecsDiffer
)

func compareSpecs(mine string, voters []string, me string, adverts map[string]MemberAdvert) Agreement {
	unknown := false
	for _, name := range voters {
		if name == me {
			continue
		}
		switch adverts[name].ClusterSettings {
		case mine:
		case "":
			unknown = true
		default:
			return SpecsDiffer
		}
	}
	if unknown || len(voters) == 0 {
		return SpecsUnknown
	}
	return SpecsAgree
}

// MemberSpecs reads what the voting members advertise.
func MemberSpecs(ctx context.Context, cfg *config.Config, ec *etcdmgr.Client) (Agreement, error) {
	voters, adverts, err := voterAdverts(ctx, cfg, ec)
	if err != nil {
		return SpecsUnknown, err
	}
	return compareSpecs(clusterSettings(cfg), voters, cfg.MemberName, adverts), nil
}

// voterAdverts reads etcd's voting members and what each advertises.
func voterAdverts(ctx context.Context, cfg *config.Config, ec *etcdmgr.Client) (voters []string, adverts map[string]MemberAdvert, err error) {
	list, err := ec.MemberList(ctx)
	if err != nil {
		return nil, nil, err
	}
	adverts = map[string]MemberAdvert{}
	for _, m := range list {
		if m.Name == "" || m.IsLearner || m.Unstarted {
			continue
		}
		voters = append(voters, m.Name)
		raw, err := ec.Get(ctx, keys.Image(cfg.PatroniScope, m.Name))
		if err != nil {
			return nil, nil, err
		}
		var adv MemberAdvert
		if raw != "" && DecodeEtcdJSON(raw, &adv) == nil {
			adverts[m.Name] = adv
		}
	}
	return voters, adverts, nil
}

// SynchronousNodeCount is how many replicas a commit waits for. By default it
// is on a majority of the members, this one included, so that any minority may
// be lost at once: a replica takes over only if it and those it hears from must
// include a holder of every acknowledged write.
func SynchronousNodeCount(cfg *config.Config) int {
	if cfg.PatroniSynchronousNodeCount > 0 {
		return cfg.PatroniSynchronousNodeCount
	}
	return max(1, len(member.PresentMembers(cfg))/2)
}

// KnowsSynchronousNodeCount reports whether SynchronousNodeCount may be given to
// a running cluster: the spec sets it, or this member has seen who is present. A
// member that has just started counts every address it remembers, those of
// replaced members too, and commits would wait for replicas that do not exist.
func KnowsSynchronousNodeCount(cfg *config.Config) bool {
	return cfg.PatroniSynchronousNodeCount > 0 || cfg.EtcdVoters != ""
}

// clusterTTL is the ttl Patroni last read from the cluster's configuration, 0
// when this member has read none.
func clusterTTL(dataDir string) int {
	b, err := os.ReadFile(filepath.Join(dataDir, "patroni.dynamic.json"))
	if err != nil {
		return 0
	}
	var dynamic struct {
		TTL float64 `json:"ttl"`
	}
	if json.Unmarshal(b, &dynamic) != nil {
		return 0
	}
	return int(dynamic.TTL)
}

// ttlRecordHold is how long a lowered ttl's predecessor still counts: while the
// change spreads, a primary that has not read it asks for promises of the old one.
const ttlRecordHold = time.Hour

type ttlRecord struct {
	TTL   int   `json:"ttl"`
	Until int64 `json:"until,omitempty"` // when a lower ttl takes its place, 0 while it is in force
}

func readTTLRecord(path string) ttlRecord {
	var r ttlRecord
	if b, err := os.ReadFile(path); err == nil {
		_ = json.Unmarshal(b, &r)
	}
	return r
}

// RecordClusterTTL follows the cluster's ttl up at once, and down after ttlRecordHold.
func RecordClusterTTL(path, dataDir string, now time.Time) {
	current, r := clusterTTL(dataDir), readTTLRecord(path)
	next := r
	switch {
	case current == 0:
		return
	case current >= r.TTL:
		next = ttlRecord{TTL: current}
	case r.Until == 0:
		next.Until = now.Add(ttlRecordHold).Unix()
	case now.Unix() >= r.Until:
		next = ttlRecord{TTL: current}
	}
	if next == r {
		return
	}
	b, err := json.Marshal(next)
	if err == nil {
		err = files.WriteAtomic(path, b)
	}
	if err != nil {
		pkglog.Warnf("record the cluster's ttl: %v", err)
	}
}

// PromiseSeconds is the longest this member can have promised a primary to stay
// out of the race. A Patroni that restarts has forgotten when, and waits it out.
func PromiseSeconds(cfg *config.Config, dataDir, record string) int {
	return max(cfg.PatroniTTL, clusterTTL(dataDir), readTTLRecord(record).TTL)
}

func CmdPromiseSeconds() {
	cfg, _ := member.Load()
	fmt.Println(PromiseSeconds(cfg, pgdata.DataDir(), paths.PatroniTTL))
}

// TimersProblem says why Patroni could not run with the spec's timers, or "".
func TimersProblem(cfg *config.Config) string {
	if PatroniTimersValid(cfg.PatroniTTL, cfg.PatroniLoopWait, cfg.PatroniRetryTimeout) {
		return ""
	}
	return strings.TrimSpace(fmt.Sprintf("PATRONI_LOOP_WAIT %d + 2 x PATRONI_RETRY_TIMEOUT %d is more than PATRONI_TTL %d",
		cfg.PatroniLoopWait, cfg.PatroniRetryTimeout, cfg.PatroniTTL))
}
