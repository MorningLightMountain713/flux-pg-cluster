package settings

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	"github.com/RunOnFlux/flux-pg-cluster/internal/files"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
)

// FluxOS gives an app's update to its members one after another, whoever is
// primary. A primary whose turn comes hands over, among the replicas that hold
// the same WAL, to one that has had its turn: another one's own turn would
// stop the writes again. Patroni's failover_priority tag says so.
const (
	// PriorityUsual is Patroni's own default.
	PriorityUsual = 1
	// PriorityHadTurn is a member's while another still runs what was there before.
	PriorityHadTurn = 2
)

// Runs is what a container runs, and since when.
type Runs struct {
	// What names the update the container was created for and the agent's
	// program: a new image under the same tag changes no specification. Empty
	// when the specification could not be read.
	What string `json:"what"`
	// Since is the container's first start, in Unix seconds.
	Since int64 `json:"since"`
}

// RecordContainerRuns notes, at a container's first start, what it runs. A
// container started again keeps the note: a specification that changed since is
// not the one it was created for.
func RecordContainerRuns(specHash func() (string, error)) {
	if files.Exists(paths.ContainerRuns) {
		return
	}
	runs := Runs{Since: time.Now().Unix()}
	if hash, err := specHash(); err != nil {
		pkglog.Warnf("the update this container was created for is not known: %v", err)
	} else if program, err := programDigest(); err != nil {
		pkglog.Warnf("digest of the agent's program: %v", err)
	} else {
		runs.What = hash + "/" + program
	}
	b, err := json.Marshal(runs)
	if err == nil {
		err = os.MkdirAll(filepath.Dir(paths.ContainerRuns), 0o755)
	}
	if err == nil {
		err = os.WriteFile(paths.ContainerRuns, b, 0o644)
	}
	if err != nil {
		pkglog.Warnf("note what this container runs: %v", err)
	}
}

// ContainerRuns is the note RecordContainerRuns left; without one, nothing is
// known of what this container runs.
func ContainerRuns() *Runs {
	var runs Runs
	if b, err := os.ReadFile(paths.ContainerRuns); err != nil || json.Unmarshal(b, &runs) != nil {
		return &Runs{}
	}
	return &runs
}

func programDigest() (string, error) {
	path, err := os.Executable()
	if err != nil {
		return "", err
	}
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)[:8]), nil
}

// FailoverPriority is the priority this member's Patroni is to have among the
// members etcd counts.
func FailoverPriority(ctx context.Context, cfg *config.Config, ec *etcdmgr.Client) (int, error) {
	_, adverts, err := voterAdverts(ctx, cfg, ec)
	if err != nil {
		return 0, err
	}
	delete(adverts, cfg.MemberName)
	return failoverPriority(*ContainerRuns(), adverts), nil
}

func failoverPriority(mine Runs, others map[string]MemberAdvert) int {
	if mine.What == "" {
		return PriorityUsual
	}
	for _, other := range others {
		if other.Runs == nil { // an earlier image
			return PriorityHadTurn
		}
		if other.Runs.What != "" && other.Runs.What != mine.What && other.Runs.Since < mine.Since {
			return PriorityHadTurn
		}
	}
	return PriorityUsual
}
