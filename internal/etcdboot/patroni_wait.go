package etcdboot

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/files"
	"github.com/RunOnFlux/flux-pg-cluster/internal/identity"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
	"github.com/RunOnFlux/flux-pg-cluster/internal/proc"
)

// A running Patroni promises a primary to stay out of the race for up to a ttl,
// and one that starts has forgotten what the last one promised, so it waits a
// ttl out. The last Patroni ended before this container started, or before the
// start that ran one in it: the wait counts from there. The container's first
// program notes the time, and the note goes away right before Patroni runs. A
// container started again before that finds it, and the wait goes on.

// waitNote is when the wait began: the machine's uptime, which also counts the
// time it was suspended, in the boot it belongs to.
type waitNote struct {
	Boot  string        `json:"boot"`
	Since time.Duration `json:"since"`
}

// patroniWait is the wait of this member's next Patroni.
type patroniWait struct {
	path string
	now  func() (boot string, uptime time.Duration, err error)
	give func(path string) error // to the user who removes the note
}

func containerWait() patroniWait {
	return patroniWait{path: paths.PatroniWait, now: machineClock, give: func(path string) error { return proc.GiveTo(path, "postgres") }}
}

func machineClock() (string, time.Duration, error) {
	boot, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return "", 0, err
	}
	uptime, err := identity.PlacementUptime()
	return strings.TrimSpace(string(boot)), uptime, err
}

// passed is how long the wait has lasted, and whether one is noted.
func (w patroniWait) passed() (time.Duration, bool) {
	var note waitNote
	b, err := os.ReadFile(w.path)
	if err != nil || json.Unmarshal(b, &note) != nil {
		return 0, false
	}
	boot, uptime, err := w.now()
	if err != nil || boot == "" || note.Boot != boot || note.Since > uptime {
		return 0, false
	}
	return uptime - note.Since, true
}

// begin notes the start of a wait unless one goes on.
func (w patroniWait) begin() error {
	if _, noted := w.passed(); noted {
		return nil
	}
	boot, uptime, err := w.now()
	if err != nil {
		return err
	}
	b, err := json.Marshal(waitNote{Boot: boot, Since: uptime})
	if err != nil {
		return err
	}
	if err := files.WriteAtomic(w.path, b); err != nil {
		return err
	}
	// The container's first program is root's, Patroni's start postgres'. The
	// volume does not say who that is: a new one is root's until init has run.
	return w.give(w.path)
}

// remaining goes on with the wait, or begins one, and tells at any moment what
// is left of a promise of a given length. The note is read once: without one,
// or without a clock, the whole promise is waited for from here.
func (w patroniWait) remaining(since func(time.Time) time.Duration) func(promise time.Duration) time.Duration {
	if err := w.begin(); err != nil {
		pkglog.Warnf("note the start of the wait before Patroni: %v", err)
	}
	passed, _ := w.passed()
	here := time.Now()
	return func(promise time.Duration) time.Duration { return max(0, promise-passed-since(here)) }
}

// end forgets the wait, right before Patroni runs: from then on it promises.
func (w patroniWait) end() error {
	if err := os.Remove(w.path); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("the note of the wait before Patroni: %w", err)
	}
	return nil
}
