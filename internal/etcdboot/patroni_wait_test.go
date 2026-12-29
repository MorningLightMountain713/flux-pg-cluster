package etcdboot

import (
	"errors"
	"path/filepath"
	"testing"
	"time"
)

const ttl = 30 * time.Second

// machine is a node's clock and a container's note on it.
type machine struct {
	t      *testing.T
	boot   string
	uptime time.Duration
	broken bool
	path   string
	given  []string // the notes handed to the user who removes them
}

func (m *machine) wait() patroniWait {
	return patroniWait{path: m.path, now: func() (string, time.Duration, error) {
		if m.broken {
			return "", 0, errors.New("no clock")
		}
		return m.boot, m.uptime, nil
	}, give: func(path string) error { m.given = append(m.given, path); return nil }}
}

// starts is a start of the container, whose first program notes the time.
func (m *machine) starts() {
	m.t.Helper()
	if err := m.wait().begin(); err != nil && !m.broken {
		m.t.Fatal(err)
	}
}

// left is what patroni-start waits for when it begins now.
func (m *machine) left() time.Duration {
	return m.wait().remaining(func(time.Time) time.Duration { return 0 })(ttl)
}

func newMachine(t *testing.T) *machine {
	return &machine{t: t, boot: "a", uptime: time.Hour, path: filepath.Join(t.TempDir(), "wait")}
}

func TestTheWaitCountsFromTheContainersStart(t *testing.T) {
	m := newMachine(t)
	m.starts()
	m.uptime += 7 * time.Second // certificates, settings
	if got := m.left(); got != 23*time.Second {
		t.Fatalf("%s left", got)
	}
	m.uptime += time.Minute
	if got := m.left(); got != 0 {
		t.Fatalf("%s left after more than a ttl", got)
	}
}

func TestTheNoteBelongsToWhoRemovesIt(t *testing.T) {
	m := newMachine(t)
	m.starts()
	m.starts() // goes on with the note there is
	if len(m.given) != 1 || m.given[0] != m.path {
		t.Fatalf("handed over: %q", m.given)
	}
}

func TestTheWaitGoesOnOverAStartInWhichPatroniDidNotRun(t *testing.T) {
	m := newMachine(t)
	m.starts()
	m.uptime += 11 * time.Second
	m.starts() // FluxOS starts a new container twice
	m.uptime += 4 * time.Second
	if got := m.left(); got != 15*time.Second {
		t.Fatalf("%s left", got)
	}
}

func TestPatroniThatRanBeginsAWholeWait(t *testing.T) {
	m := newMachine(t)
	m.starts()
	m.uptime += ttl
	if err := m.wait().end(); err != nil {
		t.Fatal(err)
	}
	m.uptime += time.Hour // it runs, and promises
	if got := m.left(); got != ttl {
		t.Fatalf("%s left after the supervisor started Patroni again", got)
	}
	if err := m.wait().end(); err != nil {
		t.Fatal(err)
	}
	m.uptime += time.Second
	m.starts()
	m.uptime += 5 * time.Second
	if got := m.left(); got != 25*time.Second {
		t.Fatalf("%s left after the container was started again", got)
	}
}

func TestANoteOfAnotherBootIsNone(t *testing.T) {
	m := newMachine(t)
	m.starts()
	m.boot, m.uptime = "b", 2*time.Hour
	if got := m.left(); got != ttl {
		t.Fatalf("%s left after a reboot", got)
	}
	m.uptime = time.Minute // a clock that went back
	if got := m.left(); got != ttl {
		t.Fatalf("%s left on a clock before the note", got)
	}
}

func TestWithoutAClockTheWholePromiseIsWaitedFor(t *testing.T) {
	m := newMachine(t)
	m.starts()
	m.uptime += ttl
	m.broken = true
	remaining := m.wait().remaining(func(time.Time) time.Duration { return 10 * time.Second })
	if got := remaining(ttl); got != 20*time.Second {
		t.Fatalf("%s left 10 s into the wait", got)
	}
	if got := remaining(50 * time.Second); got != 40*time.Second {
		t.Fatalf("%s left of a promise that grew", got)
	}
}
