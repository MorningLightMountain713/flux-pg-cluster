// Package fence stops PostgreSQL in this container when its keeper stops
// renewing a deadline: the container-scoped watchdog Patroni drives through
// its "fence" watchdog driver.
//
// Protocol, one line per command over a Unix socket, each answered with one
// line:
//
//	arm <seconds>      arm with this timeout; the deadline is now + timeout
//	timeout <seconds>  set the timeout; an armed fence's deadline moves to now + timeout
//	ping               an armed fence's deadline moves to now + timeout
//	ping <seconds>     an armed fence's deadline moves to now + min(seconds, timeout)
//	                   (a fence that is not armed answers "error fired" or
//	                   "error disarmed": its keeper arms it again)
//	V                  disarm
//	status             "armed <seconds left>", "disarmed" or "fired"
//
// arm, timeout and an accepted ping answer "ok <timeout>". A connection that closes
// without V leaves the fence armed: a keeper that died cannot renew, so the
// fence fires on schedule.
package fence

import (
	"bufio"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
)

// Fence holds the deadline and stops PostgreSQL when it passes while armed.
type Fence struct {
	mu       sync.Mutex
	now      func() time.Time
	stop     func() (int, error)
	timer    *time.Timer
	armed    bool
	fired    bool
	timeout  time.Duration
	deadline time.Time
	// generation counts deadline changes, so a timer set for an earlier
	// deadline does nothing when it runs.
	generation uint64
}

// New returns a disarmed fence that calls stop when an armed deadline passes.
// stop returns how many processes it killed.
func New(stop func() (int, error)) *Fence {
	return &Fence{now: time.Now, stop: stop}
}

// Arm arms the fence with timeout.
func (f *Fence) Arm(timeout time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.armed, f.fired, f.timeout = true, false, timeout
	f.setDeadline(f.now().Add(timeout))
}

// SetTimeout sets the timeout, and moves an armed fence's deadline to it.
func (f *Fence) SetTimeout(timeout time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.timeout = timeout
	if f.armed {
		f.setDeadline(f.now().Add(timeout))
	}
}

// Keepalive moves an armed fence's deadline to now + timeout, or to
// now + until when until is positive and shorter. A fence that is not armed
// stays so, and Keepalive returns "fired" or "disarmed"; it returns "" when
// the deadline moved.
func (f *Fence) Keepalive(until time.Duration) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.armed {
		if f.fired {
			return "fired"
		}
		return "disarmed"
	}
	d := f.timeout
	if until > 0 && until < d {
		d = until
	}
	f.setDeadline(f.now().Add(d))
	return ""
}

// Disarm disarms the fence.
func (f *Fence) Disarm() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.armed = false
	f.generation++
	if f.timer != nil {
		f.timer.Stop()
	}
}

// Timeout returns the configured timeout.
func (f *Fence) Timeout() time.Duration {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.timeout
}

// Status reports "armed <seconds left>", "disarmed" or "fired".
func (f *Fence) Status() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	switch {
	case f.armed:
		return fmt.Sprintf("armed %.3f", f.deadline.Sub(f.now()).Seconds())
	case f.fired:
		return "fired"
	default:
		return "disarmed"
	}
}

// setDeadline must be called with f.mu held.
func (f *Fence) setDeadline(deadline time.Time) {
	f.deadline = deadline
	f.generation++
	gen := f.generation
	if f.timer != nil {
		f.timer.Stop()
	}
	f.timer = time.AfterFunc(deadline.Sub(f.now()), func() { f.expire(gen) })
}

func (f *Fence) expire(gen uint64) {
	f.mu.Lock()
	if !f.armed || gen != f.generation {
		f.mu.Unlock()
		return
	}
	f.armed, f.fired = false, true
	late := f.now().Sub(f.deadline)
	// The stop runs under the lock: a keepalive that arrives now must not
	// report a deadline the fence no longer keeps.
	defer f.mu.Unlock()
	n, err := f.stop()
	// A millisecond stamp in UTC, as PostgreSQL's log carries, to set the stop against the other members' events.
	at := f.now().UTC().Format(StampLayout)
	if err != nil {
		pkglog.Errorf("fence: killed %d PostgreSQL processes at %s UTC, %.3f s after the deadline, and failed: %v",
			n, at, late.Seconds(), err)
		return
	}
	pkglog.Warnf("fence: killed %d PostgreSQL processes at %s UTC, %.3f s after the deadline", n, at, late.Seconds())
}

// StampLayout is the layout of the time in the fence's kill line.
const StampLayout = "2006-01-02 15:04:05.000"

// Serve answers the protocol on l until it is closed.
func (f *Fence) Serve(l net.Listener) error {
	for {
		conn, err := l.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}
		go f.serveConn(conn)
	}
}

func (f *Fence) serveConn(conn net.Conn) {
	defer conn.Close()
	in := bufio.NewScanner(conn)
	for in.Scan() {
		reply := f.Handle(in.Text())
		if _, err := fmt.Fprintln(conn, reply); err != nil {
			return
		}
	}
}

// Handle runs one protocol line and returns its answer.
func (f *Fence) Handle(line string) string {
	fields := strings.Fields(line)
	if len(fields) == 0 {
		return "error empty command"
	}
	seconds := func() (time.Duration, error) {
		if len(fields) != 2 {
			return 0, errors.New("needs one number of seconds")
		}
		v, err := strconv.ParseFloat(fields[1], 64)
		if err != nil || v <= 0 {
			return 0, fmt.Errorf("not a positive number of seconds: %q", fields[1])
		}
		return time.Duration(v * float64(time.Second)), nil
	}
	ok := func() string { return fmt.Sprintf("ok %g", f.Timeout().Seconds()) }
	switch fields[0] {
	case "arm":
		d, err := seconds()
		if err != nil {
			return "error " + err.Error()
		}
		f.Arm(d)
		pkglog.Infof("fence: armed, %.3f s", d.Seconds())
		return ok()
	case "timeout":
		d, err := seconds()
		if err != nil {
			return "error " + err.Error()
		}
		f.SetTimeout(d)
		return ok()
	case "ping":
		var d time.Duration
		if len(fields) > 1 {
			var err error
			if d, err = seconds(); err != nil {
				return "error " + err.Error()
			}
		}
		if state := f.Keepalive(d); state != "" {
			return "error " + state
		}
		return ok()
	case "V":
		f.Disarm()
		pkglog.Infof("fence: disarmed")
		return "ok"
	case "status":
		return f.Status()
	}
	return fmt.Sprintf("error unknown command %q", fields[0])
}

// Process is one entry of the process table.
type Process struct {
	PID  int
	Comm string
}

// StopPostgres stops every PostgreSQL server process: all are stopped first,
// so the postmaster can fork no more and no process runs on, then all are
// killed. It repeats, pause apart, until a listing finds none, and returns how
// many it killed. list must leave out processes that have already exited
// (zombies).
func StopPostgres(list func() ([]Process, error), signal func(pid int, sig syscall.Signal) error,
	pause func()) (int, error) {
	killed := map[int]bool{}
	for round := 0; round < stopRounds; round++ {
		if round > 0 {
			pause()
		}
		procs, err := list()
		if err != nil {
			return len(killed), err
		}
		var pg []int
		for _, p := range procs {
			if p.Comm == "postgres" {
				pg = append(pg, p.PID)
			}
		}
		if len(pg) == 0 {
			return len(killed), nil
		}
		for _, pid := range pg {
			_ = signal(pid, syscall.SIGSTOP)
		}
		for _, pid := range pg {
			if err := signal(pid, syscall.SIGKILL); err == nil {
				killed[pid] = true
			}
		}
	}
	return len(killed), fmt.Errorf("PostgreSQL processes still listed after %d rounds", stopRounds)
}

const stopRounds = 50
