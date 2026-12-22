// Package fence stops PostgreSQL in this container when its keeper stops
// renewing a deadline: the container-scoped watchdog Patroni drives through
// patroni-drivers/flux_fence.py.
//
// Protocol, one line per command over a Unix socket, each answered with one
// line:
//
//	arm <seconds> <deadline>  arm with this timeout and deadline
//	timeout <seconds>         set the timeout; an armed fence's deadline moves
//	                          only to an earlier one
//	ping <deadline>           move an armed fence's deadline (a fence that is not
//	                          armed answers "error fired" or "error disarmed":
//	                          its keeper arms it again)
//	stop                      fire an armed fence now: another member replaced
//	                          this primary
//	V                         disarm
//	status             "armed <seconds left>", "disarmed" or "fired"
//
// A deadline is a moment of CLOCK_MONOTONIC in seconds, not a time from now, so
// a command that arrives late cannot move it past what its keeper meant. It is
// never later than the timeout from the command's arrival.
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
	mono     func() time.Duration
	stop     func() (int, error)
	timer    *time.Timer
	armed    bool
	fired    bool
	timeout  time.Duration
	deadline time.Time
	given    time.Duration // the deadline as the keeper gave it
	detector *pauseDetector
	pauses   []pause
	// generation counts deadline changes, so a timer set for an earlier
	// deadline does nothing when it runs.
	generation uint64
}

// New returns a disarmed fence that calls stop when an armed deadline passes.
// stop returns how many processes it killed.
func New(stop func() (int, error)) *Fence {
	return &Fence{now: time.Now, mono: Monotonic, stop: stop}
}

// Arm arms the fence with timeout and deadline, a moment of the monotonic clock.
func (f *Fence) Arm(timeout, deadline time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.armed, f.fired, f.timeout = true, false, timeout
	f.setDeadline(deadline)
}

// SetTimeout sets the timeout, and brings an armed fence's deadline forward to
// it when that is sooner.
func (f *Fence) SetTimeout(timeout time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.timeout = timeout
	if limit := f.mono() + timeout; f.armed && limit < f.given {
		f.setDeadline(limit)
	}
}

// Keepalive moves an armed fence's deadline. A fence that is not armed stays
// so, and Keepalive returns "fired" or "disarmed"; it returns "" when the
// deadline moved.
func (f *Fence) Keepalive(deadline time.Duration) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.armed {
		if f.fired {
			return "fired"
		}
		return "disarmed"
	}
	f.setDeadline(deadline)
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

// setDeadline moves the deadline to a moment of the monotonic clock, at most the
// timeout from now. The keeper counted the timeout from the start of what
// covers the primary, so a pause of this machine since then brings the deadline
// forward by its length. The wall clock is read first: a delay between the two
// reads makes the result earlier. It must be called with f.mu held.
func (f *Fence) setDeadline(deadline time.Duration) {
	f.given = deadline
	now := f.now()
	left := min(deadline-f.mono(), f.timeout) - f.lostSince(deadline-f.timeout)
	f.deadline = now.Add(left)
	f.generation++
	gen := f.generation
	if f.timer != nil {
		f.timer.Stop()
	}
	f.timer = time.AfterFunc(left, func() { f.expire(gen) })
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

// Stop fires the armed fence listening on the Unix socket at path.
func Stop(path string) error {
	c, err := net.DialTimeout("unix", path, time.Second)
	if err != nil {
		return err
	}
	defer c.Close()
	if err := c.SetDeadline(time.Now().Add(time.Second)); err != nil {
		return err
	}
	if _, err := fmt.Fprintln(c, "stop"); err != nil {
		return err
	}
	reply, err := bufio.NewReader(c).ReadString('\n')
	if err != nil {
		return err
	}
	if reply = strings.TrimSpace(reply); reply != "ok" {
		return errors.New(reply)
	}
	return nil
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
	// A command can be the first thing to run after a pause.
	f.mu.Lock()
	f.noticePause()
	f.mu.Unlock()
	fields := strings.Fields(line)
	if len(fields) == 0 {
		return "error empty command"
	}
	args := make([]time.Duration, 0, 2)
	for _, field := range fields[1:] {
		v, err := strconv.ParseFloat(field, 64)
		if err != nil || !(v > 0 && v < maxSeconds) {
			return fmt.Sprintf("error not a positive number of seconds: %q", field)
		}
		args = append(args, time.Duration(v*float64(time.Second)))
	}
	if want, ok := map[string]int{"arm": 2, "timeout": 1, "ping": 1, "stop": 0, "V": 0, "status": 0}[fields[0]]; ok && len(args) != want {
		return fmt.Sprintf("error %s takes %d numbers of seconds", fields[0], want)
	}
	ok := func() string { return fmt.Sprintf("ok %g", f.Timeout().Seconds()) }
	switch fields[0] {
	case "arm":
		f.Arm(args[0], args[1])
		pkglog.Infof("fence: armed, %.3f s", (args[1] - f.mono()).Seconds())
		return ok()
	case "timeout":
		f.SetTimeout(args[0])
		return ok()
	case "ping":
		if state := f.Keepalive(args[0]); state != "" {
			return "error " + state
		}
		return ok()
	case "stop":
		if state := f.Keepalive(f.mono()); state != "" {
			return "error " + state
		}
		pkglog.Warnf("fence: told that another member replaced this primary")
		return "ok"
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

// maxSeconds is the largest number of seconds a command may carry, which
// time.Duration holds.
const maxSeconds = 1 << 33
