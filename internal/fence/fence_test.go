package fence

import (
	"bufio"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

const tick = 40 * time.Millisecond

// counting returns a fence whose stop counts its calls.
func counting() (*Fence, *atomic.Int32) {
	var n atomic.Int32
	return New(func() (int, error) { n.Add(1); return 0, nil }), &n
}

// at is a command with a deadline d from now.
func at(command string, d time.Duration) string {
	return fmt.Sprintf("%s %.6f", command, (Monotonic() + d).Seconds())
}

func TestArmedFenceFiresOnceAtItsDeadline(t *testing.T) {
	f, fired := counting()
	f.Arm(3*tick, Monotonic()+3*tick)
	time.Sleep(2 * tick)
	if fired.Load() != 0 {
		t.Fatal("fired before its deadline")
	}
	time.Sleep(3 * tick)
	if fired.Load() != 1 {
		t.Fatalf("fired %d times by its deadline, want 1", fired.Load())
	}
	if f.Status() != "fired" {
		t.Fatalf("status %q, want fired", f.Status())
	}
}

func TestKeepaliveMovesTheDeadline(t *testing.T) {
	f, fired := counting()
	f.Arm(3*tick, Monotonic()+3*tick)
	for i := 0; i < 4; i++ {
		time.Sleep(2 * tick)
		f.Keepalive(Monotonic() + time.Hour)
	}
	if fired.Load() != 0 {
		t.Fatal("fired although kept alive")
	}
	time.Sleep(5 * tick)
	if fired.Load() != 1 {
		t.Fatalf("fired %d times after the keepalives stopped, want 1", fired.Load())
	}
}

func TestKeepaliveWithAShorterDeadlineFiresAtIt(t *testing.T) {
	f, fired := counting()
	f.Arm(100*tick, Monotonic()+100*tick)
	f.Keepalive(Monotonic() + 2*tick)
	time.Sleep(4 * tick)
	if fired.Load() != 1 {
		t.Fatalf("fired %d times by the keepalive's deadline, want 1", fired.Load())
	}
}

func TestKeepaliveDeadlineNeverExceedsTheTimeout(t *testing.T) {
	f, fired := counting()
	f.Arm(2*tick, Monotonic()+2*tick)
	f.Keepalive(Monotonic() + 100*tick)
	time.Sleep(4 * tick)
	if fired.Load() != 1 {
		t.Fatalf("fired %d times by the timeout, want 1", fired.Load())
	}
}

func TestDisarmedFenceNeverFiresAndAKeepaliveDoesNotArmIt(t *testing.T) {
	f, fired := counting()
	f.Arm(2*tick, Monotonic()+2*tick)
	f.Disarm()
	f.Keepalive(Monotonic() + tick)
	time.Sleep(4 * tick)
	if fired.Load() != 0 {
		t.Fatal("a disarmed fence fired")
	}
	if f.Status() != "disarmed" {
		t.Fatalf("status %q, want disarmed", f.Status())
	}
}

func TestAKeepaliveToAFenceThatIsNotArmedIsRefused(t *testing.T) {
	f, fired := counting()
	if got := f.Handle("ping 5"); got != "error disarmed" {
		t.Fatalf("ping to a disarmed fence answered %q, want error disarmed", got)
	}
	f.Arm(2*tick, Monotonic()+2*tick)
	time.Sleep(4 * tick)
	for _, line := range []string{"ping 5", at("ping", time.Hour)} {
		if got := f.Handle(line); got != "error fired" {
			t.Errorf("%q to a fired fence answered %q, want error fired", line, got)
		}
	}
	if fired.Load() != 1 || f.Status() != "fired" {
		t.Fatalf("fired %d times, status %q: a refused keepalive must change nothing", fired.Load(), f.Status())
	}
	if got := f.Handle(at("arm 1", time.Second)); !strings.HasPrefix(got, "ok ") || f.Status() == "fired" {
		t.Fatalf("arm after a fire answered %q, status %q: the keeper arms it again", got, f.Status())
	}
}

func TestSetTimeoutNeverMovesADeadlineLater(t *testing.T) {
	f, fired := counting()
	f.Arm(100*tick, Monotonic()+2*tick)
	f.SetTimeout(50 * tick)
	time.Sleep(4 * tick)
	if fired.Load() != 1 {
		t.Fatalf("fired %d times by the deadline, want 1: a new timeout says nothing about the cover", fired.Load())
	}
}

func TestACommandThatArrivesLateKeepsItsDeadline(t *testing.T) {
	f, fired := counting()
	f.Arm(100*tick, Monotonic()+100*tick)
	ping := at("ping", 3*tick)
	time.Sleep(2 * tick) // the keeper hangs before it sends the command
	f.Handle(ping)
	time.Sleep(2 * tick)
	if fired.Load() != 1 {
		t.Fatalf("fired %d times by the deadline its keeper meant, want 1", fired.Load())
	}
}

func TestADeadlineThatHasPassedFiresAtOnce(t *testing.T) {
	f, fired := counting()
	f.Arm(100*tick, Monotonic()+100*tick)
	f.Handle(at("ping", -tick))
	time.Sleep(tick)
	if fired.Load() != 1 {
		t.Fatalf("fired %d times, want 1", fired.Load())
	}
}

func TestSetTimeoutMovesAnArmedDeadline(t *testing.T) {
	f, fired := counting()
	f.Arm(100*tick, Monotonic()+100*tick)
	f.SetTimeout(2 * tick)
	time.Sleep(4 * tick)
	if fired.Load() != 1 {
		t.Fatalf("fired %d times by the new timeout, want 1", fired.Load())
	}
}

func dial(t *testing.T, f *Fence) (net.Conn, *bufio.Reader) {
	t.Helper()
	// A short directory: a Unix socket's path is limited to about 100 bytes.
	dir, err := os.MkdirTemp("", "fence")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	sock := filepath.Join(dir, "s")
	l, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	go f.Serve(l)
	c, err := net.Dial("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	return c, bufio.NewReader(c)
}

func send(t *testing.T, c net.Conn, r *bufio.Reader, line string) string {
	t.Helper()
	if _, err := fmt.Fprintln(c, line); err != nil {
		t.Fatal(err)
	}
	reply, err := r.ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(reply)
}

func TestAConnectionClosedWithoutVLeavesTheFenceArmed(t *testing.T) {
	f, fired := counting()
	c, r := dial(t, f)
	if got := send(t, c, r, at("arm 0.12", time.Second)); got != "ok 0.12" {
		t.Fatalf("arm answered %q", got)
	}
	c.Close()
	time.Sleep(5 * tick)
	if fired.Load() != 1 {
		t.Fatalf("fired %d times after its keeper went away, want 1", fired.Load())
	}
}

func TestVDisarmsOverTheSocket(t *testing.T) {
	f, fired := counting()
	c, r := dial(t, f)
	send(t, c, r, at("arm 0.08", time.Second))
	if got := send(t, c, r, at("ping", tick)); got != "ok 0.08" {
		t.Fatalf("ping answered %q", got)
	}
	if got := send(t, c, r, "V"); got != "ok" {
		t.Fatalf("V answered %q", got)
	}
	c.Close()
	time.Sleep(4 * tick)
	if fired.Load() != 0 {
		t.Fatal("fired after V")
	}
}

func TestBadCommandsAreRefused(t *testing.T) {
	f, _ := counting()
	for _, line := range []string{"", "arm", "arm 1", "arm -1 5", "arm x 5", "arm 1 5 9", "ping", "ping 0", "ping inf",
		"ping nan", "ping 1e300", "timeout", "V 1", "reboot"} {
		if got := f.Handle(line); !strings.HasPrefix(got, "error ") {
			t.Errorf("%q answered %q, want an error", line, got)
		}
	}
	if f.Status() != "disarmed" {
		t.Fatalf("status %q after refused commands, want disarmed", f.Status())
	}
}

// table is a process table where a postmaster forks a new backend each time
// it is listed while it still runs.
type table struct {
	procs   map[int]Process
	stopped map[int]bool
	events  []string
	next    int
}

func (tb *table) list() ([]Process, error) {
	if pm, ok := tb.procs[1]; ok && !tb.stopped[1] {
		tb.procs[tb.next] = Process{PID: tb.next, Comm: pm.Comm}
		tb.next++
	}
	var out []Process
	for _, p := range tb.procs {
		out = append(out, p)
	}
	return out, nil
}

func (tb *table) signal(pid int, sig syscall.Signal) error {
	switch sig {
	case syscall.SIGSTOP:
		tb.events = append(tb.events, fmt.Sprintf("stop %d", pid))
		tb.stopped[pid] = true
	case syscall.SIGKILL:
		tb.events = append(tb.events, fmt.Sprintf("kill %d", pid))
		delete(tb.procs, pid)
	}
	return nil
}

func TestStopPostgresStopsAllBeforeKillingAndLeavesOtherProcesses(t *testing.T) {
	tb := &table{procs: map[int]Process{
		1:  {PID: 1, Comm: "postgres"},
		2:  {PID: 2, Comm: "postgres"},
		3:  {PID: 3, Comm: "pg_dump"},
		4:  {PID: 4, Comm: "patroni"},
		50: {PID: 50, Comm: "postgres"},
	}, stopped: map[int]bool{}, next: 100}
	pauses := 0
	n, err := StopPostgres(tb.list, tb.signal, func() { pauses++ })
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range tb.procs {
		if p.Comm == "postgres" {
			t.Fatalf("postgres process %d survived", p.PID)
		}
	}
	if len(tb.procs) != 2 {
		t.Fatalf("other processes touched: %v", tb.procs)
	}
	// The backend forked while the table was first listed is killed too.
	if n != 4 {
		t.Fatalf("killed %d, want 4 (postmaster, two backends, the forked one)", n)
	}
	// Within the first round every stop comes before any kill.
	firstKill := -1
	for i, e := range tb.events {
		if strings.HasPrefix(e, "kill") && firstKill < 0 {
			firstKill = i
		}
		if strings.HasPrefix(e, "stop") && firstKill >= 0 {
			t.Fatalf("a process was stopped after a kill: %v", tb.events)
		}
	}
	if firstKill != 4 {
		t.Fatalf("events %v: want four stops, then the kills", tb.events)
	}
	if pauses != 1 {
		t.Fatalf("%d pauses, want 1 (one round to kill, one to find none)", pauses)
	}
}

func TestStopPostgresGivesUpWhenProcessesRemain(t *testing.T) {
	list := func() ([]Process, error) { return []Process{{PID: 7, Comm: "postgres"}}, nil }
	signal := func(int, syscall.Signal) error { return syscall.EPERM }
	if _, err := StopPostgres(list, signal, func() {}); err == nil {
		t.Fatal("no error although a postgres process could not be killed")
	}
}

func TestListProcessesSkipsExitedProcesses(t *testing.T) {
	root := t.TempDir()
	for pid, stat := range map[string]string{
		"10":   "10 (postgres) S 1 10 10 0 -1",
		"11":   "11 (postgres) Z 10 10 10 0 -1",
		"12":   "12 (we (i) rd) R 1 12 12 0 -1",
		"self": "",
	} {
		os.MkdirAll(filepath.Join(root, pid), 0o755)
		os.WriteFile(filepath.Join(root, pid, "stat"), []byte(stat), 0o644)
	}
	got, err := ListProcesses(root)
	if err != nil {
		t.Fatal(err)
	}
	want := map[int]string{10: "postgres", 12: "we (i) rd"}
	if len(got) != len(want) {
		t.Fatalf("listed %v, want %v", got, want)
	}
	for _, p := range got {
		if want[p.PID] != p.Comm {
			t.Fatalf("listed %v, want %v", got, want)
		}
	}
}

func TestATimerForAnEarlierDeadlineDoesNothing(t *testing.T) {
	f, fired := counting()
	f.Arm(100*tick, Monotonic()+100*tick)
	f.mu.Lock()
	stale := f.generation
	f.mu.Unlock()
	f.Keepalive(Monotonic() + time.Hour)
	// The earlier deadline's timer had already started when the keepalive came.
	f.expire(stale)
	if fired.Load() != 0 {
		t.Fatal("a timer for an earlier deadline fired the fence")
	}
}

func TestStopFiresAnArmedFenceOnly(t *testing.T) {
	f, fired := counting()
	c, _ := dial(t, f)
	path := c.RemoteAddr().String()
	c.Close()
	if err := Stop(path); err == nil || err.Error() != "error disarmed" || fired.Load() != 0 {
		t.Fatalf("a disarmed fence: %v, fired %d times", err, fired.Load())
	}
	f.Arm(100*tick, Monotonic()+100*tick)
	if err := Stop(path); err != nil {
		t.Fatal(err)
	}
	time.Sleep(tick)
	if fired.Load() != 1 || f.Status() != "fired" {
		t.Fatalf("fired %d times, status %q", fired.Load(), f.Status())
	}
	if err := Stop(path + "-none"); err == nil {
		t.Fatal("no fence, no error")
	}
}
