package fence

import (
	"sync/atomic"
	"testing"
	"time"
)

const cyclesPerSecond = 3_393_821_000

// machine is a virtual machine's clocks, moved by hand.
type machine struct {
	mono, cycles, rtc time.Duration
	noRTC             bool
}

func (m *machine) run(d time.Duration) { m.mono += d; m.cycles += d; m.rtc += d }

// held is a hypervisor's pause: the system's clock stands still.
func (m *machine) held(d time.Duration) { m.cycles += d; m.rtc += d }

// toDisk is a suspend to disk, as measured on QEMU: the cycle counter comes back with a short jump.
func (m *machine) toDisk(d time.Duration) { m.cycles += 135 * time.Millisecond; m.rtc += d }

func (m *machine) detector() *pauseDetector {
	return newPauseDetector(func() time.Duration { return m.mono },
		func() uint64 { return uint64(1e12 + m.cycles.Seconds()*cyclesPerSecond) },
		func() (time.Duration, bool) { return m.rtc.Truncate(time.Second), !m.noRTC }, m.run)
}

func near(got, want, by time.Duration) bool { return got >= want-by && got <= want+by }

func TestAPauseShowsItsLength(t *testing.T) {
	for _, c := range []struct {
		name  string
		event func(m *machine)
		noRTC bool
		want  time.Duration
		by    time.Duration
	}{
		{"held", func(m *machine) { m.held(20 * time.Second) }, false, 20 * time.Second, 10 * time.Millisecond},
		{"held, no real-time clock", func(m *machine) { m.held(20 * time.Second) }, true, 20 * time.Second, 10 * time.Millisecond},
		{"held briefly", func(m *machine) { m.held(300 * time.Millisecond) }, false, 300 * time.Millisecond, 10 * time.Millisecond},
		{"to disk", func(m *machine) { m.toDisk(30 * time.Second) }, false, 30 * time.Second, time.Second},
		{"not scheduled", func(m *machine) { m.run(40 * time.Second) }, false, 0, 0},
		{"real-time clock set forward", func(m *machine) { m.rtc += time.Hour }, false, 0, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			m := &machine{noRTC: c.noRTC}
			d := m.detector()
			for range 500 {
				m.run(pauseCheck)
				if lost, ok := d.check(); lost != 0 || !ok {
					t.Fatalf("before the event: lost %v, ok %v", lost, ok)
				}
			}
			m.run(pauseCheck)
			c.event(m)
			if lost, ok := d.check(); !ok || !near(lost, c.want, c.by) {
				t.Fatalf("lost %v, ok %v, want %v", lost, ok, c.want)
			}
			for range 500 {
				m.run(pauseCheck)
				if lost, ok := d.check(); lost != 0 || !ok {
					t.Fatalf("after the event: lost %v, ok %v", lost, ok)
				}
			}
			m.run(10 * time.Second) // not scheduled: the rate must not have learnt from the pause
			if lost, ok := d.check(); lost != 0 || !ok {
				t.Fatalf("waiting after the event: lost %v, ok %v", lost, ok)
			}
		})
	}
}

func TestABrokenCycleCounterIsNotBelieved(t *testing.T) {
	for name, event := range map[string]func(m *machine){
		"leaps ahead alone": func(m *machine) { m.cycles += 20 * time.Second },
		"goes back":         func(m *machine) { m.cycles -= time.Second },
	} {
		m := &machine{}
		d := m.detector()
		m.run(pauseCheck)
		event(m)
		if lost, ok := d.check(); ok || lost != 0 {
			t.Errorf("%s: lost %v, ok %v, want it given up", name, lost, ok)
		}
	}
	if newPauseDetector(Monotonic, nil, hardwareClock, time.Sleep) != nil {
		t.Error("a detector without a cycle counter")
	}
}

func TestADriftingRateIsNoPause(t *testing.T) {
	m := &machine{}
	d := m.detector()
	for range 100_000 { // 33 minutes, the counter 200 ppm fast
		m.run(pauseCheck)
		m.cycles += pauseCheck / 5000
		if lost, ok := d.check(); lost != 0 || !ok {
			t.Fatalf("lost %v, ok %v at %v", lost, ok, m.mono)
		}
	}
	m.run(20 * time.Minute) // not scheduled for long: the rate is known well by now
	m.cycles += 20 * time.Minute / 5000
	if lost, _ := d.check(); lost != 0 {
		t.Fatalf("lost %v after a long wait", lost)
	}
}

// paused is an armed fence on a machine moved by hand.
func paused(timeout, deadline time.Duration) (*Fence, *machine, *atomic.Int32) {
	f, fired := counting()
	m := &machine{}
	f.mono = func() time.Duration { return m.mono }
	f.detector = m.detector()
	f.Arm(timeout, m.mono+deadline)
	return f, m, fired
}

func TestAPauseBringsTheDeadlineForward(t *testing.T) {
	f, m, fired := paused(28*time.Second, 28*time.Second)
	m.run(5 * time.Second)
	m.held(10 * time.Second)
	if got := f.Handle("status"); fired.Load() != 0 || got == "fired" {
		t.Fatalf("stopped after 15 of 28 s: %s", got)
	}
	if left := f.deadline.Sub(f.now()); !near(left, 13*time.Second, 100*time.Millisecond) {
		t.Fatalf("%v left, want 13 s", left)
	}
	m.held(20 * time.Second)
	f.Handle("status")
	time.Sleep(tick)
	if got := f.Handle("status"); fired.Load() != 1 || got != "fired" {
		t.Fatalf("fired %d times, status %q: the cover ended during the pause", fired.Load(), got)
	}
}

func TestADeadlineCountsOnlyThePausesItSpans(t *testing.T) {
	f, m, _ := paused(28*time.Second, 28*time.Second)
	m.run(time.Second)
	sent := m.mono // the keeper asks for the leader key
	m.run(time.Second)
	m.held(10 * time.Second)
	f.Handle("status") // the check that runs every pauseCheck
	m.run(time.Second)
	after := m.mono // and again after the pause
	if got := f.Keepalive(sent + 28*time.Second); got != "" {
		t.Fatal(got)
	}
	if left := f.deadline.Sub(f.now()); !near(left, 16*time.Second, 100*time.Millisecond) {
		t.Fatalf("%v left for a key asked for before the pause, want 16 s", left)
	}
	f.Keepalive(after + 28*time.Second)
	if left := f.deadline.Sub(f.now()); !near(left, 28*time.Second, 100*time.Millisecond) {
		t.Fatalf("%v left for a key asked for after the pause, want 28 s", left)
	}
}
