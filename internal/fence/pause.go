package fence

import (
	"os"
	"strconv"
	"strings"
	"time"

	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
)

// A hypervisor that pauses this machine stops its system clocks, so a deadline
// on them comes too late by the length of the pause. Two clocks of the
// hardware show it: the processor's cycle counter runs on through a pause, and
// the real-time clock follows the host's time. A machine suspended to disk gets
// its cycle counter back as it was, but for a short jump while it resumes.
const (
	// pauseCheck is how often the clocks are compared.
	pauseCheck = 20 * time.Millisecond
	// minJump is the least the cycle counter must gain on the system clock
	// between two checks to look like a pause.
	minJump = 50 * time.Millisecond
	// rtcStep is the real-time clock's resolution, twice: one reading is
	// compared with another.
	rtcStep = 2 * time.Second
	// rtcRefresh bounds how old the real-time clock's reference is.
	rtcRefresh = time.Minute
)

// pauseDetector compares the system's monotonic clock with the hardware's.
type pauseDetector struct {
	mono   func() time.Duration
	cycles func() uint64
	rtc    func() (time.Duration, bool)

	perSecond  float64 // the cycle counter's rate
	last       time.Duration
	lastCycles uint64
	since      time.Duration // the start of the time perSecond is measured over
	sinceCycle uint64
	rtcOK      bool
	rtcMono    time.Duration
	rtcAt      time.Duration
}

// newPauseDetector measures the cycle counter's rate for a moment. It returns
// nil where no counter is known to run through a pause.
func newPauseDetector(mono func() time.Duration, cycles func() uint64, rtc func() (time.Duration, bool),
	sleep func(time.Duration)) *pauseDetector {
	if cycles == nil {
		return nil
	}
	p := &pauseDetector{mono: mono, cycles: cycles, rtc: rtc}
	m, c := mono(), cycles()
	sleep(200 * time.Millisecond)
	p.last, p.lastCycles = mono(), cycles()
	if p.last <= m || p.lastCycles <= c {
		return nil
	}
	p.perSecond = float64(p.lastCycles-c) / (p.last - m).Seconds()
	p.restart()
	return p
}

func (p *pauseDetector) restart() {
	p.since, p.sinceCycle = p.last, p.lastCycles
	p.readRTC()
}

func (p *pauseDetector) readRTC() {
	p.rtcAt, p.rtcOK = p.rtc()
	p.rtcMono = p.mono()
}

// check returns how long this machine stood still since the last check, and
// false once the cycle counter proved unusable.
func (p *pauseDetector) check() (lost time.Duration, ok bool) {
	m, c := p.mono(), p.cycles()
	jump := time.Duration(float64(int64(c-p.lastCycles))/p.perSecond*float64(time.Second)) - (m - p.last)
	p.last, p.lastCycles = m, c
	if jump < -minJump {
		return 0, false // the counter went back: processors disagree
	}
	if jump < minJump {
		if span := m - p.since; span > time.Second {
			p.perSecond = float64(c-p.sinceCycle) / span.Seconds()
		}
		if m-p.rtcMono > rtcRefresh {
			p.readRTC()
		}
		return 0, true
	}
	wasOK, wasAt, wasMono := p.rtcOK, p.rtcAt, p.rtcMono
	p.restart()
	if !wasOK || !p.rtcOK {
		return jump, true
	}
	byRTC := (p.rtcAt - wasAt) - (p.rtcMono - wasMono)
	if jump > 2*rtcStep && byRTC < jump/2 {
		return 0, false // a pause this long shows on both
	}
	if byRTC > jump+rtcStep {
		return byRTC, true // suspended to disk
	}
	return jump, true
}

// hardwareClock reads the machine's real-time clock.
func hardwareClock() (time.Duration, bool) {
	raw, err := os.ReadFile("/sys/class/rtc/rtc0/since_epoch")
	if err != nil {
		return 0, false
	}
	s, err := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64)
	return time.Duration(s) * time.Second, err == nil
}

// pause is one time this machine stood still: when, on the system's clock, and
// for how long.
type pause struct{ at, lost time.Duration }

// WatchPauses brings an armed deadline forward by the time this machine stood
// still, until stop is closed.
func (f *Fence) WatchPauses(stop <-chan struct{}) {
	d := newPauseDetector(f.mono, cycleCounter, hardwareClock, time.Sleep)
	if d == nil {
		pkglog.Infof("fence: no clock here shows a pause of this machine")
		return
	}
	f.mu.Lock()
	f.detector = d
	f.mu.Unlock()
	t := time.NewTicker(pauseCheck)
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case <-t.C:
			f.mu.Lock()
			f.noticePause()
			f.mu.Unlock()
		}
	}
}

// noticePause must be called with f.mu held.
func (f *Fence) noticePause() {
	if f.detector == nil {
		return
	}
	lost, ok := f.detector.check()
	if !ok {
		f.detector = nil
		pkglog.Warnf("fence: the processor's cycle counter is not usable: a pause of this machine goes unnoticed")
		return
	}
	if lost == 0 {
		return
	}
	now := f.mono()
	f.pauses = append(f.pauses, pause{at: now, lost: lost})
	if lost >= time.Second {
		pkglog.Warnf("fence: this machine stood still for %.1f s", lost.Seconds())
	}
	if f.armed {
		f.setDeadline(f.given)
	}
}

// lostSince is how long this machine stood still since start, a moment of the
// system's clock. Pauses no deadline can reach back to are forgotten.
func (f *Fence) lostSince(start time.Duration) time.Duration {
	var lost time.Duration
	kept := f.pauses[:0]
	for _, p := range f.pauses {
		if p.at >= start {
			lost += p.lost
		}
		if p.at >= f.mono()-pauseMemory {
			kept = append(kept, p)
		}
	}
	f.pauses = kept
	return lost
}

// pauseMemory is longer than any timeout.
const pauseMemory = time.Hour
