package guard

import (
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/identity"
)

// fakeGuard records what the guard did.
type fakeGuard struct {
	data, isRetired   bool
	armErr, retireErr error
	did               []string
	published         identity.PlacementView
}

func (f *fakeGuard) hasData() bool { return f.data }
func (f *fakeGuard) arm() error {
	f.did = append(f.did, "arm")
	return f.armErr
}
func (f *fakeGuard) retired() bool { return f.isRetired }
func (f *fakeGuard) retire() error {
	f.did = append(f.did, "retire")
	if f.retireErr == nil {
		f.isRetired = true
	}
	return f.retireErr
}
func (f *fakeGuard) publish(view identity.PlacementView) error {
	f.did = append(f.did, "publish")
	f.published = view
	return nil
}
func (f *fakeGuard) withdrawView() { f.did = append(f.did, "withdraw") }
func (f *fakeGuard) exit()         { f.did = append(f.did, "exit") }

func newGuard(f *fakeGuard, armed, running bool) *placementGuard {
	return &placementGuard{memberAddress: "10.0.0.1", armed: armed, running: running, deadline: &atomic.Int64{}, do: f}
}

const here, other = "10.0.0.1", "10.0.0.2"

func look(at time.Duration, complete bool, ips ...string) placementLook {
	return placementLook{ips: ips, at: at, complete: complete}
}

func TestAGuardArmsOnceAWholeViewIncludesAMemberWithData(t *testing.T) {
	f := &fakeGuard{}
	g := newGuard(f, false, true)
	g.observe(look(10*time.Second, true, here, other))
	if g.armed {
		t.Fatal("armed a member that holds no data")
	}
	f.data = true
	g.observe(look(13*time.Second, false, here))
	if g.armed {
		t.Fatal("armed on a view that was not whole")
	}
	g.observe(look(16*time.Second, true, here, other))
	if !g.armed || g.deadline.Load() != int64(16*time.Second+identity.PlacementLease) || !f.published.Armed {
		t.Fatalf("armed %v, deadline %v, published %+v; want armed with the deadline a lease after the look", g.armed, time.Duration(g.deadline.Load()), f.published)
	}

	f = &fakeGuard{data: true, armErr: errors.New("disk")}
	g = newGuard(f, false, true)
	g.observe(look(10*time.Second, true, here))
	if g.armed || g.deadline.Load() != 0 {
		t.Fatal("a guard whose mark could not be written counts as armed")
	}
}

func TestAnIncludedMemberNeverRenewsADeadlineThatHasPassed(t *testing.T) {
	f := &fakeGuard{data: true}
	g := newGuard(f, true, true)
	g.observe(look(10*time.Second, true, here))
	deadline := time.Duration(g.deadline.Load())
	g.observe(look(deadline, true, here))
	if got := strings.Join(f.did, " "); got != "publish exit" || time.Duration(g.deadline.Load()) != deadline {
		t.Fatalf("did %q with the deadline at %v; want the container ended and the deadline left at %v", got, time.Duration(g.deadline.Load()), deadline)
	}
}

func TestAnArmedMemberLeftOutOfWholeViewsForTwoPollsIsFencedBeforeItEnds(t *testing.T) {
	f := &fakeGuard{data: true}
	g := newGuard(f, true, true)
	g.observe(look(10*time.Second, true, here, other))
	f.did = nil
	g.observe(look(13*time.Second, true, other))
	g.observe(look(16*time.Second, true, other))
	if got := strings.Join(f.did, " "); got != "publish publish" {
		t.Fatalf("after one poll left out: %q, want nothing but the view", got)
	}
	g.observe(look(19*time.Second, true, other))
	if got := strings.Join(f.did, " "); got != "publish publish retire exit" {
		t.Fatalf("after two polls left out: %q, want the mark written and then the end", got)
	}

	// Not running: the mark is written and nothing ends; it then may not start.
	f = &fakeGuard{data: true}
	g = newGuard(f, true, false)
	g.observe(look(10*time.Second, true, other))
	g.observe(look(16*time.Second, true, other))
	if got := strings.Join(f.did, " "); got != "publish retire publish" {
		t.Fatalf("not running: %q", got)
	}
	if g.mayStart(17*time.Second, nil) {
		t.Fatal("a fenced member may start")
	}

	// The mark cannot be written: the member is not fenced by it and goes on.
	f = &fakeGuard{data: true, retireErr: errors.New("disk")}
	g = newGuard(f, true, true)
	g.observe(look(10*time.Second, true, other))
	g.observe(look(16*time.Second, true, other))
	if got := strings.Join(f.did, " "); got != "publish retire publish" {
		t.Fatalf("with the mark unwritable: %q", got)
	}
}

func TestAMemberThatIsNotArmedIsNeverFencedAndAViewThatIsNotWholeFencesNobody(t *testing.T) {
	f := &fakeGuard{}
	g := newGuard(f, false, true)
	for at := 10; at <= 40; at += 3 {
		g.observe(look(time.Duration(at)*time.Second, true, other))
	}
	if strings.Contains(strings.Join(f.did, " "), "retire") {
		t.Fatal("a member that was never armed was fenced")
	}

	f = &fakeGuard{data: true}
	g = newGuard(f, true, true)
	g.observe(look(10*time.Second, true, other))
	g.observe(look(13*time.Second, false))
	g.observe(look(16*time.Second, true, other))
	g.observe(look(19*time.Second, true, other))
	if got := strings.Join(f.did, " "); got != "publish withdraw publish publish" {
		t.Fatalf("a view that was not whole between two that left the member out: %q; the count starts again after it", got)
	}
}

func TestTheSupervisorStartsOnlyWithinALeaseOnceTheGuardIsArmed(t *testing.T) {
	f := &fakeGuard{data: true}
	g := newGuard(f, false, false)
	if !g.mayStart(5*time.Second, nil) {
		t.Fatal("a member that is not armed waits for a look")
	}
	g = newGuard(f, true, false)
	if g.mayStart(5*time.Second, nil) {
		t.Fatal("an armed member starts before any look included it")
	}
	g.observe(look(10*time.Second, true, here))
	if !g.mayStart(10*time.Second+identity.PlacementLease-time.Second, nil) {
		t.Fatal("an armed member within its lease may not start")
	}
	if g.mayStart(10*time.Second+identity.PlacementLease, nil) {
		t.Fatal("an armed member starts at the end of its lease")
	}
	if g.mayStart(11*time.Second, errors.New("no clock")) {
		t.Fatal("an armed member starts on a clock that cannot be read")
	}
	g.running = true
	if g.mayStart(11*time.Second, nil) {
		t.Fatal("a running supervisor is started again")
	}
}
