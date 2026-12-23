package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/files"
	"github.com/RunOnFlux/flux-pg-cluster/internal/fluxapi"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
)

const (
	placementProtocol      = 1 // Version 1 peers enforce a lease no longer than placementLease.
	placementLease         = 45 * time.Second
	placementPoll          = 3 * time.Second
	placementRecoveryDelay = placementLease + 2*placementPoll
)

func placementArmedFile() string { return filepath.Join(pgDataDir(), ".flux-agent", "placement-guard") }
func placementRetiredFile() string {
	return filepath.Join(pgDataDir(), ".flux-agent", "placement-retired")
}

type placementView struct {
	IPs      []string      `json:"ips"`
	Since    time.Duration `json:"since"`
	Observed time.Duration `json:"observed"`
	Armed    bool          `json:"armed"`
}

// Linux uptime includes suspend and is shared by processes in the container.
// Elapsed-time decisions must not depend on clocks agreeing between hosts.
func placementUptime() (time.Duration, error) {
	data, err := os.ReadFile("/proc/uptime")
	if err != nil {
		return 0, err
	}
	uptime, _, _ := strings.Cut(string(data), " ")
	seconds, err := strconv.ParseFloat(uptime, 64)
	return time.Duration(seconds * float64(time.Second)), err
}

func readPlacementView() (placementView, bool) {
	var view placementView
	data, err := os.ReadFile(paths.PlacementView)
	if err != nil || json.Unmarshal(data, &view) != nil {
		return view, false
	}
	now, err := placementUptime()
	return view, err == nil && view.Since > 0 && view.Observed >= view.Since && view.Observed <= now &&
		now-view.Observed <= 2*placementPoll
}

func placementSource(cfg *config.Config) string {
	source := sha256.Sum256([]byte(strings.TrimRight(cfg.FluxAPIURL, "/")))
	return hex.EncodeToString(source[:])
}

// A node still listed during a rolling update may renew its existing lease.
// Enrollment, retirement and recovery require the full declared topology.
func fetchPlacementView(ctx context.Context, api *fluxapi.Client, app string) ([]string, bool) {
	ips, err := api.ListIPs(ctx, app)
	if err != nil {
		return nil, false
	}
	unique := unionIPs(ips)
	count, err := api.InstanceCount(ctx, app)
	return unique, err == nil && len(unique) == count && len(unique) == len(ips)
}

func placementMarkerExists(path string) bool {
	_, err := os.Stat(path)
	return !errors.Is(err, os.ErrNotExist)
}

// The container's PID 1 owns the lease. Exiting that PID terminates all
// processes in its PID namespace, including direct PostgreSQL sessions and
// detached postmasters. Supervisor alone cannot fence detached children.
// placementLook is one look at where Flux places the app.
type placementLook struct {
	ips      []string
	at       time.Duration // the container's uptime at the look
	complete bool          // Flux's view was whole
}

// guardEffects is what the guard does to the member besides deciding.
type guardEffects interface {
	hasData() bool // the member holds a PostgreSQL cluster
	arm() error    // record on the volume that this member is guarded
	retired() bool // the volume records that this member was fenced
	retire() error // record that on the volume
	publish(view placementView) error
	withdrawView() // remove the published view
	exit()         // end the container
}

// placementGuard is the guard's state between two looks.
type placementGuard struct {
	myIP          string
	armed         bool
	running       bool          // the supervisor has been started
	view          placementView // the last whole view and since when it stands
	eligibleUntil time.Duration // the uptime until which the last look that included this member allows it to run
	deadline      *atomic.Int64 // the uptime at which enforcePlacementDeadline ends the container
	do            guardEffects
}

// observe takes one look. A look that includes this member extends its lease,
// never past a deadline that has already passed, and arms the guard once the
// member holds data. An armed member left out of whole views for two polls
// is recorded as fenced before its deadline, and ends if it runs.
func (g *placementGuard) observe(current placementLook) {
	included := slices.Contains(current.ips, g.myIP)
	if included {
		// Do not renew a deadline that has already expired.
		if deadline := g.deadline.Load(); deadline > 0 && current.at >= time.Duration(deadline) {
			g.do.exit()
			return
		}
		g.eligibleUntil = current.at + placementLease
		if current.complete && !g.armed && g.do.hasData() {
			if err := g.do.arm(); err != nil {
				pkglog.Warnf("could not enroll placement guard: %v", err)
			} else {
				g.armed = true
				pkglog.Infof("placement guard enrolled for %s", g.myIP)
			}
		}
	}
	if g.armed && g.running && included {
		g.deadline.Store(int64(g.eligibleUntil))
	}
	if !current.complete {
		g.view = placementView{}
		g.do.withdrawView()
		return
	}
	if !slices.Equal(g.view.IPs, current.ips) {
		g.view.Since = current.at
	}
	g.view.IPs, g.view.Observed = current.ips, current.at
	// The exclusion is recorded before the deadline: the watchdog does not
	// wait for storage if writing this mark stalls.
	if g.armed && !included && g.view.Observed-g.view.Since >= 2*placementPoll && !g.do.retired() {
		if err := g.do.retire(); err != nil {
			pkglog.Errorf("cannot persist placement retirement: %v", err)
		} else {
			pkglog.Warnf("PLACEMENT FENCED: %s absent from the complete Flux placement view", g.myIP)
			if g.running {
				g.do.exit()
				return
			}
		}
	}
	g.view.Armed = g.armed
	if err := g.do.publish(g.view); err != nil {
		g.do.withdrawView()
		pkglog.Warnf("could not publish placement view: %v", err)
	}
}

// mayStart reports whether the supervisor may be started now: never for a
// fenced member, and for an armed one only within the lease of a look that
// included it, on a clock that could be read.
func (g *placementGuard) mayStart(now time.Duration, clockErr error) bool {
	return !g.running && !g.do.retired() && (!g.armed || (clockErr == nil && now < g.eligibleUntil))
}

// volumeGuard are the guard's effects on a member's container.
type volumeGuard struct{ myIP string }

func (volumeGuard) hasData() bool {
	return files.Exists(filepath.Join(pgDataDir(), "global", "pg_control"))
}
func (v volumeGuard) arm() error  { return files.WriteAtomic(placementArmedFile(), []byte(v.myIP+"\n")) }
func (volumeGuard) retired() bool { return placementMarkerExists(placementRetiredFile()) }
func (v volumeGuard) retire() error {
	return files.WriteAtomic(placementRetiredFile(), []byte(v.myIP+"\n"))
}
func (volumeGuard) publish(view placementView) error {
	data, err := json.Marshal(view)
	if err != nil {
		return err
	}
	return files.WriteAtomic(paths.PlacementView, data)
}
func (volumeGuard) withdrawView() { _ = os.Remove(paths.PlacementView) }
func (volumeGuard) exit()         { os.Exit(1) }

// runSupervise is the container's first program. Without placement recovery,
// and on a member that was never guarded, it becomes the supervisor. With it,
// it starts the supervisor only while Flux places the app on this member,
// and ends the container when Flux no longer does.
func runSupervise() {
	_ = os.Remove(paths.PlacementView)
	armed := placementMarkerExists(placementArmedFile())
	enabled, _ := strconv.ParseBool(os.Getenv("FLUX_PLACEMENT_RECOVERY"))
	if !enabled && !armed && !placementMarkerExists(placementRetiredFile()) {
		path, err := exec.LookPath("supervisord")
		if err == nil {
			err = syscall.Exec(path, []string{path, "-n"}, os.Environ())
		}
		pkglog.Fatalf("start supervisor: %v", err)
	}
	if os.Getpid() != 1 {
		pkglog.Fatalf("placement guard must run as PID 1")
	}
	cfg, err := member.Load()
	if err != nil {
		pkglog.Fatalf("placement guard configuration: %v", err)
	}

	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGTERM, syscall.SIGINT)
	defer signal.Stop(signals)
	supervisorPath, err := exec.LookPath("supervisord")
	if err != nil {
		pkglog.Fatalf("locate supervisor: %v", err)
	}
	var supervisor *os.Process
	exited := make(chan error, 1)
	var runningDeadline atomic.Int64
	go enforcePlacementDeadline(&runningDeadline)
	guard := &placementGuard{myIP: cfg.MyIP, armed: armed, deadline: &runningDeadline, do: volumeGuard{myIP: cfg.MyIP}}

	looks := make(chan placementLook)
	go func() {
		api := fluxapi.New(cfg.FluxAPIURL)
		for {
			at, clockErr := placementUptime()
			ctx, cancel := context.WithTimeout(context.Background(), placementPoll)
			ips, complete := fetchPlacementView(ctx, api, cfg.AppName)
			cancel()
			if clockErr != nil {
				ips, complete = nil, false
			}
			looks <- placementLook{ips, at, complete}
			time.Sleep(placementPoll)
		}
	}()

	watch := time.NewTicker(250 * time.Millisecond)
	defer watch.Stop()
	for {
		select {
		case sig := <-signals:
			if supervisor != nil {
				_ = supervisor.Signal(sig)
				if err := <-exited; err != nil {
					pkglog.Fatalf("supervisor shutdown: %v", err)
				}
			}
			return
		case err := <-exited:
			pkglog.Fatalf("supervisor exited: %v", err)
		case current := <-looks:
			guard.observe(current)
		case <-watch.C:
		}

		now, err := placementUptime()
		if guard.mayStart(now, err) {
			if guard.armed {
				runningDeadline.Store(int64(guard.eligibleUntil))
			}
			supervisor, err = os.StartProcess(supervisorPath, []string{supervisorPath, "-n"}, &os.ProcAttr{
				Env: os.Environ(), Files: []*os.File{os.Stdin, os.Stdout, os.Stderr},
			})
			if err != nil {
				pkglog.Fatalf("start supervisor: %v", err)
			}
			guard.running = true
			go func(pid int) { exited <- reapContainerChildren(pid) }(supervisor.Pid)
		}
	}
}

// Lease enforcement does not wait on a network request, filesystem sync or
// a logging pipe. PID 1's exit closes even sessions bypassing the proxy.
func enforcePlacementDeadline(deadline *atomic.Int64) {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for range ticker.C {
		if until := deadline.Load(); until > 0 {
			now, err := placementUptime()
			if err != nil || now >= time.Duration(until) {
				os.Exit(1)
			}
		}
	}
}

// When running as PID 1 we also adopt PostgreSQL children that have detached
// from their launcher. Reap them while waiting for the Supervisor process.
func reapContainerChildren(supervisorPID int) error {
	for {
		var status syscall.WaitStatus
		pid, err := syscall.Wait4(-1, &status, 0, nil)
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		if err != nil {
			return err
		}
		if pid == supervisorPID {
			if status.Exited() && status.ExitStatus() == 0 {
				return nil
			}
			return fmt.Errorf("supervisor wait status: %v", status)
		}
	}
}
