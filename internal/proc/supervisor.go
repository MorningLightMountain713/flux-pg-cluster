package proc

import (
	"os"
	"os/exec"
	"strings"

	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
)

// The programs the supervisor runs in a member's container.
const (
	Etcd     = "etcd"
	EtcdVote = "etcd-vote"
	Patroni  = "patroni"
	Proxy    = "proxy"
	Backup   = "backup"
)

// supervisor is the supervisor's own command, a variable so that tests name
// another.
var supervisor = "supervisorctl"

// supervise runs one supervisor command; what it prints goes to this program's
// output, and a failure is logged.
func supervise(args ...string) error {
	cmd := exec.Command(supervisor, args...)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	err := cmd.Run()
	if err != nil {
		pkglog.Warnf("supervisorctl %v: %v", args, err)
	}
	return err
}

// Start starts programs that are not running.
func Start(programs ...string) error { return supervise(append([]string{"start"}, programs...)...) }

// Stop stops programs and returns once they have ended.
func Stop(programs ...string) error { return supervise(append([]string{"stop"}, programs...)...) }

// Restart stops and starts programs.
func Restart(programs ...string) error { return supervise(append([]string{"restart"}, programs...)...) }

// Signal sends a signal, by its name without SIG, to a program.
func Signal(sig, program string) error { return supervise("signal", sig, program) }

// Running reports whether the supervisor shows program as running.
func Running(program string) bool {
	out, _ := exec.Command(supervisor, "status", program).Output()
	return strings.Contains(string(out), "RUNNING")
}
