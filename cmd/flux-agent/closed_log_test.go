package main

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

// agentArgsEnv makes the test binary run the agent's main with these
// arguments, as PostgreSQL runs /app/flux-agent.
const agentArgsEnv = "FLUX_AGENT_TEST_ARGS"

// childSignalEnv makes the test binary start a shell that sends itself SIGPIPE,
// as a program the agent starts, and exit 0 when the signal ended that shell.
const childSignalEnv = "FLUX_AGENT_TEST_CHILD_SIGPIPE"

func TestMain(m *testing.M) {
	if args := os.Getenv(agentArgsEnv); args != "" {
		os.Args = append([]string{"flux-agent"}, strings.Split(args, "\n")...)
		main()
		os.Exit(0)
	}
	if os.Getenv(childSignalEnv) != "" {
		outliveClosedLog()
		cmd := exec.Command("sh", "-c", "kill -PIPE $$; exit 0")
		cmd.Run()
		if status := cmd.ProcessState.Sys().(syscall.WaitStatus); status.Signaled() && status.Signal() == syscall.SIGPIPE {
			os.Exit(0)
		}
		os.Exit(3)
	}
	os.Exit(m.Run())
}

// runAgentWithLog runs the agent with out as its standard output and error,
// and reports the signal that ended it, if one did, and its exit status.
func runAgentWithLog(t *testing.T, out *os.File, args ...string) (syscall.Signal, int) {
	t.Helper()
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(), agentArgsEnv+"="+strings.Join(args, "\n"))
	cmd.Stdout, cmd.Stderr = out, out
	err := cmd.Run()
	var exit *exec.ExitError
	if err != nil && !errors.As(err, &exit) {
		t.Fatal(err)
	}
	status := cmd.ProcessState.Sys().(syscall.WaitStatus)
	if status.Signaled() {
		return status.Signal(), -1
	}
	return 0, status.ExitStatus()
}

// PostgreSQL stops recovery when its restore_command is ended by a signal, and
// the command's output is PostgreSQL's log, which the supervisor closes when
// Patroni ends while PostgreSQL stays up.
func TestAClosedLogDoesNotEndTheAgent(t *testing.T) {
	// A restore into a directory that is no PostgreSQL data: the agent says why
	// and exits 1.
	args := []string{"wal-restore", "000000010000000000000001", filepath.Join(t.TempDir(), "pg_wal", "RECOVERYXLOG")}

	logFile := filepath.Join(t.TempDir(), "log")
	open, err := os.Create(logFile)
	if err != nil {
		t.Fatal(err)
	}
	sig, code := runAgentWithLog(t, open, args...)
	open.Close()
	written, _ := os.ReadFile(logFile)
	if sig != 0 || code != 1 || !strings.Contains(string(written), "wal-restore") {
		t.Fatalf("with its log open: signal %v, status %d, log %q; want status 1 and a line", sig, code, written)
	}

	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	r.Close()
	defer w.Close()
	if sig, code := runAgentWithLog(t, w, args...); sig != 0 || code != 1 {
		t.Fatalf("with its log closed: signal %v, status %d; want status 1 as with the log open", sig, code)
	}
}

// A pipeline the agent starts ends as the shell expects only when its
// programs still die of SIGPIPE.
func TestProgramsTheAgentStartsKeepSIGPIPE(t *testing.T) {
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(), childSignalEnv+"=1")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("a shell started by the agent outlived SIGPIPE: %v %s", err, out)
	}
}
