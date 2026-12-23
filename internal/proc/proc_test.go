package proc

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// childSignalEnv makes the test binary start a shell that sends itself SIGPIPE,
// as a program started after OutliveClosedLog, and exit 0 when the signal ended
// that shell.
const childSignalEnv = "FLUX_PROC_TEST_CHILD_SIGPIPE"

func TestMain(m *testing.M) {
	if os.Getenv(childSignalEnv) != "" {
		OutliveClosedLog()
		cmd := exec.Command("sh", "-c", "kill -PIPE $$; exit 0")
		cmd.Run()
		if status := cmd.ProcessState.Sys().(syscall.WaitStatus); status.Signaled() && status.Signal() == syscall.SIGPIPE {
			os.Exit(0)
		}
		os.Exit(3)
	}
	os.Exit(m.Run())
}

// A pipeline started from the agent ends as the shell expects only when its
// programs still die of SIGPIPE.
func TestStartedProgramsKeepSIGPIPE(t *testing.T) {
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(), childSignalEnv+"=1")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("a shell started after OutliveClosedLog outlived SIGPIPE: %v %s", err, out)
	}
}

// The limit ends the reading although a program the command started still
// holds its output.
func TestReadLinesEndsAtItsLimit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	var lines []string
	done := make(chan struct{})
	go func() {
		ReadLines(ctx, exec.CommandContext(ctx, "sh", "-c", "read line; echo $line; sleep 20 & wait"), "seen\n", func(line string) {
			lines = append(lines, line)
		})
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("still reading 5 s after the limit of 0.3 s")
	}
	if strings.Join(lines, " ") != "seen" {
		t.Fatalf("read %q before the limit, want the one line", lines)
	}
}

func TestTheSupervisorIsAskedByProgramName(t *testing.T) {
	dir := t.TempDir()
	asked := filepath.Join(dir, "asked")
	script := filepath.Join(dir, "supervisorctl")
	body := "#!/bin/sh\necho \"$@\" >> " + asked + "\n[ \"$1\" = status ] && echo \"$2 RUNNING pid 7\"\n[ \"$2\" = gone ] && exit 1\nexit 0\n"
	if err := os.WriteFile(script, []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}
	old := supervisor
	supervisor = script
	defer func() { supervisor = old }()

	if err := Stop(Patroni); err != nil {
		t.Fatal(err)
	}
	if err := Restart(Proxy, Backup); err != nil {
		t.Fatal(err)
	}
	if err := Signal("HUP", Patroni); err != nil {
		t.Fatal(err)
	}
	if !Running(Patroni) {
		t.Fatal("a program the supervisor shows as RUNNING was reported stopped")
	}
	if Start("gone") == nil {
		t.Fatal("a failed supervisor command returned no error")
	}
	got, _ := os.ReadFile(asked)
	if want := "stop patroni\nrestart proxy backup\nsignal HUP patroni\nstatus patroni\nstart gone\n"; string(got) != want {
		t.Fatalf("the supervisor was asked\n%swant\n%s", got, want)
	}
}
