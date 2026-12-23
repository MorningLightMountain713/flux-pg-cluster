// Package proc starts and stops programs: the supervisor's, and those the
// agent runs itself.
package proc

import (
	"bufio"
	"context"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

// OutliveClosedLog keeps a write to a closed standard output or error from
// ending this program. PostgreSQL runs wal-archive and wal-restore with its own
// log as their output, and the supervisor closes that log when Patroni ends
// while PostgreSQL stays up. Go ends a program on such a write unless the
// program takes SIGPIPE itself, and PostgreSQL ends recovery when its
// restore_command is ended by a signal. Programs started from here keep
// SIGPIPE's default.
func OutliveClosedLog() {
	signal.Notify(make(chan os.Signal, 1), syscall.SIGPIPE)
}

// ReadLines starts cmd with input and gives handle each line it writes, until
// cmd ends or ctx does, whatever still holds cmd's output open.
func ReadLines(ctx context.Context, cmd *exec.Cmd, input string, handle func(string)) {
	cmd.WaitDelay = time.Second
	cmd.Stdin = strings.NewReader(input)
	out, err := cmd.StdoutPipe()
	if err != nil || cmd.Start() != nil {
		return
	}
	defer cmd.Wait()
	go func() {
		<-ctx.Done()
		out.Close()
	}()
	for lines := bufio.NewScanner(out); lines.Scan(); {
		handle(lines.Text())
	}
}
