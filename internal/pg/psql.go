package pg

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
	"github.com/RunOnFlux/flux-pg-cluster/internal/proc"
)

// SocketDir holds the Unix socket of a member's PostgreSQL.
const SocketDir = paths.PostgresSockets

// StatementLimit bounds the agent's own statements, as a limit on the client:
// PostgreSQL's statement_timeout does not end a commit's wait for a replica.
const StatementLimit = 90 * time.Second

// writeOptions are for the agent's own writes. They wait for no replica: under
// strict synchronous replication a primary whose replicas are away commits
// nothing, and they return only once this agent goes on to admit them. Each
// write is repeated on whichever member is the primary next.
const writeOptions = "-c synchronous_commit=local"

func local(ctx context.Context, port int, args ...string) *exec.Cmd {
	return Command(ctx, "psql", append([]string{"-X", "-h", SocketDir, "-p", strconv.Itoa(port), "-d", "postgres"}, args...)...)
}

// LocalBatch runs statements on this member's PostgreSQL over its socket, as
// the superuser, with the agent's write options, and returns what psql
// printed, rows and errors together. It stops at the first failing statement.
func LocalBatch(port int, statements string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), StatementLimit)
	defer cancel()
	cmd := local(ctx, port, "-v", "ON_ERROR_STOP=1", "-At")
	cmd.Env = environment(cmd, "PGOPTIONS="+writeOptions)
	cmd.Stdin = strings.NewReader(statements)
	return cmd.CombinedOutput()
}

// LocalQuery runs one statement on this member's PostgreSQL over its socket,
// as the superuser, and returns its rows unaligned.
func LocalQuery(port int, query string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), StatementLimit)
	defer cancel()
	out, err := local(ctx, port, "-At", "-v", "ON_ERROR_STOP=1", "-c", query).CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("%w: %s", err, strings.TrimSpace(string(out)))
	}
	return strings.TrimSpace(string(out)), nil
}

// LocalStream keeps one psql open on this member's PostgreSQL, gives it input
// and hands each line it prints to handle, until ctx ends or psql does.
func LocalStream(ctx context.Context, port int, input string, handle func(line string)) {
	proc.ReadLines(ctx, local(ctx, port, "-q", "-At", "-v", "ON_ERROR_STOP=1"), input, handle)
}

// RemoteQuery runs one statement over the connection conn describes, with env
// added to psql's environment, and returns its rows unaligned as psql printed
// them. An error carries the first line psql wrote about it.
func RemoteQuery(conn string, env []string, query string) (string, error) {
	cmd := exec.Command("psql", "-X", "-At", "-v", "ON_ERROR_STOP=1", "-d", conn, "-c", query)
	cmd.Env = append(os.Environ(), env...)
	out, err := cmd.Output()
	if err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) && len(exit.Stderr) > 0 {
			return "", fmt.Errorf("%w: %s", err, strings.TrimSpace(strings.SplitN(string(exit.Stderr), "\n", 2)[0]))
		}
		return "", err
	}
	return string(out), nil
}

// Literal is value as an SQL string literal.
func Literal(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "''") + "'"
}
