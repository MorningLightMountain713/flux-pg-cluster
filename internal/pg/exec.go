// Package pg holds PostgreSQL's own tools as the agent uses them: running
// them as the postgres user, psql, pg_controldata and positions in the WAL.
package pg

import (
	"context"
	"os"
	"os/exec"
	"os/user"
	"strconv"
	"syscall"
	"time"
)

// osUser is the user PostgreSQL and its tools run as.
const osUser = "postgres"

// Command is name with args, to run as the postgres user. When the agent is
// root it starts the program with that user's own identity, groups and home,
// so the program is the agent's child and a limit on ctx ends the program
// itself: under su or runuser the limit ends that wrapper, and the program
// goes on in a session of its own. The program runs in /tmp, which the
// postgres user can enter whatever the agent's directory is.
func Command(ctx context.Context, name string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Dir = "/tmp"
	cmd.WaitDelay = time.Second
	if os.Geteuid() != 0 {
		return cmd
	}
	u, err := user.Lookup(osUser)
	if err != nil {
		return cmd
	}
	uid, _ := strconv.ParseUint(u.Uid, 10, 32)
	gid, _ := strconv.ParseUint(u.Gid, 10, 32)
	credential := &syscall.Credential{Uid: uint32(uid), Gid: uint32(gid)}
	if groups, err := u.GroupIds(); err == nil {
		for _, g := range groups {
			if id, err := strconv.ParseUint(g, 10, 32); err == nil {
				credential.Groups = append(credential.Groups, uint32(id))
			}
		}
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{Credential: credential}
	cmd.Env = append(os.Environ(), "HOME="+u.HomeDir, "USER="+osUser, "LOGNAME="+osUser)
	return cmd
}

// Run runs name with args as the postgres user and returns what it printed,
// its output and its errors together.
func Run(ctx context.Context, name string, args ...string) ([]byte, error) {
	return Command(ctx, name, args...).CombinedOutput()
}

// environment is cmd's environment with more added: the agent's own when
// Command left it unset.
func environment(cmd *exec.Cmd, more ...string) []string {
	if cmd.Env == nil {
		return append(os.Environ(), more...)
	}
	return append(cmd.Env, more...)
}
