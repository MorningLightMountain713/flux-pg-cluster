// Command flux-agent is the all-in-one cluster management agent that replaces
// the entrypoint.sh, start-etcd.sh, update-cluster.sh shell scripts and adds a
// TCP proxy that routes writes to the current Patroni primary.
package main

import (
	"fmt"
	"os"
	"os/signal"
	"syscall"

	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
)

var version = "dev"

func usage() {
	fmt.Fprintf(os.Stderr, `flux-agent — Flux PostgreSQL cluster agent (version %s)

Usage:
  flux-agent <subcommand> [args]

Subcommands:
  init         Run one-shot cluster initialization (replaces entrypoint.sh)
  etcd-start   Start etcd with join/bootstrap logic (replaces start-etcd.sh)
  daemon       Run the cluster reconciliation loop (replaces update-cluster.sh)
  proxy        Run TCP proxy routing writes to the current Patroni primary
  backup       Run periodic pg_dumpall backups on the primary (opt-in)
  fence        Stop PostgreSQL when Patroni stops renewing its armed deadline
  wal-peers    Keep a session open to each peer for restore_command's lookups
  create-cluster  Explicit first-time PostgreSQL creation; prints deployment identity
  healthcheck  Exit 0 once this member's etcd is a healthy voter and Patroni is ready
  on-role-change  Patroni's on_role_change callback: a new primary starts a new WAL segment
  version      Print version and exit
  help         Print this help message
`, version)
}

// outliveClosedLog keeps a write to a closed standard output or error from
// ending the agent. PostgreSQL runs wal-archive and wal-restore with its own
// log as their output, and the supervisor closes that log when Patroni ends
// while PostgreSQL stays up. Go ends a program on such a write unless the
// program takes SIGPIPE itself, and PostgreSQL ends recovery when its
// restore_command is ended by a signal. Programs the agent starts keep
// SIGPIPE's default.
func outliveClosedLog() {
	signal.Notify(make(chan os.Signal, 1), syscall.SIGPIPE)
}

func main() {
	outliveClosedLog()
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	switch os.Args[1] {
	case "create-cluster":
		runCreateCluster(os.Args[2:])
	case "refuse-initdb":
		runRefuseInitDB()
	case "promise-seconds":
		cmdPromiseSeconds()
	case "patroni-start":
		runPatroniStart()
	case "move-cutover":
		runMoveCutover(os.Args[2:])
	case "move-clone":
		runMoveClone(os.Args[2:])
	case "verify-promotion":
		runVerifyPromotion()
	case "supervise":
		runSupervise()
	case "init":
		runInit(os.Args[2:])
	case "etcd-start":
		runEtcdStart(os.Args[2:])
	case "daemon":
		runDaemon(os.Args[2:])
	case "proxy":
		runProxy(os.Args[2:])
	case "backup":
		runBackup(os.Args[2:])
	case "fence":
		runFence()
	case "wal-archive":
		runWALArchive(os.Args[2:])
	case "wal-restore":
		runWALRestore(os.Args[2:])
	case "wal-peers":
		runWALPeers()
	case "on-role-change":
		runOnRoleChange(os.Args[2:])
	case "healthcheck":
		runHealthcheck()
	case "version", "--version", "-v":
		fmt.Println(version)
	case "help", "--help", "-h":
		usage()
	default:
		pkglog.Errorf("unknown subcommand: %q", os.Args[1])
		usage()
		os.Exit(2)
	}
}
