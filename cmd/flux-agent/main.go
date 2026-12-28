// Command flux-agent is the all-in-one cluster management agent that replaces
// the entrypoint.sh, start-etcd.sh, update-cluster.sh shell scripts and adds a
// TCP proxy that routes writes to the current Patroni primary.
package main

import (
	"fmt"
	"os"

	"github.com/RunOnFlux/flux-pg-cluster/internal/backup"
	"github.com/RunOnFlux/flux-pg-cluster/internal/cycle"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdboot"
	"github.com/RunOnFlux/flux-pg-cluster/internal/guard"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/move"
	"github.com/RunOnFlux/flux-pg-cluster/internal/proc"
	"github.com/RunOnFlux/flux-pg-cluster/internal/proxy"
	"github.com/RunOnFlux/flux-pg-cluster/internal/settings"
	"github.com/RunOnFlux/flux-pg-cluster/internal/version"
	"github.com/RunOnFlux/flux-pg-cluster/internal/wal"
)

func usage() {
	fmt.Fprintf(os.Stderr, `flux-agent — Flux PostgreSQL cluster agent (version %s)

Usage:
  flux-agent <subcommand> [args]

Subcommands:
  start        The container's first program: init, then supervise
  init         Run one-shot cluster initialization (replaces entrypoint.sh)
  etcd-start   Start etcd with join/bootstrap logic (replaces start-etcd.sh)
  etcd-vote    Ask etcd's voters to promote this member until it votes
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
`, version.Number)
}

func main() {
	proc.OutliveClosedLog()
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	switch os.Args[1] {
	case "create-cluster":
		etcdboot.RunCreateCluster(os.Args[2:])
	case "refuse-initdb":
		etcdboot.RunRefuseInitDB()
	case "promise-seconds":
		settings.CmdPromiseSeconds()
	case "patroni-start":
		etcdboot.RunPatroniStart()
	case "move-cutover":
		move.RunMoveCutover(os.Args[2:])
	case "move-clone":
		move.RunMoveClone(os.Args[2:])
	case "verify-promotion":
		wal.RunVerifyPromotion()
	case "start":
		runStart()
	case "supervise":
		guard.RunSupervise()
	case "init":
		etcdboot.RunInit(os.Args[2:])
	case "etcd-start":
		etcdboot.RunEtcdStart(os.Args[2:])
	case "etcd-vote":
		etcdboot.RunEtcdVote()
	case "daemon":
		cycle.RunDaemon(os.Args[2:])
	case "proxy":
		proxy.RunProxy(os.Args[2:])
	case "backup":
		backup.RunBackup(os.Args[2:])
	case "fence":
		runFence()
	case "wal-archive":
		wal.RunWALArchive(os.Args[2:])
	case "wal-restore":
		wal.RunWALRestore(os.Args[2:])
	case "wal-peers":
		wal.RunWALPeers()
	case "on-role-change":
		wal.RunOnRoleChange(os.Args[2:])
	case "healthcheck":
		cycle.RunHealthcheck()
	case "version", "--version", "-v":
		fmt.Println(version.Number)
	case "help", "--help", "-h":
		usage()
	default:
		pkglog.Errorf("unknown subcommand: %q", os.Args[1])
		usage()
		os.Exit(2)
	}
}
