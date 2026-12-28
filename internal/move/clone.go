package move

import (
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/files"
	"github.com/RunOnFlux/flux-pg-cluster/internal/identity"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
	"github.com/RunOnFlux/flux-pg-cluster/internal/pgdata"
)

// moveCopyHeadroom is the space a copy needs beyond the source's databases:
// the WAL streamed while it runs, and the archive that follows.
const moveCopyHeadroom = 2 << 30

// sourceFacts is what a source member reports about itself.
type sourceFacts struct {
	Primary  bool
	SystemID string
	Major    string
	Version  string
	Bytes    int64
}

// localFacts is what this member offers a copy.
type localFacts struct {
	Major     string
	Arch      string
	FreeBytes int64
}

const sourceFactsQuery = "SELECT CASE WHEN pg_is_in_recovery() THEN 'standby' ELSE 'primary' END" +
	" || '|' || (SELECT system_identifier FROM pg_control_system())::text" +
	" || '|' || current_setting('server_version_num') || '|' || version()" +
	" || '|' || (SELECT sum(pg_database_size(oid)) FROM pg_database)::bigint::text"

// parseSourceFacts reads one row of sourceFactsQuery.
func parseSourceFacts(row string) (sourceFacts, error) {
	parts := strings.Split(strings.TrimSpace(row), "|")
	if len(parts) != 5 {
		return sourceFacts{}, fmt.Errorf("source facts %q", row)
	}
	major, err := majorFromVersionNum(parts[2])
	if err != nil {
		return sourceFacts{}, err
	}
	bytes, err := strconv.ParseInt(parts[4], 10, 64)
	if err != nil {
		return sourceFacts{}, fmt.Errorf("source size %q", parts[4])
	}
	if parts[0] != "primary" && parts[0] != "standby" {
		return sourceFacts{}, fmt.Errorf("source role %q", parts[0])
	}
	return sourceFacts{Primary: parts[0] == "primary", SystemID: parts[1], Major: major, Version: parts[3], Bytes: bytes}, nil
}

// platformOf is the CPU a PostgreSQL version() string was built for, as Go names it.
func platformOf(version string) string {
	switch {
	case strings.Contains(version, "x86_64"):
		return "amd64"
	case strings.Contains(version, "aarch64"):
		return "arm64"
	}
	return ""
}

// expectedSource is the identity the source must have: the one the spec pins,
// else the one it had when this member started.
func expectedSource(cfg *config.Config) string {
	if cfg.ExpectedSystemID != "" {
		return cfg.ExpectedSystemID
	}
	return cfg.MoveSourceSystemID
}

// moveCloneRefusal says why this member may not copy the source, or "".
func moveCloneRefusal(src sourceFacts, here localFacts, expected string) string {
	switch {
	case !src.Primary:
		return "the source member is not its primary"
	case expected != "" && expected != src.SystemID:
		return fmt.Sprintf("the source is cluster %s, not the expected %s", src.SystemID, expected)
	case src.Major != here.Major:
		return fmt.Sprintf("the source runs major %s, this member %s", src.Major, here.Major)
	case platformOf(src.Version) != here.Arch:
		return fmt.Sprintf("the source's architecture (%s) is not this member's %s", src.Version, here.Arch)
	case src.Bytes+moveCopyHeadroom > here.FreeBytes:
		return fmt.Sprintf("not enough space: the source holds %d bytes, %d are free", src.Bytes, here.FreeBytes)
	}
	return ""
}

// connstringHosts are the hosts a libpq connection string names, in either form.
func connstringHosts(conn string) []string {
	var hosts string
	if rest, ok := strings.CutPrefix(conn, "postgresql://"); ok {
		if at := strings.LastIndex(rest, "@"); at >= 0 {
			rest = rest[at+1:]
		}
		hosts, _, _ = strings.Cut(rest, "/")
	} else {
		for _, f := range strings.Fields(conn) {
			if v, ok := strings.CutPrefix(f, "host="); ok {
				hosts = v
			}
		}
	}
	var out []string
	for _, h := range strings.Split(hosts, ",") {
		if host, _, err := net.SplitHostPort(h); err == nil {
			h = host
		}
		if h = strings.TrimSpace(h); h != "" {
			out = append(out, h)
		}
	}
	return out
}

// connectsToSource reports whether Patroni hands the replica method the move's
// source: in a standby cluster every clone runs the standby cluster's method,
// and a replica's clone names this cluster's standby leader instead.
func connectsToSource(conn string, sourceIPs []string) bool {
	for _, h := range connstringHosts(conn) {
		if slices.Contains(sourceIPs, h) {
			return true
		}
	}
	return false
}

// moveCloneArgs are the parameters Patroni passes a replica method.
func moveCloneArgs(args []string) map[string]string {
	out := map[string]string{}
	for _, a := range args {
		if k, v, ok := strings.Cut(strings.TrimPrefix(a, "--"), "="); ok {
			out[k] = v
		}
	}
	return out
}

// RunMoveClone is Patroni's flux_move replica method on the standby leader
// of a moving cluster: it copies the source's primary into a staging
// directory, renames it into place and gives the copy this cluster's identity.
func RunMoveClone(args []string) {
	params := moveCloneArgs(args)
	dataDir, connstring := params["datadir"], params["connstring"]
	if dataDir == "" || connstring == "" {
		pkglog.Fatalf("move-clone needs --datadir and --connstring")
	}
	cfg, err := member.Load()
	if err != nil {
		pkglog.Fatalf("move-clone config: %v", err)
	}
	src, moving, err := cfg.MoveSource()
	if err != nil || !moving {
		pkglog.Fatalf("move-clone outside a move: %v", err)
	}
	if cfg.MoveFromIPs, err = member.DiscoverAppIPs(cfg, src.App); err != nil {
		pkglog.Fatalf("the move's source %s: %v", src.App, err)
	}
	plan, err := pgdata.CurrentPostgresPlan()
	if err != nil {
		pkglog.Fatalf("PostgreSQL plan: %v", err)
	}
	if !connectsToSource(connstring, cfg.MoveFromIPs) {
		// A replica cloning from this cluster's standby leader, which already
		// holds this cluster's identity.
		pkglog.Infof("MOVE: cloning from this cluster's standby leader")
		if err := baseBackupInto(plan.Run, dataDir, connstring); err != nil {
			pkglog.Fatalf("%v", err)
		}
		return
	}
	here := localFacts{Major: plan.Run, Arch: runtime.GOARCH, FreeBytes: freeBytes(filepath.Dir(dataDir))}
	var facts sourceFacts
	refusal := "no source member answered"
	for _, host := range cfg.MoveFromIPs {
		row, err := member.SourceSQL(cfg, src, host, sourceFactsQuery)
		if err != nil {
			pkglog.Warnf("source member %s: %v", host, err)
			continue
		}
		if facts, err = parseSourceFacts(row); err != nil {
			pkglog.Warnf("source member %s: %v", host, err)
			continue
		}
		if refusal = moveCloneRefusal(facts, here, expectedSource(cfg)); refusal == "" || facts.Primary {
			break
		}
	}
	if refusal != "" {
		pkglog.Fatalf("MOVE COPY REFUSED: %s", refusal)
	}
	stopLease := make(chan struct{})
	defer close(stopLease)
	go holdMoveCloneLease(cfg, stopLease)
	pkglog.Warnf("MOVE: copying cluster %s (%d bytes) from %s", facts.SystemID, facts.Bytes, src.App)
	if err := baseBackupInto(plan.Run, dataDir, connstring); err != nil {
		pkglog.Fatalf("%v", err)
	}
	if err := adoptMovedHistory(cfg, src, dataDir, facts.SystemID); err != nil {
		pkglog.Fatalf("give the copy this cluster's identity: %v", err)
	}
	pkglog.Infof("MOVE: copy of %s placed at %s", src.App, dataDir)
}

// baseBackupInto copies the server connstring names into dataDir through a
// staging directory beside it, renamed into place: a member restarted
// mid-copy finds no half-copy.
func baseBackupInto(major, dataDir, connstring string) error {
	staging := filepath.Join(filepath.Dir(dataDir), ".flux-move-copy")
	if err := os.RemoveAll(staging); err != nil {
		return fmt.Errorf("remove a stale copy: %w", err)
	}
	cmd := exec.Command(filepath.Join(paths.PostgresRoot, major, "bin", "pg_basebackup"),
		"-D", staging, "-X", "stream", "--checkpoint=fast", "--no-password", "-d", connstring)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Run(); err != nil {
		_ = os.RemoveAll(staging)
		return fmt.Errorf("pg_basebackup: %w", err)
	}
	if err := os.Remove(dataDir); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("the data directory is not empty: %w", err)
	}
	if err := os.Rename(staging, dataDir); err != nil {
		return fmt.Errorf("place the copy: %w", err)
	}
	return nil
}

// adoptMovedHistory rewrites the copied cluster history for this app: the
// same system identifier and lineage, this app, scope and members, and the
// app it moved from. The source's history names the source, which every
// identity guard here would refuse.
func adoptMovedHistory(cfg *config.Config, src config.MoveSource, dataDir, systemID string) error {
	var lineage []string
	access := ""
	if old, err := identity.ReadHistory(dataDir); err == nil {
		lineage, access = old.Lineage, old.ClientAccess
	} else if !os.IsNotExist(err) {
		return err
	}
	h := identity.ClusterHistory{Version: identity.HistoryVersionFor(lineage), App: cfg.AppName, Scope: cfg.PatroniScope,
		SystemID: systemID, Members: member.UnionIPs(cfg.ClusterIPs), Lineage: lineage, MovedFrom: src.App, ClientAccess: access}
	b, err := json.MarshalIndent(h, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(identity.HistoryPath(dataDir)), 0o700); err != nil {
		return err
	}
	return files.WriteAtomic(identity.HistoryPath(dataDir), b)
}

// freeBytes is the space available to this process at path.
func freeBytes(path string) int64 {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return 0
	}
	return int64(st.Bavail) * int64(st.Bsize)
}
