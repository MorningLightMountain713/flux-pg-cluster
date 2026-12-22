package main

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/patroni"
)

// Every member other than the primary holds copies of the primary's dumps,
// read over the members' PostgreSQL connection, so losing the primary's node
// loses no dump. Dumping on a standby instead would be cancelled by recovery
// conflicts, or need replay held back for the length of the dump.

// dumpCopyChunk is how much of a dump one read takes.
const dumpCopyChunk = 8 << 20

// errDumpGone is a dump the primary pruned while it was being copied.
var errDumpGone = errors.New("the dump is no longer on the primary")

type remoteDump struct {
	Name string
	Size int64
}

// dumpTime is the time a dump's name records.
func dumpTime(name string) (time.Time, bool) {
	stamp, ok := strings.CutPrefix(name, backupFilePrefix)
	if !ok {
		return time.Time{}, false
	}
	stamp, ok = strings.CutSuffix(stamp, backupFileSuffix)
	if !ok {
		return time.Time{}, false
	}
	t, err := time.Parse("20060102T150405Z", stamp)
	return t, err == nil
}

// dumpToCopy is the primary's newest dump when this member does not hold it,
// else "".
func dumpToCopy(remote []remoteDump, local []backupFile) (remoteDump, bool) {
	var newest remoteDump
	var newestAt time.Time
	for _, d := range remote {
		if at, ok := dumpTime(d.Name); ok && at.After(newestAt) {
			newest, newestAt = d, at
		}
	}
	if newest.Name == "" {
		return remoteDump{}, false
	}
	for _, f := range local {
		if filepath.Base(f.path) == newest.Name {
			return remoteDump{}, false
		}
	}
	return newest, true
}

// copyDumpTo writes size bytes, read with read(offset, length), to dst. read
// returns errDumpGone once the file has gone.
func copyDumpTo(dst string, size int64, read func(offset, length int64) ([]byte, error)) error {
	f, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	for offset := int64(0); offset < size; {
		length := min(int64(dumpCopyChunk), size-offset)
		data, err := read(offset, length)
		if err != nil {
			return err
		}
		if int64(len(data)) != length {
			return fmt.Errorf("read %d bytes at %d, wanted %d", len(data), offset, length)
		}
		if _, err := f.Write(data); err != nil {
			return err
		}
		offset += length
	}
	return f.Sync()
}

// runningUserHome is the home directory of the user this process runs as.
func runningUserHome() string {
	if u, err := user.Current(); err == nil && u.HomeDir != "" {
		return u.HomeDir
	}
	return os.TempDir()
}

// peerSQL runs query on peer as the superuser over the members' TLS
// connection and returns its unaligned output.
func peerSQL(cfg *config.Config, peer, query string) (string, error) {
	cmd := exec.Command("psql", "-X", "-At", "-v", "ON_ERROR_STOP=1", "-d", peerConnString(cfg, peer), "-c", query)
	cmd.Env = append(os.Environ(), peerSQLEnv(cfg)...)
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

// peerConnString reaches peer's PostgreSQL as the superuser, over TLS when the
// cluster has it. A connection that stops answering fails within about five
// seconds (tcp_user_timeout, keepalives), as a connection attempt does
// (connect_timeout): a session kept open must not wait on a dead peer longer.
func peerConnString(cfg *config.Config, peer string) string {
	conn := fmt.Sprintf("host=%s port=%d dbname=postgres user=postgres connect_timeout=5 "+
		"tcp_user_timeout=5000 keepalives=1 keepalives_idle=10 keepalives_interval=5 keepalives_count=2",
		peer, cfg.HostPostgresPort)
	if cfg.SSLEnabled {
		conn += " sslmode=verify-ca sslrootcert=" + clusterCertDir + "/ca/ca.crt sslcert=" + clusterCertDir +
			"/postgres/client.crt sslkey=" + clusterCertDir + "/postgres/client.key"
	}
	return conn
}

// peerSQLEnv is psql's environment for a peer: the password, and the running
// user's HOME, where libpq looks for a default client certificate
// (supervisord hands every program root's HOME, which another user cannot read).
func peerSQLEnv(cfg *config.Config) []string {
	return []string{"PGPASSWORD=" + cfg.PostgresSuperuserPassword, "HOME=" + runningUserHome(),
		"PGAPPNAME=" + agentApplicationName}
}

// agentApplicationName is the application_name of the agent's own connections
// to a peer.
const agentApplicationName = "flux-agent"

func listRemoteDumps(cfg *config.Config, peer, dir string) ([]remoteDump, error) {
	out, err := peerSQL(cfg, peer, fmt.Sprintf(
		"SELECT f || ' ' || s.size FROM pg_ls_dir(%s, true, false) f, pg_stat_file(%s || '/' || f, true) s "+
			"WHERE f LIKE %s AND s.size IS NOT NULL",
		sqlLiteral(dir), sqlLiteral(dir), sqlLiteral(backupFilePrefix+"%"+backupFileSuffix)))
	if err != nil {
		return nil, err
	}
	var dumps []remoteDump
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		name, size, ok := strings.Cut(line, " ")
		if !ok {
			continue
		}
		n, err := strconv.ParseInt(size, 10, 64)
		if err != nil {
			continue
		}
		dumps = append(dumps, remoteDump{Name: name, Size: n})
	}
	return dumps, nil
}

func readRemoteChunk(cfg *config.Config, peer, path string, offset, length int64) ([]byte, error) {
	out, err := peerSQL(cfg, peer, fmt.Sprintf(
		"SELECT coalesce(encode(pg_read_binary_file(%s, %d, %d, true), 'base64'), 'GONE')",
		sqlLiteral(path), offset, length))
	if err != nil {
		return nil, err
	}
	text := strings.Join(strings.Fields(out), "")
	if text == "GONE" {
		return nil, errDumpGone
	}
	return base64.StdEncoding.DecodeString(text)
}

// localReplicaOf returns the leader's address when this member is a running
// replica, else "".
func localReplicaOf(cfg *config.Config) string {
	pc := patroni.New(cfg.SSLEnabled, cfg.PatroniAPIPort)
	defer pc.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	info, err := pc.GetInfo(ctx, "127.0.0.1")
	if err != nil || info.Role != "replica" || info.State != "running" && info.State != "streaming" {
		return ""
	}
	c, err := pc.Cluster(ctx, "127.0.0.1")
	if err != nil {
		return ""
	}
	for _, m := range c.Members {
		if (m.Role == "leader" || m.Role == "primary" || m.Role == "master") && m.Host != cfg.MyIP {
			return m.Host
		}
	}
	return ""
}

// copyPrimaryDump copies the primary's newest dump when this member does not
// hold it, and reports whether it did.
func copyPrimaryDump(cfg *config.Config, leader, dir string, retain int, maxBytes int64) bool {
	remote, err := listRemoteDumps(cfg, leader, dir)
	if err != nil {
		pkglog.Warnf("dump copy: list the primary's dumps on %s: %v", leader, err)
		return false
	}
	d, ok := dumpToCopy(remote, listBackups(dir))
	if !ok {
		return false
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		pkglog.Errorf("dump copy: create %s: %v", dir, err)
		return false
	}
	finalPath := filepath.Join(dir, d.Name)
	tmpPath := finalPath + ".tmp"
	err = copyDumpTo(tmpPath, d.Size, func(offset, length int64) ([]byte, error) {
		return readRemoteChunk(cfg, leader, filepath.Join(dir, d.Name), offset, length)
	})
	if err == nil {
		err = verifyDump(tmpPath)
	}
	if err == nil {
		at, _ := dumpTime(d.Name)
		err = os.Chtimes(tmpPath, at, at)
	}
	if err == nil {
		err = os.Rename(tmpPath, finalPath)
	}
	if err != nil {
		_ = os.Remove(tmpPath)
		pkglog.Warnf("dump copy: %s from %s: %v", d.Name, leader, err)
		return false
	}
	pkglog.Infof("dump copy: %s from the primary %s (%s)", d.Name, leader, humanBytes(d.Size))
	pruneBackups(dir, retain, maxBytes, finalPath)
	return true
}
