package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/patroni"
)

// walArchiveDir holds this member's copy of the cluster's WAL, beside the
// versioned data directories on the member's volume, one directory per
// database system (wal-archive/<system identifier>/): WAL and timeline
// histories of one system are never restored into another, such as the
// cluster a major upgrade creates.
var walArchiveDir = filepath.Join(postgresMount, "wal-archive")

// walSystemID is the system identifier of the data directory a WAL path
// belongs to. PostgreSQL passes archive_command and restore_command a path
// under the data directory's pg_wal (relative to the data directory, where
// it runs them; absolute from pg_rewind), and pg_control begins with the
// 64-bit system identifier in the server's byte order in every major.
func walSystemID(walPath string) (string, error) {
	abs, err := filepath.Abs(walPath)
	if err != nil {
		return "", err
	}
	f, err := os.Open(filepath.Join(filepath.Dir(filepath.Dir(abs)), "global", "pg_control"))
	if err != nil {
		return "", err
	}
	defer f.Close()
	var id [8]byte
	if _, err := io.ReadFull(f, id[:]); err != nil {
		return "", err
	}
	return strconv.FormatUint(binary.NativeEndian.Uint64(id[:]), 10), nil
}

// walFileName matches the files PostgreSQL archives and restores: segments,
// partial segments, timeline histories and backup labels.
var walFileName = regexp.MustCompile(`^[0-9A-F]{8}(\.history|[0-9A-F]{16}(\.partial|\.[0-9A-F]{8}\.backup)?)$`)

// runWALArchive is archive_command: wal-archive <path> <file>. Every member
// archives (archive_mode always) so each keeps its own copy. The archive
// serves replicas that need WAL the leader recycled; it is not a backup, so a
// file that cannot be written is logged and reported archived rather than
// holding up WAL recycling on this member.
func runWALArchive(args []string) {
	if len(args) != 2 || !walFileName.MatchString(args[1]) {
		pkglog.Errorf("wal-archive: want <path> <WAL file name>, got %q", args)
		os.Exit(2)
	}
	if pgDataDir() == postgresMount {
		return // data at the volume's root: the archive would sit inside it
	}
	maxBytes := envInt64Or("WAL_ARCHIVE_MAX_BYTES", 2<<30)
	system, err := walSystemID(args[0])
	if err != nil {
		pkglog.Warnf("wal-archive %s not archived: system identifier: %v", args[1], err)
		return
	}
	if err := archiveWAL(walArchiveDir, system, args[0], args[1], maxBytes); err != nil {
		if errors.Is(err, errWALDiffers) {
			pkglog.Errorf("wal-archive %s: %v", args[1], err)
			os.Exit(1)
		}
		pkglog.Warnf("wal-archive %s not archived: %v", args[1], err)
	}
}

var errWALDiffers = errors.New("a different file is already archived under this name")

// archiveWAL copies src into root/system as name, durably, after pruning the
// whole archive to maxBytes. A file already archived with the same contents
// is success; one with different contents is errWALDiffers.
func archiveWAL(root, system, src, name string, maxBytes int64) error {
	dir := filepath.Join(root, system)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	dst := filepath.Join(dir, name)
	if existing, err := os.ReadFile(dst); err == nil {
		incoming, err := os.ReadFile(src)
		if err != nil {
			return err
		}
		if !bytes.Equal(existing, incoming) {
			return errWALDiffers
		}
		return nil
	}
	if err := pruneWALArchive(root, system, maxBytes, name); err != nil {
		return err
	}
	return copyDurably(src, dst)
}

// copyDurably writes src to dst through a temporary file, fsyncs it and the
// directory, so dst is either absent or complete.
func copyDurably(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	tmp := dst + ".tmp"
	out, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		os.Remove(tmp)
		return err
	}
	if err := out.Sync(); err != nil {
		out.Close()
		os.Remove(tmp)
		return err
	}
	if err := out.Close(); err != nil {
		os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, dst); err != nil {
		os.Remove(tmp)
		return err
	}
	d, err := os.Open(filepath.Dir(dst))
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// pruneWALArchive frees room under root until the whole archive and one more
// segment fit in maxBytes: first other systems' archives, least recently
// written first, then system's oldest segments. Timeline histories of system
// are small and always kept; keep is never removed.
func pruneWALArchive(root, system string, maxBytes int64, keep string) error {
	const segment = 16 << 20
	type other struct {
		path     string
		size     int64
		modified int64
	}
	var others []other
	var total int64
	tops, err := os.ReadDir(root)
	if err != nil {
		return err
	}
	for _, e := range tops {
		if !e.IsDir() || e.Name() == system {
			continue
		}
		o := other{path: filepath.Join(root, e.Name())}
		filepath.WalkDir(o.path, func(_ string, d os.DirEntry, err error) error {
			if err == nil && d.Type().IsRegular() {
				if info, err := d.Info(); err == nil {
					o.size += info.Size()
					if m := info.ModTime().UnixNano(); m > o.modified {
						o.modified = m
					}
				}
			}
			return nil
		})
		others = append(others, o)
		total += o.size
	}
	dir := filepath.Join(root, system)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	type file struct {
		name string
		size int64
	}
	var segments []file
	for _, e := range entries {
		info, err := e.Info()
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		total += info.Size()
		if strings.HasSuffix(e.Name(), ".tmp") || (walFileName.MatchString(e.Name()) && !strings.HasSuffix(e.Name(), ".history") && e.Name() != keep) {
			segments = append(segments, file{e.Name(), info.Size()})
		}
	}
	sort.Slice(others, func(i, j int) bool { return others[i].modified < others[j].modified })
	for _, o := range others {
		if total+segment <= maxBytes {
			break
		}
		if err := os.RemoveAll(o.path); err != nil {
			return err
		}
		total -= o.size
	}
	// Segment names sort by timeline then position; the oldest WAL goes first.
	sort.Slice(segments, func(i, j int) bool { return segments[i].name[8:] < segments[j].name[8:] })
	for _, f := range segments {
		if total+segment <= maxBytes {
			break
		}
		if err := os.Remove(filepath.Join(dir, f.name)); err != nil {
			return err
		}
		total -= f.size
	}
	return nil
}

// runWALRestore is restore_command: wal-restore <file> <path>. It takes the
// file from this member's archive, else from a live peer's archive over the
// members' PostgreSQL connection, every peer asked at once (through wal-peers'
// open sessions, or directly when it does not answer); a file no member holds exits 1, and
// PostgreSQL falls back to pg_wal and streaming. PostgreSQL also calls it for
// files that do not exist (the next timeline's history at every promotion),
// so a peer that cannot answer must cost nothing: only members Patroni lists
// are asked.
func runWALRestore(args []string) {
	if len(args) != 2 || !walFileName.MatchString(args[0]) {
		pkglog.Errorf("wal-restore: want <WAL file name> <path>, got %q", args)
		os.Exit(2)
	}
	name, dst := args[0], args[1]
	if why := restoreRefused(name, dst); why != "" {
		pkglog.Infof("wal-restore %s refused: %s", name, why)
		os.Exit(1)
	}
	system, err := walSystemID(dst)
	if err != nil {
		pkglog.Warnf("wal-restore %s: system identifier: %v", name, err)
		os.Exit(1)
	}
	own := filepath.Join(walArchiveDir, system, name)
	if _, err := os.Stat(own); err == nil {
		if err := copyDurably(own, dst); err != nil {
			pkglog.Warnf("wal-restore %s from this member's archive: %v", name, err)
			os.Exit(1)
		}
		clearRestoreMiss(restoreMissFile)
		return
	}
	cfg := config.FromEnv()
	if err := config.LoadClusterEnv(cfg); err != nil {
		pkglog.Warnf("wal-restore %s: cluster configuration: %v", name, err)
		os.Exit(1)
	}
	data, peer, answers, served := askWALPeers(walPeersSocket, system, name, walPeersLookupTimeout+5*time.Second)
	if !served {
		data, peer, answers = restoreFromPeers(restorePeers(cfg), func(peer string) ([]byte, error) {
			return fetchPeerWAL(cfg, peer, system, name)
		})
	}
	if data == nil {
		if src, moving, _ := cfg.MoveSource(); moving {
			if ips := moveSourceIPs(); len(ips) > 0 {
				path := filepath.Join(walArchiveDir, system, name)
				var more []string
				data, peer, more = restoreFromPeers(ips, func(ip string) ([]byte, error) {
					out, err := sourceSQL(cfg, src, ip, peerWALQuery(path))
					if err != nil {
						return nil, err
					}
					return decodePeerWAL(out)
				})
				answers = append(answers, more...)
			}
		}
	}
	if data != nil {
		if err := writeRestored(dst, data); err != nil {
			pkglog.Warnf("wal-restore %s from %s: %v", name, peer, err)
			os.Exit(1)
		}
		pkglog.Infof("wal-restore %s from %s's archive", name, peer)
		clearRestoreMiss(restoreMissFile)
		return
	}
	if firstRestoreMiss(restoreMissFile, name) {
		pkglog.Infof("%s", restoreMissMessage(name, answers))
	}
	os.Exit(1)
}

// restoreFromPeers asks every peer at once and returns the file from the first
// that holds it, without waiting for the others; with none, it returns nil
// once every peer has answered, with each answer in the order the peers came.
// A lookup over a slow link costs the slowest peer, not the sum of them.
func restoreFromPeers(peers []string, fetch func(peer string) ([]byte, error)) ([]byte, string, []string) {
	type result struct {
		i    int
		data []byte
		err  error
	}
	results := make(chan result, len(peers))
	for i, peer := range peers {
		go func() {
			data, err := fetch(peer)
			results <- result{i, data, err}
		}()
	}
	answers := make([]string, len(peers))
	for range peers {
		r := <-results
		switch {
		case r.err != nil:
			answers[r.i] = peers[r.i] + ": " + r.err.Error()
		case r.data == nil:
			answers[r.i] = peers[r.i] + ": not held"
		default:
			return r.data, peers[r.i], nil
		}
	}
	return nil, "", answers
}

// restoreMissFile names the last file no archive held. PostgreSQL asks for
// the segment it waits on every few seconds; a miss is logged once per file.
const restoreMissFile = "/tmp/flux-wal-restore-miss"

// firstRestoreMiss records name as missed and reports whether it was not
// already the last miss.
func firstRestoreMiss(path, name string) bool {
	if b, err := os.ReadFile(path); err == nil && strings.TrimSpace(string(b)) == name {
		return false
	}
	_ = os.WriteFile(path, []byte(name+"\n"), 0o600)
	return true
}

func clearRestoreMiss(path string) { _ = os.Remove(path) }

// restoreMissMessage says that no archive holds name, with each peer's answer;
// PostgreSQL then reads pg_wal or streams.
func restoreMissMessage(name string, answers []string) string {
	if len(answers) == 0 {
		return fmt.Sprintf("wal-restore %s: not in this member's archive, no peer to ask", name)
	}
	return fmt.Sprintf("wal-restore %s: not in this member's archive; peers: %s", name, strings.Join(answers, "; "))
}

// restorePeers is every peer whose member key Patroni's /cluster lists. A
// member that died or is cut off from etcd has lost its key by the time its
// leader key expired, so a promotion never waits on it. Without an answer
// from Patroni it is every member the cluster was configured with.
func restorePeers(cfg *config.Config) []string {
	pc := patroni.New(cfg.SSLEnabled, cfg.PatroniAPIPort)
	defer pc.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	c, err := pc.Cluster(ctx, "127.0.0.1")
	var listed []patroni.ClusterMember
	if c != nil {
		listed = c.Members
	}
	return peersToAsk(listed, err, config.List(cfg.EtcdHosts), cfg.MyIP)
}

func peersToAsk(listed []patroni.ClusterMember, listErr error, configured []string, myIP string) []string {
	var peers []string
	if listErr == nil {
		for _, m := range listed {
			if m.Host != "" && m.Host != myIP {
				peers = append(peers, m.Host)
			}
		}
		return peers
	}
	for _, hostPort := range configured {
		if peer, _, err := net.SplitHostPort(hostPort); err == nil && peer != myIP {
			peers = append(peers, peer)
		}
	}
	return peers
}

// peerWALQuery reads path from a peer's archive, or returns no row when the
// peer does not hold it. It uses only pg_stat_file(path, missing_ok) and
// pg_read_binary_file(path, offset, length, missing_ok), which every major a
// peer may run has (the two-argument read exists from PostgreSQL 16); the
// length is the file's size because PostgreSQL 15 allocates it before reading.
func peerWALQuery(path string) string {
	return fmt.Sprintf("SELECT encode(pg_read_binary_file(f.path, 0, s.size, true), 'base64') "+
		"FROM (SELECT '%s'::text AS path) f, pg_stat_file(f.path, true) s WHERE s.size IS NOT NULL", path)
}

// fetchPeerWAL reads name from peer's archive of system over TLS; nil when
// the peer does not hold it.
func fetchPeerWAL(cfg *config.Config, peer, system, name string) ([]byte, error) {
	out, err := peerSQL(cfg, peer, peerWALQuery(filepath.Join(walArchiveDir, system, name)))
	if err != nil {
		return nil, err
	}
	return decodePeerWAL(out)
}

func writeRestored(dst string, data []byte) error {
	tmp := dst + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, dst)
}
