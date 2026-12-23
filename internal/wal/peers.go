package wal

import (
	"bufio"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
	"github.com/RunOnFlux/flux-pg-cluster/internal/proc"
)

// wal-peers keeps one psql session per peer open, so a restore_command lookup
// costs a peer one round trip instead of a connection (TCP, TLS and
// authentication: about six over the members' links). wal-restore asks it over
// paths.WALPeersSocket and asks the peers itself when it does not answer.

// walPeersLookupTimeout bounds one lookup, every peer included.
const walPeersLookupTimeout = 60 * time.Second

// errSessionEnded is a session that ended instead of answering: its peer took
// no connection, or dropped the one it had.
var errSessionEnded = errors.New("psql ended")

// errPeerAway is the answer for a peer whose last session never answered.
var errPeerAway = errors.New("took no connection, dialled again beside this lookup")

// peerSession runs queries on one peer over a connection it keeps open.
type peerSession interface {
	Query(q string, timeout time.Duration) (string, error)
	Close()
}

// psqlSession is a psql process reading queries from its stdin. Each query is
// followed by an \echo of a marker that carries the query's error, if any
// (psql's ERROR and LAST_ERROR_MESSAGE), so its rows are the lines before the
// marker and nothing is read from stderr.
type psqlSession struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout *bufio.Reader
	n      int
}

// startPsqlSession starts psql connected by conn, with env added to its environment.
func startPsqlSession(psql, conn string, env []string) (*psqlSession, error) {
	cmd := exec.Command(psql, "-X", "-A", "-t", "-q", "-v", "ON_ERROR_STOP=0", "-d", conn)
	cmd.Env = append(os.Environ(), env...)
	cmd.Stderr = os.Stderr
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	return &psqlSession{cmd: cmd, stdin: stdin, stdout: bufio.NewReader(stdout)}, nil
}

// Query runs q and returns its rows, one per line. On an error the caller
// closes the session; the next lookup starts another.
func (s *psqlSession) Query(q string, timeout time.Duration) (string, error) {
	s.n++
	marker := fmt.Sprintf("__flux_wal_peers_end_%d__", s.n)
	type answer struct {
		rows string
		err  error
	}
	done := make(chan answer, 1)
	go func() {
		script := fmt.Sprintf("%s;\n\\if :ERROR\n\\echo %s error :LAST_ERROR_MESSAGE\n\\else\n\\echo %s\n\\endif\n",
			strings.TrimRight(q, "; \n"), marker, marker)
		if _, err := io.WriteString(s.stdin, script); err != nil {
			done <- answer{err: fmt.Errorf("%w: %v", errSessionEnded, err)}
			return
		}
		var rows []string
		for {
			line, err := s.stdout.ReadString('\n')
			if err != nil {
				done <- answer{err: fmt.Errorf("%w: %v", errSessionEnded, err)}
				return
			}
			line = strings.TrimRight(line, "\n")
			switch {
			case line == marker:
				done <- answer{rows: strings.Join(rows, "\n")}
				return
			case strings.HasPrefix(line, marker+" error "):
				done <- answer{err: errors.New(strings.TrimPrefix(line, marker+" error "))}
				return
			}
			rows = append(rows, line)
		}
	}()
	select {
	case a := <-done:
		return a.rows, a.err
	case <-time.After(timeout):
		return "", fmt.Errorf("no answer within %s", timeout)
	}
}

func (s *psqlSession) Close() {
	_ = s.stdin.Close()
	if s.cmd.Process != nil {
		_ = s.cmd.Process.Kill()
	}
	_ = s.cmd.Wait()
}

// walPeers holds a session per peer. Each peer's session serves one query at
// a time; different peers are asked at once.
type walPeers struct {
	mu       sync.Mutex
	sessions map[string]*peerSlot
	open     func(peer string) (peerSession, error)
}

type peerSlot struct {
	mu sync.Mutex
	s  peerSession
	// away: the session last opened for this peer ended without an answer.
	away bool
	// dialing: a session is being opened for this peer beside the lookups.
	dialing bool
	// dropped: the peer is no longer listed, and gets no session.
	dropped bool
}

func newWALPeers(open func(peer string) (peerSession, error)) *walPeers {
	return &walPeers{sessions: map[string]*peerSlot{}, open: open}
}

// keep closes the sessions of peers no longer listed and returns the slots of
// those listed.
func (w *walPeers) keep(peers []string) map[string]*peerSlot {
	w.mu.Lock()
	defer w.mu.Unlock()
	listed := map[string]bool{}
	for _, p := range peers {
		listed[p] = true
		if w.sessions[p] == nil {
			w.sessions[p] = &peerSlot{}
		}
	}
	for p, slot := range w.sessions {
		if !listed[p] {
			go func(slot *peerSlot) {
				slot.mu.Lock()
				defer slot.mu.Unlock()
				slot.dropped = true
				if slot.s != nil {
					slot.s.Close()
					slot.s = nil
				}
			}(slot)
			delete(w.sessions, p)
		}
	}
	out := map[string]*peerSlot{}
	for _, p := range peers {
		out[p] = w.sessions[p]
	}
	return out
}

// query runs q on peer's session, opening one if it has none, and a failed
// query drops the session. A lookup waits for a peer's session to open once:
// when the session opened for a peer ends without an answer, the lookups
// after it answer for that peer at once and have it dialled beside them. A
// promotion asks three times in a row, and a peer whose address no longer
// answers keeps each dial for libpq's connect_timeout.
func (w *walPeers) query(slot *peerSlot, peer, q string, timeout time.Duration) (string, error) {
	slot.mu.Lock()
	defer slot.mu.Unlock()
	opened := false
	if slot.s == nil {
		if slot.away {
			w.dialBeside(slot, peer)
			return "", errPeerAway
		}
		s, err := w.open(peer)
		if err != nil {
			return "", err
		}
		slot.s, opened = s, true
	}
	rows, err := slot.s.Query(q, timeout)
	if err != nil {
		slot.s.Close()
		slot.s = nil
		slot.away = opened && errors.Is(err, errSessionEnded)
	}
	return rows, err
}

// dialBeside opens a session for peer without a lookup waiting for it, one
// dial at a time; the caller holds slot.mu. A session that answers is the
// peer's from then on.
func (w *walPeers) dialBeside(slot *peerSlot, peer string) {
	if slot.dialing {
		return
	}
	slot.dialing = true
	go func() {
		s, err := w.open(peer)
		if err == nil {
			if _, err = s.Query("SELECT 1", walPeersLookupTimeout); err != nil {
				s.Close()
			}
		}
		slot.mu.Lock()
		defer slot.mu.Unlock()
		slot.dialing = false
		if err != nil {
			return
		}
		if slot.dropped || slot.s != nil {
			s.Close()
			return
		}
		slot.s, slot.away = s, false
	}()
}

// lookup asks every listed peer for path at once over their sessions.
func (w *walPeers) lookup(peers []string, path string) ([]byte, string, []string) {
	slots := w.keep(peers)
	return restoreFromPeers(peers, func(peer string) ([]byte, error) {
		rows, err := w.query(slots[peer], peer, peerWALQuery(path), walPeersLookupTimeout)
		if err != nil {
			return nil, err
		}
		return decodePeerWAL(rows)
	})
}

// decodePeerWAL reads peerWALQuery's answer: no row when the peer does not
// hold the file.
func decodePeerWAL(rows string) ([]byte, error) {
	text := strings.Join(strings.Fields(rows), "")
	if text == "" {
		return nil, nil
	}
	return base64.StdEncoding.DecodeString(text)
}

// walPeersReply is the server's answer to one lookup.
type walPeersReply struct {
	Peer    string   `json:"peer,omitempty"`
	Data    []byte   `json:"data,omitempty"`
	Answers []string `json:"answers,omitempty"`
}

// serveWALPeers answers lookups on l: one line "<system> <file name>" per
// connection, one JSON line back.
func serveWALPeers(l net.Listener, w *walPeers, peers func() []string) error {
	for {
		conn, err := l.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}
		go func() {
			defer conn.Close()
			line, err := bufio.NewReader(conn).ReadString('\n')
			if err != nil {
				return
			}
			system, name, ok := strings.Cut(strings.TrimSpace(line), " ")
			if !ok || !walFileName.MatchString(name) || strings.ContainsAny(system, "/.") || system == "" {
				return
			}
			start := time.Now()
			data, peer, answers := w.lookup(peers(), filepath.Join(walArchiveDir, system, name))
			if data != nil {
				pkglog.Infof("wal-peers: %s from %s in %d ms", name, peer, time.Since(start).Milliseconds())
			} else {
				pkglog.Infof("wal-peers: %s held by no peer (%s) in %d ms", name, strings.Join(answers, "; "), time.Since(start).Milliseconds())
			}
			_ = json.NewEncoder(conn).Encode(walPeersReply{Peer: peer, Data: data, Answers: answers})
		}()
	}
}

// askWALPeers asks the wal-peers server at socket for name; ok is false when
// the server did not answer, and the caller asks the peers itself.
func askWALPeers(socket, system, name string, timeout time.Duration) (data []byte, peer string, answers []string, ok bool) {
	conn, err := net.DialTimeout("unix", socket, time.Second)
	if err != nil {
		return nil, "", nil, false
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(timeout))
	if _, err := fmt.Fprintf(conn, "%s %s\n", system, name); err != nil {
		return nil, "", nil, false
	}
	var r walPeersReply
	if err := json.NewDecoder(conn).Decode(&r); err != nil {
		return nil, "", nil, false
	}
	return r.Data, r.Peer, r.Answers, true
}

// RunWALPeers serves wal-restore's peer lookups over sessions kept open.
func RunWALPeers() {
	if _, err := member.Load(); err != nil {
		pkglog.Fatalf("wal-peers: cannot load %s: %v", config.ClusterEnvFile, err)
	}
	l, err := proc.ListenOwnerOnly(paths.WALPeersSocket, "postgres")
	if err != nil {
		pkglog.Fatalf("wal-peers: %v", err)
	}
	// The superuser's password can change while this runs: each new session and
	// each lookup's peer list read the cluster environment afresh.
	current := func() *config.Config {
		c, err := member.Load()
		if err != nil {
			pkglog.Warnf("wal-peers: cannot load %s: %v", config.ClusterEnvFile, err)
		}
		return c
	}
	w := newWALPeers(func(peer string) (peerSession, error) {
		c := current()
		return startPsqlSession("psql", member.PeerConnString(c, peer), member.PeerSQLEnv(c))
	})
	pkglog.Infof("wal-peers: listening on %s", paths.WALPeersSocket)
	if err := serveWALPeers(l, w, func() []string { return restorePeers(current()) }); err != nil {
		pkglog.Fatalf("wal-peers: %v", err)
	}
}
