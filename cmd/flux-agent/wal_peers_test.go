package main

import (
	"encoding/base64"
	"errors"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeSession answers each query with the rows its peer was given.
type fakeSession struct {
	peer   string
	rows   func(peer, q string) (string, error)
	closed bool
	mu     *sync.Mutex
	log    *[]string
}

func (f *fakeSession) Query(q string, _ time.Duration) (string, error) {
	f.mu.Lock()
	*f.log = append(*f.log, "query "+f.peer)
	f.mu.Unlock()
	return f.rows(f.peer, q)
}

func (f *fakeSession) Close() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = true
	*f.log = append(*f.log, "close "+f.peer)
}

type fakePeers struct {
	mu       sync.Mutex
	log      []string
	opened   map[string]int
	sessions []*fakeSession
	rows     func(peer, q string) (string, error)
}

func (fp *fakePeers) open(peer string) (peerSession, error) {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	fp.opened[peer]++
	fp.log = append(fp.log, "open "+peer)
	s := &fakeSession{peer: peer, rows: fp.rows, mu: &fp.mu, log: &fp.log}
	fp.sessions = append(fp.sessions, s)
	return s, nil
}

func newFakePeers(rows func(peer, q string) (string, error)) *fakePeers {
	return &fakePeers{opened: map[string]int{}, rows: rows}
}

func TestWALPeersKeepsOneSessionPerPeerAcrossLookups(t *testing.T) {
	fp := newFakePeers(func(string, string) (string, error) { return "", nil })
	w := newWALPeers(fp.open)
	for i := 0; i < 3; i++ {
		if data, _, _ := w.lookup([]string{"10.0.0.2", "10.0.0.3"}, "/archive/000000010000000000000001"); data != nil {
			t.Fatalf("lookup %d restored %q, want a miss", i, data)
		}
	}
	if want := map[string]int{"10.0.0.2": 1, "10.0.0.3": 1}; !reflect.DeepEqual(fp.opened, want) {
		t.Fatalf("sessions opened %v, want one per peer for three lookups", fp.opened)
	}
}

func TestWALPeersReopensASessionThatFailed(t *testing.T) {
	fail := true
	fp := newFakePeers(func(string, string) (string, error) {
		if fail {
			return "", errors.New("psql ended: EOF")
		}
		return base64.StdEncoding.EncodeToString([]byte("segment")), nil
	})
	w := newWALPeers(fp.open)
	_, _, answers := w.lookup([]string{"10.0.0.2"}, "/a/x")
	if !reflect.DeepEqual(answers, []string{"10.0.0.2: psql ended: EOF"}) {
		t.Fatalf("answers %q", answers)
	}
	if !fp.sessions[0].closed {
		t.Fatal("a session whose query failed was kept")
	}
	fail = false
	if data, peer, _ := w.lookup([]string{"10.0.0.2"}, "/a/x"); string(data) != "segment" || peer != "10.0.0.2" {
		t.Fatalf("after reopening: %q from %q", data, peer)
	}
	if fp.opened["10.0.0.2"] != 2 {
		t.Fatalf("opened %d sessions, want a second after the failure", fp.opened["10.0.0.2"])
	}
}

func TestWALPeersClosesTheSessionOfAPeerNoLongerListed(t *testing.T) {
	fp := newFakePeers(func(string, string) (string, error) { return "", nil })
	w := newWALPeers(fp.open)
	w.lookup([]string{"10.0.0.2", "10.0.0.3"}, "/a/x")
	w.lookup([]string{"10.0.0.3"}, "/a/x")
	deadline := time.Now().Add(2 * time.Second)
	for {
		fp.mu.Lock()
		closed := fp.sessions[0].peer == "10.0.0.2" && fp.sessions[0].closed || fp.sessions[1].peer == "10.0.0.2" && fp.sessions[1].closed
		fp.mu.Unlock()
		if closed {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the session of a peer no longer listed stayed open")
		}
		time.Sleep(10 * time.Millisecond)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if _, ok := w.sessions["10.0.0.2"]; ok {
		t.Fatal("a peer no longer listed keeps its slot")
	}
}

func shortSocket(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "walp")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	return filepath.Join(dir, "s")
}

func TestWALRestoreAsksTheServerAndGetsTheFile(t *testing.T) {
	var asked []string
	var mu sync.Mutex
	fp := newFakePeers(func(peer, q string) (string, error) {
		if peer == "10.0.0.3" && strings.Contains(q, "000000010000000000000003") {
			return base64.StdEncoding.EncodeToString([]byte("segment")), nil
		}
		return "", nil
	})
	w := newWALPeers(func(peer string) (peerSession, error) { return fp.open(peer) })
	sock := shortSocket(t)
	l, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	go serveWALPeers(l, w, func() []string {
		mu.Lock()
		asked = append(asked, "peers")
		mu.Unlock()
		return []string{"10.0.0.2", "10.0.0.3"}
	})
	data, peer, _, ok := askWALPeers(sock, "7400000000000000001", "000000010000000000000003", 5*time.Second)
	if !ok || string(data) != "segment" || peer != "10.0.0.3" {
		t.Fatalf("got %q from %q, served %v", data, peer, ok)
	}
	data, _, answers, ok := askWALPeers(sock, "7400000000000000001", "00000002.history", 5*time.Second)
	if !ok || data != nil || len(answers) != 2 {
		t.Fatalf("a miss: %q, answers %q, served %v", data, answers, ok)
	}
	// Peers are read from Patroni for every lookup.
	if len(asked) != 2 {
		t.Fatalf("the peer list was read %d times for two lookups", len(asked))
	}
}

func TestWALPeersRefusesANameOutsideTheArchive(t *testing.T) {
	fp := newFakePeers(func(string, string) (string, error) { return "", nil })
	sock := shortSocket(t)
	l, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	go serveWALPeers(l, newWALPeers(fp.open), func() []string { return []string{"10.0.0.2"} })
	for _, req := range [][2]string{{"../etc", "000000010000000000000003"}, {"74", "../../passwd"}, {"", "00000002.history"}} {
		if _, _, _, ok := askWALPeers(sock, req[0], req[1], 2*time.Second); ok {
			t.Errorf("request %q was served", req)
		}
	}
	if len(fp.log) != 0 {
		t.Fatalf("a peer was asked for a refused name: %v", fp.log)
	}
}

func TestWALRestoreFallsBackWhenNoServerAnswers(t *testing.T) {
	if _, _, _, ok := askWALPeers(filepath.Join(t.TempDir(), "none"), "74", "000000010000000000000003", time.Second); ok {
		t.Fatal("a socket nobody listens on was taken as an answer")
	}
}

// TestPsqlSessionAgainstPostgreSQL runs the session on a real psql and
// PostgreSQL: WALPEERS_TEST_CONN is a libpq connection string (unset: skipped).
func TestPsqlSessionAgainstPostgreSQL(t *testing.T) {
	conn := os.Getenv("WALPEERS_TEST_CONN")
	if conn == "" {
		t.Skip("WALPEERS_TEST_CONN not set")
	}
	s, err := startPsqlSession("psql", conn, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	rows, err := s.Query("SELECT 'a' UNION ALL SELECT 'b'", 10*time.Second)
	if err != nil || rows != "a\nb" {
		t.Fatalf("rows %q, %v; want a and b", rows, err)
	}
	rows, err = s.Query("SELECT 1 WHERE false", 10*time.Second)
	if err != nil || rows != "" {
		t.Fatalf("no row: %q, %v", rows, err)
	}
	if _, err = s.Query("SELECT * FROM no_such_table", 10*time.Second); err == nil || !strings.Contains(err.Error(), "no_such_table") {
		t.Fatalf("an error was read as %v", err)
	}
	// The session goes on after an error, on the same connection.
	pid1, err := s.Query("SELECT pg_backend_pid()", 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	pid2, err := s.Query("SELECT pg_backend_pid()", 10*time.Second)
	if err != nil || pid1 != pid2 {
		t.Fatalf("backend %q then %q, %v: want one connection", pid1, pid2, err)
	}
	rows, err = s.Query(peerWALQuery("/nonexistent/000000010000000000000001"), 10*time.Second)
	if err != nil || rows != "" {
		t.Fatalf("a file nobody holds: %q, %v", rows, err)
	}
	// A server that went away ends the session with an error, not a miss.
	if _, err := s.Query("SELECT pg_terminate_backend(pg_backend_pid())", 10*time.Second); err == nil {
		rows, err = s.Query("SELECT 1", 10*time.Second)
		if err == nil {
			t.Fatalf("a query on a terminated connection answered %q", rows)
		}
	}
}
