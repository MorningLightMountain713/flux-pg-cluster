package proxy

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/access"
	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
)

// twoMembers is a client's member and the primary's, each with a proxy.
type twoMembers struct {
	t       *testing.T
	ca      testCA
	primary primary
	tunnels *tunnelCount
	cfg     *config.Config
}

func portOf(t *testing.T, addr string) int {
	t.Helper()
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatal(err)
	}
	n, _ := strconv.Atoi(port)
	return n
}

func strictAccess(t *testing.T) *proxyAccess {
	a := newProxyAccess()
	a.dataDir = t.TempDir
	a.load = func() (*config.Config, error) {
		return &config.Config{TLSEnabled: true, ClientAccess: access.AccessMembers}, nil
	}
	return a
}

// newTwoMembers starts the primary and its proxy. served answers a connection
// to the primary's proxy; nil is the proxy of this image.
func newTwoMembers(t *testing.T, served func(net.Conn)) twoMembers {
	t.Helper()
	ca := newTestCA(t)
	oldCA, oldCert, oldKey, oldShown, oldShownKey := peerCAFile, proxyCertFile, proxyKeyFile, tunnelCertFile, tunnelKeyFile
	peerCAFile = ca.file
	proxyCertFile, proxyKeyFile = ca.files(t)
	tunnelCertFile, tunnelKeyFile = ca.files(t)
	m := twoMembers{t: t, ca: ca, primary: startPrimary(t, ca.server(t)), tunnels: &tunnelCount{}}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = l.Close()
		peerCAFile, proxyCertFile, proxyKeyFile, tunnelCertFile, tunnelKeyFile = oldCA, oldCert, oldKey, oldShown, oldShownKey
	})
	postgres := portOf(t, m.primary.addr)
	if served == nil {
		there := &config.Config{TLSEnabled: true, PostgresPort: postgres} // PROXY_ENABLED=false refuses clients, not tunnels
		held := strictAccess(t)
		served = func(c net.Conn) { handleProxyConn(c, "", there, 0, held, m.tunnels) }
	}
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go served(c)
		}
	}()
	m.cfg = &config.Config{TLSEnabled: true, ProxyEnabled: true, HostProxyPort: portOf(t, l.Addr().String()), HostPostgresPort: postgres}
	return m
}

// client connects through its own member's proxy, whose primary is elsewhere.
func (m twoMembers) client() net.Conn {
	client, proxySide := net.Pipe()
	held := strictAccess(m.t)
	beside := addressedConn{proxySide, net.TCPAddrFromAddrPort(netip.MustParseAddrPort("127.0.0.1:40000"))}
	go handleProxyConn(beside, "localhost", m.cfg, m.cfg.HostPostgresPort, held, &tunnelCount{})
	m.t.Cleanup(func() { _ = client.Close() })
	_ = client.SetDeadline(time.Now().Add(10 * time.Second))
	return client
}

// startsTLS sends PostgreSQL's request for TLS and goes on with it.
func (m twoMembers) startsTLS(client net.Conn, shows ...tls.Certificate) *tls.Conn {
	m.t.Helper()
	if _, err := client.Write(pgPacket(pgSSLRequestCode, nil)); err != nil {
		m.t.Fatal(err)
	}
	answer := make([]byte, 1)
	if _, err := io.ReadFull(client, answer); err != nil || answer[0] != 'S' {
		m.t.Fatalf("%q %v", answer, err)
	}
	return tls.Client(client, &tls.Config{InsecureSkipVerify: true, Certificates: shows})
}

func TestAClientsOwnTLSGoesToThePrimaryInATunnelEndToEnd(t *testing.T) {
	m := newTwoMembers(t, nil)
	secured := m.startsTLS(m.client(), m.ca.server(t).Certificates[0])
	if _, err := secured.Write(startupMessage); err != nil {
		t.Fatal(err)
	}
	if got := m.primary.login(t); got[0] != 'C' {
		t.Fatalf("the client's own certificate did not reach PostgreSQL: %q", got[0])
	}
	want := saslOffer("SCRAM-SHA-256-PLUS", "SCRAM-SHA-256")
	got := make([]byte, len(want))
	if _, err := io.ReadFull(secured, got); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("offered %q (%v), want %q: channel binding is the client's and PostgreSQL's", got, err, want)
	}
	if got := string(m.tunnels.encoded()); got != `{"127.0.0.1":1}` {
		t.Fatalf("tunnels counted: %s", got)
	}
	_ = secured.Close()
	for deadline := time.Now().Add(5 * time.Second); string(m.tunnels.encoded()) != "{}"; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("a tunnel that ended is still counted: %s", m.tunnels.encoded())
		}
	}
}

func TestATunnelIsOpenedForACertificateOfTheClusterAlone(t *testing.T) {
	m := newTwoMembers(t, nil)
	stranger := newTestCA(t)
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(m.cfg.HostProxyPort))
	roots := x509.NewCertPool()
	roots.AddCert(m.ca.cert)
	for name, shows := range map[string][]tls.Certificate{"no certificate": nil, "another CA's": {stranger.server(t).Certificates[0]}} {
		conn, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		if _, err := conn.Write(pgPacket(tunnelRequestCode, nil)); err != nil {
			t.Fatal(err)
		}
		answer := make([]byte, 1)
		if _, err := io.ReadFull(conn, answer); err != nil || answer[0] != 'S' {
			t.Fatalf("%q %v", answer, err)
		}
		secured := tls.Client(conn, &tls.Config{InsecureSkipVerify: true, Certificates: shows})
		_, _ = secured.Write(startupMessage)
		if n, err := secured.Read(make([]byte, 1)); err == nil {
			t.Errorf("%s: %d bytes came back through a tunnel", name, n)
		}
		_ = conn.Close()
	}
	select {
	case got := <-m.primary.first:
		t.Fatalf("a stranger reached PostgreSQL: %q", got)
	default:
	}

	// A member goes no further with a proxy it cannot trust.
	tunnelCertFile, tunnelKeyFile = stranger.files(t)
	if conn, err := openTunnel(addr); err == nil || errors.Is(err, errNoTunnel) {
		t.Fatalf("a tunnel to another CA's proxy: %v %v", conn, err)
	}
}

func TestBeforeEveryProxyTakesTunnelsAClientGoesToPostgreSQLsPort(t *testing.T) {
	for name, served := range map[string]func(net.Conn){
		"answers as PostgreSQL would": func(c net.Conn) { _, _ = readPacket(c); _, _ = c.Write(pgFatal("0A000", "unsupported")); _ = c.Close() },
		"hangs up":                    func(c net.Conn) { _, _ = readPacket(c); _ = c.Close() },
	} {
		m := newTwoMembers(t, served)
		secured := m.startsTLS(m.client())
		if _, err := secured.Write(startupMessage); err != nil {
			t.Fatalf("a proxy that %s: %v", name, err)
		}
		if got := m.primary.login(t); got[0] != 'T' {
			t.Fatalf("a proxy that %s: PostgreSQL got %q", name, got[0])
		}
	}
}

func TestTheCountIsWrittenWhenItChanges(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tunnels.json")
	if err := os.WriteFile(path, []byte(`{"192.0.2.1":9}`), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	c := &tunnelCount{}
	c.keepWritten(ctx, path)
	if b, _ := os.ReadFile(path); string(b) != "{}" && string(b) != "null" {
		t.Fatalf("what an earlier run left stays: %s", b)
	}
	c.opened(&net.TCPAddr{IP: net.ParseIP("192.0.2.7"), Port: 1})
	c.keepWritten(ctx, path)
	if b, _ := os.ReadFile(path); string(b) != `{"192.0.2.7":1}` {
		t.Fatalf("%s", b)
	}
}
