package proxy

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
)

// testCA issues certificates; its own is written to a file.
type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	file string
}

func newTestCA(t *testing.T) testCA {
	t.Helper()
	key, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "ca"}, IsCA: true,
		BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign, NotAfter: time.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, _ := x509.ParseCertificate(der)
	file := filepath.Join(t.TempDir(), "ca.crt")
	if err := os.WriteFile(file, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	return testCA{cert, key, file}
}

func (ca testCA) server(t *testing.T) *tls.Config {
	t.Helper()
	key, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	der, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{SerialNumber: big.NewInt(2),
		Subject: pkix.Name{CommonName: "postgres"}, NotAfter: time.Now().Add(time.Hour)}, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	return &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
		ClientAuth: tls.RequestClientCert}
}

// files writes a certificate of ca and its key, as a member has them.
func (ca testCA) files(t *testing.T) (certFile, keyFile string) {
	t.Helper()
	c := ca.server(t).Certificates[0]
	key, err := x509.MarshalPKCS8PrivateKey(c.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	certFile, keyFile = filepath.Join(t.TempDir(), "client.crt"), filepath.Join(t.TempDir(), "client.key")
	for file, block := range map[string]*pem.Block{certFile: {Type: "CERTIFICATE", Bytes: c.Certificate[0]}, keyFile: {Type: "PRIVATE KEY", Bytes: key}} {
		if err := os.WriteFile(file, pem.EncodeToMemory(block), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return certFile, keyFile
}

func saslOffer(names ...string) []byte {
	body := binary.BigEndian.AppendUint32(nil, 10)
	for _, n := range names {
		body = append(append(body, n...), 0)
	}
	body = append(body, 0)
	return append(binary.BigEndian.AppendUint32([]byte{'R'}, uint32(len(body)+4)), body...)
}

// primary is a PostgreSQL as far as the proxy talks to one: it offers TLS if it
// has a certificate, reads the client's first message, offers SCRAM as a server
// does on that connection, and echoes what follows.
type primary struct {
	addr string
	// first gets the first message, preceded by 'T' if it came over TLS and by
	// 'C' if the client showed a certificate there.
	first chan []byte
}

func startPrimary(t *testing.T, cert *tls.Config) primary {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	p := primary{l.Addr().String(), make(chan []byte, 8)}
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go p.serve(conn, cert)
		}
	}()
	return p
}

// login is the first message the primary got.
func (p primary) login(t *testing.T) []byte {
	t.Helper()
	select {
	case got := <-p.first:
		return got
	case <-time.After(5 * time.Second):
		t.Fatal("no login reached the primary")
		return nil
	}
}

func readPacket(r io.Reader) ([]byte, error) {
	head := make([]byte, 4)
	if _, err := io.ReadFull(r, head); err != nil {
		return nil, err
	}
	body := make([]byte, binary.BigEndian.Uint32(head)-4)
	_, err := io.ReadFull(r, body)
	return append(head, body...), err
}

func (p primary) serve(conn net.Conn, cert *tls.Config) {
	defer conn.Close()
	msg, err := readPacket(conn)
	if err != nil {
		return
	}
	over, offer := byte('-'), saslOffer("SCRAM-SHA-256")
	if binary.BigEndian.Uint32(msg[4:]) == pgSSLRequestCode {
		if cert == nil {
			_, _ = conn.Write([]byte{'N'})
			if msg, err = readPacket(conn); err != nil {
				return
			}
		} else {
			_, _ = conn.Write([]byte{'S'})
			conn = tls.Server(conn, cert)
			if msg, err = readPacket(conn); err != nil {
				return
			}
			over = 'T'
			if len(conn.(*tls.Conn).ConnectionState().PeerCertificates) > 0 {
				over = 'C'
			}
			offer = saslOffer("SCRAM-SHA-256-PLUS", "SCRAM-SHA-256")
		}
	}
	p.first <- append([]byte{over}, msg...)
	_, _ = conn.Write(offer)
	_, _ = io.Copy(conn, conn)
}

// throughProxy connects a client to a proxy whose primary is on another node.
func throughProxy(t *testing.T, p primary, ssl bool, ca testCA) net.Conn {
	t.Helper()
	oldCA, oldCert, oldKey := peerCAFile, proxyCertFile, proxyKeyFile
	peerCAFile = ca.file
	proxyCertFile, proxyKeyFile = ca.files(t)
	client, proxySide := net.Pipe()
	done := make(chan struct{})
	sessions := &proxySessions{connections: map[net.Conn]string{}, target: p.addr}
	go func() {
		handleProxyConn(proxySide, p.addr, &config.Config{TLSEnabled: ssl, ProxyEnabled: true}, 0, newProxyAccess(), &tunnelCount{}, sessions)
		close(done)
	}()
	t.Cleanup(func() { _ = client.Close(); <-done; peerCAFile, proxyCertFile, proxyKeyFile = oldCA, oldCert, oldKey })
	_ = client.SetDeadline(time.Now().Add(10 * time.Second))
	return client
}

var startupMessage = pgPacket(196608, []byte("user\x00app\x00\x00"))

func TestTheProxyEncryptsWhatTheClientDidNot(t *testing.T) {
	ca := newTestCA(t)
	p := startPrimary(t, ca.server(t))
	client := throughProxy(t, p, true, ca)
	if _, err := client.Write(startupMessage); err != nil {
		t.Fatal(err)
	}
	if got := p.login(t); got[0] != 'C' || !bytes.Equal(got[1:], startupMessage) {
		t.Fatalf("the primary got %q", got)
	}
	want := saslOffer("SCRAM-SHA-256")
	got := make([]byte, len(want))
	if _, err := io.ReadFull(client, got); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("a client without TLS is offered %q (%v), want %q", got, err, want)
	}
	if _, err := client.Write([]byte("ping")); err != nil {
		t.Fatal(err)
	}
	if echo := make([]byte, 4); true {
		if _, err := io.ReadFull(client, echo); err != nil || string(echo) != "ping" {
			t.Fatalf("after the login: %q %v", echo, err)
		}
	}
}

func TestAClientThatAsksForGSSFirstIsEncryptedToo(t *testing.T) {
	ca := newTestCA(t)
	p := startPrimary(t, ca.server(t))
	client := throughProxy(t, p, true, ca)
	if _, err := client.Write(pgPacket(pgGSSENCRequestCode, nil)); err != nil {
		t.Fatal(err)
	}
	if answer := make([]byte, 1); true {
		if _, err := io.ReadFull(client, answer); err != nil || answer[0] != 'N' {
			t.Fatalf("GSS encryption: %q %v", answer, err)
		}
	}
	if _, err := client.Write(startupMessage); err != nil {
		t.Fatal(err)
	}
	if got := p.login(t); got[0] != 'C' {
		t.Fatal("the login crossed without TLS")
	}
}

func TestAClientsOwnTLSGoesThroughUntouched(t *testing.T) {
	ca := newTestCA(t)
	p := startPrimary(t, ca.server(t))
	client := throughProxy(t, p, true, ca)
	if _, err := client.Write(pgPacket(pgSSLRequestCode, nil)); err != nil {
		t.Fatal(err)
	}
	answer := make([]byte, 1)
	if _, err := io.ReadFull(client, answer); err != nil || answer[0] != 'S' {
		t.Fatalf("%q %v", answer, err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(ca.cert)
	secured := tls.Client(client, &tls.Config{RootCAs: roots, InsecureSkipVerify: true})
	if _, err := secured.Write(startupMessage); err != nil {
		t.Fatal(err)
	}
	p.login(t)
	want := saslOffer("SCRAM-SHA-256-PLUS", "SCRAM-SHA-256")
	got := make([]byte, len(want))
	if _, err := io.ReadFull(secured, got); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("a client with TLS is offered %q (%v), want %q", got, err, want)
	}
}

func TestTheProxySendsNothingToAPrimaryItCannotTrust(t *testing.T) {
	ca, other := newTestCA(t), newTestCA(t)
	for name, cert := range map[string]*tls.Config{"without TLS": nil, "with another CA's certificate": other.server(t)} {
		p := startPrimary(t, cert)
		client := throughProxy(t, p, true, ca)
		go func() { _, _ = client.Write(startupMessage) }()
		answer, _ := io.ReadAll(client)
		if !strings.Contains(string(answer), "57P03") {
			t.Errorf("%s: the client was told %q", name, answer)
		}
		select {
		case got := <-p.first:
			t.Errorf("%s: the primary got %q", name, got)
		default:
		}
	}
}

func TestWithoutTLSInTheClusterTheProxyPassesClientsOn(t *testing.T) {
	p := startPrimary(t, nil)
	client := throughProxy(t, p, false, newTestCA(t))
	if _, err := client.Write(startupMessage); err != nil {
		t.Fatal(err)
	}
	if got := p.login(t); got[0] != '-' {
		t.Fatalf("the primary got %q", got)
	}
}

func TestOnlyChannelBindingIsDroppedFromAnOffer(t *testing.T) {
	for in, want := range map[string]string{
		string(saslOffer("SCRAM-SHA-256-PLUS", "SCRAM-SHA-256")[5:]): string(saslOffer("SCRAM-SHA-256")[5:]),
		string(saslOffer("SCRAM-SHA-256", "OAUTHBEARER")[5:]):        string(saslOffer("SCRAM-SHA-256", "OAUTHBEARER")[5:]),
		"\x00\x00\x00\x05salt": "\x00\x00\x00\x05salt",
		"\x00\x00\x00\x00":     "\x00\x00\x00\x00",
	} {
		if got := string(withoutScramPlus([]byte(in))); got != want {
			t.Errorf("%q became %q, want %q", in, got, want)
		}
	}
}
