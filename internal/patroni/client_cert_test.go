package patroni

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"log"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func writeMemberCertificate(t *testing.T, dir string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "patroni-api"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, _ := x509.MarshalECPrivateKey(key)
	ClientCertFile, ClientKeyFile = filepath.Join(dir, "server.crt"), filepath.Join(dir, "server.key")
	_ = os.WriteFile(ClientCertFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600)
	_ = os.WriteFile(ClientKeyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600)
}

func TestClientPresentsTheMemberCertificateWhenAsked(t *testing.T) {
	saved := [2]string{ClientCertFile, ClientKeyFile}
	defer func() { ClientCertFile, ClientKeyFile = saved[0], saved[1] }()
	writeMemberCertificate(t, t.TempDir())

	var presented int
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		presented = len(r.TLS.PeerCertificates)
	}))
	srv.TLS = &tls.Config{ClientAuth: tls.RequireAnyClientCert}
	srv.StartTLS()
	defer srv.Close()

	c := New(true, 0)
	defer c.Close()
	resp, err := c.HTTP.Get(srv.URL)
	if err != nil {
		t.Fatalf("server requiring a client certificate refused the agent: %v", err)
	}
	resp.Body.Close()
	if presented != 1 {
		t.Fatalf("presented %d certificates", presented)
	}

	// Without a readable certificate the client still connects where none is required.
	ClientCertFile = filepath.Join(t.TempDir(), "missing.crt")
	open := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer open.Close()
	c2 := New(true, 0)
	defer c2.Close()
	if resp, err := c2.HTTP.Get(open.URL); err != nil {
		t.Fatalf("no certificate to present broke a plain TLS call: %v", err)
	} else {
		resp.Body.Close()
	}
}

// A server that verifies any certificate it is given against its own CA, as
// Patroni's REST API does under verify_client: optional.
func newOtherClusterServer(t *testing.T) *httptest.Server {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "other-cluster-ca"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	ca, _ := x509.ParseCertificate(caDER)
	pool := x509.NewCertPool()
	pool.AddCert(ca)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"state":"running","role":"primary"}`))
	}))
	srv.TLS = &tls.Config{ClientAuth: tls.VerifyClientCertIfGiven, ClientCAs: pool}
	srv.StartTLS()
	return srv
}

func TestForeignClientReadsAnotherClustersAPI(t *testing.T) {
	saved := [2]string{ClientCertFile, ClientKeyFile}
	defer func() { ClientCertFile, ClientKeyFile = saved[0], saved[1] }()
	writeMemberCertificate(t, t.TempDir())
	srv := newOtherClusterServer(t)
	srv.Config.ErrorLog = discardLogger()
	defer srv.Close()

	member := New(true, 0)
	defer member.Close()
	if resp, err := member.HTTP.Get(srv.URL); err == nil {
		resp.Body.Close()
		t.Fatal("another cluster's API accepted this cluster's member certificate")
	}

	foreign := NewForeign(true, 0)
	defer foreign.Close()
	resp, err := foreign.HTTP.Get(srv.URL)
	if err != nil {
		t.Fatalf("another cluster's API refused the foreign client: %v", err)
	}
	resp.Body.Close()
}

func discardLogger() *log.Logger { return log.New(io.Discard, "", 0) }
