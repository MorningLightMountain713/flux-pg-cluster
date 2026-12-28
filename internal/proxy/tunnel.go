package proxy

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/files"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
)

// A client that starts TLS itself is carried between members in a tunnel: its
// member's proxy opens TLS to the primary's proxy, each showing a certificate
// of the cluster's CA, and sends the client's bytes through it as they are. So
// the primary knows a member by its certificate, never by an address that other
// apps on its node share, and the client's own TLS stays end to end: its
// certificate and SCRAM's channel binding are the client's and PostgreSQL's.

// tunnelRequestCode asks a proxy for a tunnel, in the place and the form of
// PostgreSQL's SSLRequest. No PostgreSQL client sends it.
const tunnelRequestCode = 0x464C5558 // "FLUX"

var errNoTunnel = errors.New("the primary's proxy opens no tunnel")

// tunnelCertFile and tunnelKeyFile are what the primary's proxy shows.
var (
	tunnelCertFile = paths.ClusterCerts + "/postgres/server.crt"
	tunnelKeyFile  = paths.ClusterCerts + "/postgres/server.key"
)

// asksForTunnel reports whether the first message in reader is a request for a
// tunnel. The message is left in reader.
func asksForTunnel(reader *bufio.Reader) bool {
	head, err := reader.Peek(8)
	return err == nil && binary.BigEndian.Uint32(head) == 8 && binary.BigEndian.Uint32(head[4:]) == tunnelRequestCode
}

// openTunnel connects to the proxy at addr and opens a tunnel. errNoTunnel says
// that it answered as one of an earlier image does.
func openTunnel(addr string) (net.Conn, error) {
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return nil, err
	}
	secured, err := startTLSBy(conn, tunnelRequestCode, peerCAFile, proxyCertFile, proxyKeyFile)
	if err != nil {
		_ = conn.Close()
		if errors.Is(err, errNotOffered) || errors.Is(err, io.EOF) {
			return nil, errNoTunnel
		}
		return nil, err
	}
	return secured, nil
}

// bufferedConn reads what was read ahead from the connection first.
type bufferedConn struct {
	net.Conn
	reader *bufio.Reader
}

func (c bufferedConn) Read(p []byte) (int, error) { return c.reader.Read(p) }

// serveTunnel answers a request for a tunnel and joins it to this member's own
// PostgreSQL. Whoever asks has to show a certificate of a CA in peerCAFile.
func serveTunnel(client net.Conn, reader *bufio.Reader, cfg *config.Config, tunnels *tunnelCount) error {
	pem, err := os.ReadFile(peerCAFile)
	if err != nil {
		return err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		return fmt.Errorf("no certificate in %s", peerCAFile)
	}
	shown, err := tls.LoadX509KeyPair(tunnelCertFile, tunnelKeyFile)
	if err != nil {
		return err
	}
	if _, err := reader.Discard(8); err != nil {
		return err
	}
	_ = client.SetDeadline(time.Now().Add(upstreamTLSWait))
	if _, err := client.Write([]byte{'S'}); err != nil {
		return err
	}
	secured := tls.Server(bufferedConn{client, reader}, &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{shown},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    roots,
	})
	if err := secured.Handshake(); err != nil {
		return err
	}
	_ = client.SetDeadline(time.Time{})
	database, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(cfg.PostgresPort)), 5*time.Second)
	if err != nil {
		return err
	}
	defer database.Close()
	defer tunnels.opened(client.RemoteAddr())()
	relay(secured, secured, database)
	return nil
}

// relay copies between a client and upstream until either ends.
func relay(client io.Writer, fromClient io.Reader, upstream net.Conn) {
	done := make(chan struct{}, 2)
	go func() { _, _ = io.Copy(upstream, fromClient); done <- struct{}{} }()
	go func() { _, _ = io.Copy(client, upstream); done <- struct{}{} }()
	<-done
}

// tunnelCount keeps how many tunnels this member serves for each address they
// come from. PostgreSQL sees every tunnelled client at loopback; the placement
// of the primary has to know which member it is at.
type tunnelCount struct {
	mu   sync.Mutex
	open map[string]int
}

// opened counts a tunnel from addr; the function it returns ends it.
func (c *tunnelCount) opened(addr net.Addr) func() {
	from, err := netip.ParseAddrPort(addr.String())
	if err != nil {
		return func() {}
	}
	key := from.Addr().Unmap().String()
	c.add(key, 1)
	return func() { c.add(key, -1) }
}

func (c *tunnelCount) add(key string, n int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.open == nil {
		c.open = map[string]int{}
	}
	if c.open[key] += n; c.open[key] <= 0 {
		delete(c.open, key)
	}
}

func (c *tunnelCount) encoded() []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	b, _ := json.Marshal(c.open)
	return b
}

// tunnelCountWrite is how old the written count may be.
const tunnelCountWrite = 5 * time.Second

// keepWritten writes the count to path when it changed, until ctx ends. The
// first write replaces what an earlier run of the proxy left.
func (c *tunnelCount) keepWritten(ctx context.Context, path string) {
	written := ""
	tick := time.NewTicker(tunnelCountWrite)
	defer tick.Stop()
	for {
		if now := c.encoded(); string(now) != written {
			if err := files.WriteAtomic(path, now); err != nil {
				pkglog.Warnf("proxy: write the count of tunnels: %v", err)
			} else {
				written = string(now)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}
