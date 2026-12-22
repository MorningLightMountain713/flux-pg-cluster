package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os/signal"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
)

// runProxy starts a TCP proxy listener that forwards every connection to the
// IP of the current Patroni primary, which proxyWatch keeps current from the
// members' Patroni REST APIs. When the primary changes, connections to the old
// one are closed.
func runProxy(args []string) {
	fs := flag.NewFlagSet("proxy", flag.ExitOnError)
	listenAddr := fs.String("listen", "", "listen address (default :PROXY_LISTEN_PORT)")
	targetPort := fs.Int("target-port", 0, "PostgreSQL port on primary (default HOST_POSTGRES_PORT)")
	_ = fs.Parse(args)

	cfg := config.FromEnv()
	if err := config.LoadClusterEnv(cfg); err != nil {
		pkglog.Warnf("proxy: could not load %s (will rely on env): %v", config.ClusterEnvFile, err)
	}

	if *listenAddr == "" {
		*listenAddr = fmt.Sprintf(":%d", cfg.ProxyListenPort)
	}
	if *targetPort == 0 {
		*targetPort = cfg.HostPostgresPort
	}

	pkglog.Section("FLUX-AGENT PROXY STARTING")
	pkglog.Infof("listen=%s target_port=%d patroni_port=%d ssl=%v",
		*listenAddr, *targetPort, cfg.HostPatroniAPIPort, cfg.SSLEnabled)

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	listener, err := net.Listen("tcp", *listenAddr)
	if err != nil {
		pkglog.Fatalf("proxy: listen %s: %v", *listenAddr, err)
	}
	pkglog.Infof("proxy: accepting connections on %s", *listenAddr)
	serveProxy(ctx, listener, cfg, *targetPort)
}

// serveProxy answers on the proxy's port until ctx ends. Members ask each other
// for their identity there, with the SQL proxy disabled too: what forms and
// recovers the cluster must not depend on how clients reach it.
func serveProxy(ctx context.Context, listener net.Listener, cfg *config.Config, targetPort int) {
	go func() {
		<-ctx.Done()
		_ = listener.Close()
	}()
	var primaryIP atomic.Value // written by the watch, read for each connection
	primaryIP.Store("")
	sessions := &proxySessions{connections: make(map[net.Conn]string)}
	access := newProxyAccess()
	if cfg.ProxyEnabled {
		go newProxyWatch(cfg, &primaryIP, sessions).run(ctx)
	}
	for {
		conn, err := listener.Accept()
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			pkglog.Warnf("proxy: accept: %v", err)
			continue
		}
		go handleProxyConn(conn, primaryIP.Load().(string), cfg, targetPort, access, sessions)
	}
}

// patroniProbeTarget returns the host and port to use when polling Patroni.
func patroniProbeTarget(cfg *config.Config, ip string) (host string, port int) {
	host = ip
	port = cfg.HostPatroniAPIPort
	if cfg.MyIP != "" && ip == cfg.MyIP {
		host = "127.0.0.1"
		port = cfg.PatroniAPIPort
	}
	return host, port
}

// candidateIPs derives the list of candidate node IPs from ETCD_HOSTS.
// Format: "IP:PORT,IP:PORT" — we split and strip ports.
func candidateIPs(cfg *config.Config) []string {
	hosts := cfg.EtcdHosts
	if hosts == "" {
		return nil
	}
	var ips []string
	for _, h := range splitCSV(hosts) {
		if i := indexByte(h, ':'); i > 0 {
			ips = append(ips, h[:i])
		} else if h != "" {
			ips = append(ips, h)
		}
	}
	return ips
}

func splitCSV(s string) []string {
	var out []string
	cur := ""
	for i := 0; i < len(s); i++ {
		if s[i] == ',' {
			if cur != "" {
				out = append(out, cur)
			}
			cur = ""
			continue
		}
		cur += string(s[i])
	}
	if cur != "" {
		out = append(out, cur)
	}
	return out
}

func indexByte(s string, b byte) int {
	for i := 0; i < len(s); i++ {
		if s[i] == b {
			return i
		}
	}
	return -1
}

// handleProxyConn dials the current primary and bidirectionally copies bytes.
// When the primary is this node, dial via localhost and the container Postgres
// port to avoid hairpin NAT failures on the public IP.
func handleProxyConn(client net.Conn, primaryIP string, cfg *config.Config, hostPostgresPort int, access *proxyAccess, registries ...*proxySessions) {
	defer client.Close()
	reader := bufio.NewReaderSize(client, pgMaxStartupLength)
	_ = client.SetReadDeadline(time.Now().Add(5 * time.Second))
	prefix, err := reader.Peek(4)
	_ = client.SetReadDeadline(time.Time{})
	if err == nil && string(prefix) == "GET " {
		req, readErr := http.ReadRequest(reader)
		if readErr != nil {
			return
		}
		defer req.Body.Close()
		writeCurrentIdentityResponse(&connResponseWriter{Conn: client}, cfg, req, config.LoadClusterEnv)
		return
	}
	if !cfg.ProxyEnabled {
		_ = refuseClient(client, reader, "the SQL proxy is disabled on this member (PROXY_ENABLED=false)")
		return
	}
	clientTLS := false
	if cfg.SSLEnabled {
		if clientTLS, err = clientStartsTLS(client, reader); err != nil {
			return
		}
	}
	if !access.admits(client.RemoteAddr(), clientTLS, time.Now()) {
		_ = refuseClient(client, reader, "this address may not log in (CLIENT_ACCESS=members)")
		return
	}
	if primaryIP == "" {
		pkglog.Warnf("proxy: rejecting connection from %s — no primary known", client.RemoteAddr())
		_ = refuseClient(client, reader, "no primary is reachable from this member; try another")
		return
	}
	if len(registries) > 0 {
		if !registries[0].add(client, primaryIP) {
			return
		}
		defer registries[0].remove(client)
	}
	dialHost := primaryIP
	dialPort := hostPostgresPort
	if cfg.MyIP != "" && primaryIP == cfg.MyIP {
		dialHost = "127.0.0.1"
		dialPort = cfg.PostgresPort
	}
	target := net.JoinHostPort(dialHost, strconv.Itoa(dialPort))
	if _, _, err := net.SplitHostPort(primaryIP); err == nil {
		target = primaryIP // the primary of the app this cluster moved to, on its own port
	}
	// What leaves this node is encrypted: by the client, or else by the proxy.
	encrypt := cfg.SSLEnabled && !clientTLS && dialHost != "127.0.0.1"
	upstream, err := net.DialTimeout("tcp", target, 5*time.Second)
	if err != nil {
		pkglog.Warnf("proxy: dial %s: %v", target, err)
		return
	}
	defer upstream.Close()
	if encrypt {
		secured, err := startUpstreamTLS(upstream, peerCAFile, proxyCertFile, proxyKeyFile)
		if err != nil {
			pkglog.Warnf("proxy: TLS to the primary at %s: %v", target, err)
			_ = refuseClient(client, reader, "this member has no encrypted connection to the primary; try another")
			return
		}
		upstream = secured
	}

	done := make(chan struct{}, 2)
	go func() { _, _ = io.Copy(upstream, reader); done <- struct{}{} }()
	go func() {
		if !encrypt || relayAuthenticationOffer(client, upstream) == nil {
			_, _ = io.Copy(client, upstream)
		}
		done <- struct{}{}
	}()
	<-done
}

var (
	// peerCAFile holds the CAs whose certificate a primary may show the proxy.
	peerCAFile = peerCABundle
	// proxyCertFile and proxyKeyFile are what the proxy shows a primary.
	proxyCertFile = clusterCertDir + "/postgres/client.crt"
	proxyKeyFile  = clusterCertDir + "/postgres/client.key"
)

// writeCurrentIdentityResponse reloads the configuration snapshot used for
// authentication and membership reporting. The daemon can update cluster_env
// without restarting the proxy, so serving the startup snapshot here can make
// otherwise matching peers reject each other's probe tokens or topology.
func writeCurrentIdentityResponse(w http.ResponseWriter, cfg *config.Config, r *http.Request,
	loadClusterEnv func(*config.Config) error) {
	current := *cfg
	if err := loadClusterEnv(&current); err != nil {
		pkglog.Warnf("proxy: could not refresh %s for identity probe: %v", config.ClusterEnvFile, err)
	}
	writeIdentityResponse(w, &current, r)
}

// connResponseWriter is the minimal http.ResponseWriter needed to serve the
// identity document on the existing TCP proxy listener.
type connResponseWriter struct {
	net.Conn
	header      http.Header
	wroteHeader bool
}

func (w *connResponseWriter) Header() http.Header {
	if w.header == nil {
		w.header = make(http.Header)
	}
	return w.header
}

func (w *connResponseWriter) WriteHeader(statusCode int) {
	if w.wroteHeader {
		return
	}
	w.wroteHeader = true
	_, _ = fmt.Fprintf(w.Conn, "HTTP/1.1 %d %s\r\n", statusCode, http.StatusText(statusCode))
	for key, values := range w.Header() {
		for _, value := range values {
			_, _ = fmt.Fprintf(w.Conn, "%s: %s\r\n", key, value)
		}
	}
	_, _ = io.WriteString(w.Conn, "Connection: close\r\n\r\n")
}

func (w *connResponseWriter) Write(p []byte) (int, error) {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}
	return w.Conn.Write(p)
}

// seesMajority reports whether answering members are a majority of members.
func seesMajority(answering, members int) bool {
	return members > 0 && answering*2 > members
}

// Multiple primaries (including a foreign identity) are a conflict, never a
// race to choose whichever HTTP request finished last.
func selectPinnedPrimary(expected string, primaries map[string]string) string {
	if expected == "" || len(primaries) != 1 {
		return ""
	}
	for ip, id := range primaries {
		if id == expected {
			return ip
		}
	}
	return ""
}

type proxySessions struct {
	mu          sync.Mutex
	target      string
	connections map[net.Conn]string
}

func (s *proxySessions) apply(target string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.target = target
	for conn, ip := range s.connections {
		if target == "" || ip != target {
			_ = conn.Close()
			delete(s.connections, conn)
		}
	}
}
func (s *proxySessions) add(conn net.Conn, ip string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if ip == "" || ip != s.target {
		return false
	}
	s.connections[conn] = ip
	return true
}
func (s *proxySessions) remove(conn net.Conn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.connections, conn)
}
