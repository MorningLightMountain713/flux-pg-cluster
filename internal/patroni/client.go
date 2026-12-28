// Package patroni provides a thin client for the Patroni REST API used to
// determine cluster role (primary/replica) and member liveness.
package patroni

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
)

// The member certificate, issued by the cluster's CA, presented to Patroni's
// REST API: the write endpoints accept only a client holding one once the
// cluster enforces it.
var (
	ClientCertFile = paths.PatroniServerCrt
	ClientKeyFile  = paths.PatroniServerKey
)

type Client struct {
	HTTP   *http.Client
	Scheme string
	Port   int
}

func New(useSSL bool, port int) *Client { return newClient(useSSL, port, memberCertificate) }

// NewForeign is a client for another cluster's REST API, such as the cluster a
// move went to. It presents no client certificate: that API trusts only its
// own CA and refuses the handshake of a client presenting a certificate it
// cannot verify, and its read endpoints need none.
func NewForeign(useSSL bool, port int) *Client { return newClient(useSSL, port, nil) }

// NewPatient is a client whose connection setup may take the whole budget: over
// a long lossy link the usual limits cut off a member that would answer.
func NewPatient(useSSL bool, port int, budget time.Duration) *Client {
	c := New(useSSL, port)
	tr := c.HTTP.Transport.(*http.Transport)
	tr.DialContext = (&net.Dialer{Timeout: budget}).DialContext
	tr.TLSHandshakeTimeout, tr.ResponseHeaderTimeout = budget, budget
	c.HTTP.Timeout = budget
	return c
}

func newClient(useSSL bool, port int, clientCert func(*tls.CertificateRequestInfo) (*tls.Certificate, error)) *Client {
	tr := &http.Transport{
		// Patroni REST API uses self-signed certs from our internal CA; skipping
		// verify is acceptable for in-cluster polling because the proxy lives
		// on the same trusted host. Same approach as shell `curl -k`.
		TLSClientConfig: &tls.Config{InsecureSkipVerify: true, GetClientCertificate: clientCert},
		DialContext: (&net.Dialer{
			Timeout:   3 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		// A request deadline alone can leave a detached transport dial waiting
		// for TLS forever. Bound the handshake itself, including mixed rollouts
		// where an older Patroni server has exhausted its API workers.
		TLSHandshakeTimeout:   2 * time.Second,
		ResponseHeaderTimeout: 5 * time.Second,
		IdleConnTimeout:       15 * time.Second,
		MaxIdleConns:          8,
		MaxIdleConnsPerHost:   2,
		MaxConnsPerHost:       4,
	}
	scheme := "http"
	if useSSL {
		scheme = "https"
	}
	return &Client{
		HTTP:   &http.Client{Transport: tr, Timeout: 5 * time.Second},
		Scheme: scheme,
		Port:   port,
	}
}

// memberCertificate loads the member certificate when the server asks for
// one; an empty certificate (none presented) when it cannot be read.
func memberCertificate(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
	cert, err := tls.LoadX509KeyPair(ClientCertFile, ClientKeyFile)
	if err != nil {
		return &tls.Certificate{}, nil
	}
	return &cert, nil
}

// Close releases pooled connections and cancels abandoned transport dials.
// Call it when a short-lived probe client is no longer needed.
func (c *Client) Close() { c.HTTP.CloseIdleConnections() }

// Role represents the Patroni member role.
type Role string

const (
	RolePrimary Role = "primary"
	RoleReplica Role = "replica"
	RoleUnknown Role = "unknown"
)

// CheckRole returns the role of the node at the given IP using the
// /primary and /replica endpoints (HTTP 200 = match).
func (c *Client) CheckRole(ctx context.Context, ip string) (Role, error) {
	if c.isHealthy(ctx, ip, "/primary") {
		return RolePrimary, nil
	}
	if c.isHealthy(ctx, ip, "/replica") {
		return RoleReplica, nil
	}
	return RoleUnknown, nil
}

func (c *Client) isHealthy(ctx context.Context, ip, path string) bool {
	url := fmt.Sprintf("%s://%s:%d%s", c.Scheme, ip, c.Port, path)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return false
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

// IsAlive checks if the Patroni REST API responds with any status on /health.
func (c *Client) IsAlive(ctx context.Context, ip string) bool {
	url := fmt.Sprintf("%s://%s:%d/health", c.Scheme, ip, c.Port)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return false
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	// Patroni returns 200 for primary, 503 for unhealthy/role-mismatch
	return resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusServiceUnavailable
}

// ClusterInfo is the subset of /cluster response we use.
type ClusterInfo struct {
	Members []ClusterMember `json:"members"`
}

type ClusterMember struct {
	Name  string `json:"name"`
	Role  string `json:"role"`
	Host  string `json:"host"`
	Port  int    `json:"port"`
	State string `json:"state"`
}

// NodeInfo is the response from the Patroni /patroni endpoint.
type NodeInfo struct {
	Role                     string `json:"role"`
	State                    string `json:"state"`
	Timeline                 int    `json:"timeline"`
	DatabaseSystemIdentifier string `json:"database_system_identifier"`
	ServerVersion            int    `json:"server_version"` // 180001 for 18.1; 0 when PostgreSQL does not run
	Pause                    bool   `json:"pause"`          // the cluster is in maintenance mode
	// ReplicationState is a replica's WAL receiver state ("streaming" while
	// it streams from the leader); empty when it has none.
	ReplicationState string `json:"replication_state"`
	// Xlog holds WAL positions: Location on a primary, ReceivedLocation and
	// ReplayedLocation on a replica; absent when PostgreSQL does not run.
	Xlog struct {
		Location         *uint64 `json:"location"`
		ReceivedLocation *uint64 `json:"received_location"`
		ReplayedLocation *uint64 `json:"replayed_location"`
	} `json:"xlog"`
}

// WALPosition is how far the member's PostgreSQL has come: what a primary
// has written, or the further of what a replica has received and replayed.
// ok is false when PostgreSQL does not run.
func (n *NodeInfo) WALPosition() (lsn uint64, ok bool) {
	for _, at := range []*uint64{n.Xlog.Location, n.Xlog.ReceivedLocation, n.Xlog.ReplayedLocation} {
		if at != nil {
			lsn, ok = max(lsn, *at), true
		}
	}
	return lsn, ok
}

// GetInfo fetches the /patroni endpoint and returns the node info.
// Returns nil if the endpoint is unreachable or returns an unexpected status.
func (c *Client) GetInfo(ctx context.Context, ip string) (*NodeInfo, error) {
	url := fmt.Sprintf("%s://%s:%d/patroni", c.Scheme, ip, c.Port)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("patroni /patroni: status %d", resp.StatusCode)
	}
	var info NodeInfo
	if err := json.NewDecoder(resp.Body).Decode(&info); err != nil {
		return nil, err
	}
	return &info, nil
}

// Primary asks a member whether it runs as primary holding the leader key, and
// what it is otherwise: /primary answers 200 or 503, both with the member's
// information.
func (c *Client) Primary(ctx context.Context, ip string) (info *NodeInfo, leads bool, err error) {
	url := fmt.Sprintf("%s://%s:%d/primary", c.Scheme, ip, c.Port)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, false, err
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusServiceUnavailable {
		return nil, false, fmt.Errorf("patroni /primary: status %d", resp.StatusCode)
	}
	info = &NodeInfo{}
	if err := json.NewDecoder(resp.Body).Decode(info); err != nil {
		return nil, false, err
	}
	return info, resp.StatusCode == http.StatusOK, nil
}

// Cluster fetches /cluster from the given Patroni endpoint.
func (c *Client) Cluster(ctx context.Context, ip string) (*ClusterInfo, error) {
	url := fmt.Sprintf("%s://%s:%d/cluster", c.Scheme, ip, c.Port)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("patroni /cluster: status %d", resp.StatusCode)
	}
	var info ClusterInfo
	if err := json.NewDecoder(resp.Body).Decode(&info); err != nil {
		return nil, err
	}
	return &info, nil
}

// Status returns the HTTP status Patroni answers for path on ip.
func (c *Client) Status(ctx context.Context, ip, path string) (int, error) {
	url := fmt.Sprintf("%s://%s:%d%s", c.Scheme, ip, c.Port, path)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return 0, err
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	return resp.StatusCode, nil
}

// Reinitialize asks the Patroni at ip to remove its data directory and clone
// the leader again (POST /reinitialize, forced, from the leader). Patroni
// accepts it only on a replica.
func (c *Client) Reinitialize(ctx context.Context, ip string) error {
	url := fmt.Sprintf("%s://%s:%d/reinitialize", c.Scheme, ip, c.Port)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, strings.NewReader(`{"force": true, "from-leader": true}`))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("reinitialize: %d %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}

// Switchover asks the Patroni at ip to hand leadership from leader to
// candidate (POST /switchover); Patroni answers 200 once it has.
func (c *Client) Switchover(ctx context.Context, ip, leader, candidate string) error {
	url := fmt.Sprintf("%s://%s:%d/switchover", c.Scheme, ip, c.Port)
	body := fmt.Sprintf(`{"leader": %q, "candidate": %q}`, leader, candidate)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, strings.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("switchover: %d %s", resp.StatusCode, strings.TrimSpace(string(b)))
	}
	return nil
}
