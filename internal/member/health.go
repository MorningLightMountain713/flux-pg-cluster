package member

import (
	"context"
	"crypto/tls"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/keys"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
)

func AnyDCSQuorum(cfg *config.Config) bool {
	for _, ip := range UnionIPs(CandidateIPs(cfg), []string{cfg.MemberAddress}) {
		host, port := ip, cfg.HostEtcdClientPort
		if ip == cfg.MemberAddress {
			host, port = "127.0.0.1", cfg.EtcdClientPort
		}
		ec := EtcdAt(cfg, host, port)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, err := ec.Get(ctx, keys.QuorumProbe)
		cancel()
		if err == nil {
			return true
		}
	}
	return false
}

func EtcdHealthReachable(endpoint string, cfg *config.Config) bool {
	// Append /health to the endpoint as-is; the port is already correct
	// (EtcdClientPort for local, HostEtcdClientPort for external peers).
	url := strings.TrimRight(endpoint, "/") + "/health"

	code, err := HTTPStatus(url, EtcdClientTLS(cfg), 5*time.Second)
	if err != nil {
		return false
	}
	return code == 200 || code == 503
}

// EtcdClientTLS is the TLS configuration for this member's requests to etcd.
func EtcdClientTLS(cfg *config.Config) *tls.Config {
	tlsCfg := &tls.Config{InsecureSkipVerify: true} //nolint:gosec
	if cfg.TLSEnabled {
		// etcd has --client-cert-auth; we must present a client certificate or
		// the TLS handshake will be rejected (making the process look "down").
		if cert, err := tls.LoadX509KeyPair(
			paths.EtcdClientCert,
			paths.EtcdClientKey,
		); err == nil {
			tlsCfg.Certificates = []tls.Certificate{cert}
		}
	}
	return tlsCfg
}

// HTTPStatus does a minimal GET and returns HTTP status code.
func HTTPStatus(url string, tlsCfg *tls.Config, timeout time.Duration) (int, error) {
	tr := &http.Transport{TLSClientConfig: tlsCfg, TLSHandshakeTimeout: 2 * time.Second}
	defer tr.CloseIdleConnections()
	client := &http.Client{Transport: tr, Timeout: timeout}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return 0, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	return resp.StatusCode, nil
}

const etcdRestartCooldownSecs = 90

func EtcdRestartCooldownExpired() bool {
	data, err := os.ReadFile(paths.EtcdLastRestart)
	if err != nil {
		return true
	}
	t, err := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
	if err != nil {
		return true
	}
	return time.Now().Unix()-t > etcdRestartCooldownSecs
}

func MarkEtcdRestart() {
	_ = os.WriteFile(paths.EtcdLastRestart, []byte(strconv.FormatInt(time.Now().Unix(), 10)), 0o644)
}
