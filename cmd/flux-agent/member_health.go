package main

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
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
)

func anyDCSQuorum(cfg *config.Config) bool {
	for _, ip := range unionIPs(candidateIPs(cfg), []string{cfg.MyIP}) {
		host, port := ip, cfg.HostEtcdClientPort
		if ip == cfg.MyIP {
			host, port = "127.0.0.1", cfg.EtcdClientPort
		}
		ec := member.EtcdAt(cfg, host, port)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, err := ec.Get(ctx, keys.QuorumProbe)
		cancel()
		if err == nil {
			return true
		}
	}
	return false
}

func etcdHealthReachable(endpoint string, cfg *config.Config) bool {
	// Append /health to the endpoint as-is; the port is already correct
	// (EtcdClientPort for local, HostEtcdClientPort for external peers).
	url := strings.TrimRight(endpoint, "/") + "/health"

	code, err := httpStatus(url, etcdClientTLS(cfg), 5*time.Second)
	if err != nil {
		return false
	}
	return code == 200 || code == 503
}

// etcdClientTLS is the TLS configuration for this member's requests to etcd.
func etcdClientTLS(cfg *config.Config) *tls.Config {
	tlsCfg := &tls.Config{InsecureSkipVerify: true} //nolint:gosec
	if cfg.SSLEnabled {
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

// httpStatus does a minimal GET and returns HTTP status code.
func httpStatus(url string, tlsCfg *tls.Config, timeout time.Duration) (int, error) {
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

func etcdRestartCooldownExpired() bool {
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

func markEtcdRestart() {
	_ = os.WriteFile(paths.EtcdLastRestart, []byte(strconv.FormatInt(time.Now().Unix(), 10)), 0o644)
}
