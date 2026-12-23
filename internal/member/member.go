// Package member builds what a program of the agent knows and reaches of the
// member it runs on: its settings, its etcd and Patroni, and the other
// members'.
package member

import (
	"fmt"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
	"github.com/RunOnFlux/flux-pg-cluster/internal/patroni"
)

// Load reads the member's settings: the container's environment, then what
// init and the cycle keep in the cluster environment file. The settings from
// the environment are returned with the error when that file cannot be read.
func Load() (*config.Config, error) {
	cfg := config.FromEnv()
	return cfg, config.LoadClusterEnv(cfg)
}

// EtcdTLS are etcdctl's options for the cluster's certificates; none when the
// cluster runs without TLS.
func EtcdTLS(cfg *config.Config) []string {
	if !cfg.SSLEnabled {
		return nil
	}
	return []string{"--cert=" + paths.EtcdClientCert, "--key=" + paths.EtcdClientKey, "--cacert=" + paths.ClusterCA}
}

// Etcd is this member's own etcd, on the container's port.
func Etcd(cfg *config.Config) *etcdmgr.Client {
	return EtcdAt(cfg, "127.0.0.1", cfg.EtcdClientPort)
}

// EtcdAt is the etcd that answers at host and port with this cluster's
// certificates: another member's on its published port.
func EtcdAt(cfg *config.Config, host string, port int) *etcdmgr.Client {
	return etcdmgr.New(fmt.Sprintf("%s://%s:%d", cfg.EtcdProtocol(), host, port), EtcdTLS(cfg))
}

// Patroni reaches Patroni's REST API on the container's port: this member's.
func Patroni(cfg *config.Config) *patroni.Client {
	return patroni.New(cfg.SSLEnabled, cfg.PatroniAPIPort)
}

// PeerPatroni reaches Patroni's REST API on the published port, where the
// other members answer.
func PeerPatroni(cfg *config.Config) *patroni.Client {
	return patroni.New(cfg.SSLEnabled, cfg.HostPatroniAPIPort)
}
