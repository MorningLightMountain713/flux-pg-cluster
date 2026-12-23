package member

import (
	"strings"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
)

func TestEtcdIsAskedWithTheClustersCertificatesOnlyUnderTLS(t *testing.T) {
	if got := EtcdTLS(&config.Config{}); got != nil {
		t.Fatalf("without TLS: %v", got)
	}
	got := strings.Join(EtcdTLS(&config.Config{TLSEnabled: true}), " ")
	want := "--cert=/etc/ssl/cluster/etcd/client.crt --key=/etc/ssl/cluster/etcd/client.key --cacert=/etc/ssl/cluster/ca/ca.crt"
	if got != want {
		t.Fatalf("with TLS: %s", got)
	}
}
