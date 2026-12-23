package proxy

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/identity"
	"github.com/RunOnFlux/flux-pg-cluster/internal/testkit"
)

func TestIdentityEndpointReloadsCurrentCredentialsAndMembership(t *testing.T) {
	startup := testkit.BootstrapTestConfig()
	startup.PostgresReplicationPassword = "stale-secret"
	startup.EtcdInitialCluster = "node-10-0-0-1=https://10.0.0.1:12380"

	current := *startup
	current.PostgresReplicationPassword = "current-secret"
	current.EtcdInitialCluster = "node-10-0-0-1=https://10.0.0.1:12380," +
		"node-10-0-0-2=https://10.0.0.2:12380," +
		"node-10-0-0-3=https://10.0.0.3:12380"

	recorder := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, identity.ClusterIdentityPath, nil)
	req.Header.Set("X-Flux-Cluster-Probe", identity.IdentityProbeToken(&current))
	loads := 0
	writeCurrentIdentityResponse(recorder, startup, req, func(cfg *config.Config) error {
		loads++
		*cfg = current
		return nil
	})

	if loads != 1 {
		t.Fatalf("cluster_env reloads = %d, want 1", loads)
	}
	if recorder.Code != http.StatusOK {
		t.Fatalf("identity status = %d, want %d", recorder.Code, http.StatusOK)
	}
	var answered identity.NodeIdentity
	if err := json.Unmarshal(recorder.Body.Bytes(), &answered); err != nil {
		t.Fatal(err)
	}
	wantView := identity.MembershipNames(current.EtcdInitialCluster)
	if !reflect.DeepEqual(answered.MembershipView, wantView) {
		t.Fatalf("membership view = %v, want %v", answered.MembershipView, wantView)
	}
	if startup.PostgresReplicationPassword != "stale-secret" {
		t.Fatal("identity reload mutated the proxy's shared startup config")
	}
}
