package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
)

func TestIdentityEndpointReloadsCurrentCredentialsAndMembership(t *testing.T) {
	startup := bootstrapTestConfig()
	startup.PostgresReplicationPassword = "stale-secret"
	startup.EtcdInitialCluster = "node-10-0-0-1=https://10.0.0.1:12380"

	current := *startup
	current.PostgresReplicationPassword = "current-secret"
	current.EtcdInitialCluster = "node-10-0-0-1=https://10.0.0.1:12380," +
		"node-10-0-0-2=https://10.0.0.2:12380," +
		"node-10-0-0-3=https://10.0.0.3:12380"

	recorder := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, clusterIdentityPath, nil)
	req.Header.Set("X-Flux-Cluster-Probe", identityProbeToken(&current))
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
	var identity nodeIdentity
	if err := json.Unmarshal(recorder.Body.Bytes(), &identity); err != nil {
		t.Fatal(err)
	}
	wantView := membershipNames(current.EtcdInitialCluster)
	if !reflect.DeepEqual(identity.MembershipView, wantView) {
		t.Fatalf("membership view = %v, want %v", identity.MembershipView, wantView)
	}
	if startup.PostgresReplicationPassword != "stale-secret" {
		t.Fatal("identity reload mutated the proxy's shared startup config")
	}
}
