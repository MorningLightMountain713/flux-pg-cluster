package main

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/fluxapi"
)

func TestPlacementTransitionRequiresRecordedCutoff(t *testing.T) {
	original := []string{"10.0.0.1", "10.0.0.2", "10.0.0.3"}
	for _, tc := range []struct {
		name    string
		current []string
		covered []string
		retired string
		ok      bool
	}{
		{"majority replaced", []string{"10.0.0.1", "10.0.0.4", "10.0.0.5"}, original, "", true},
		{"unknown cutoff", []string{"10.0.0.1", "10.0.0.4", "10.0.0.5"}, original[:2], "", false},
		{"explicit retirement covers old peer", []string{"10.0.0.1", "10.0.0.4", "10.0.0.5"}, original[:2], "10.0.0.3", true},
		{"explicitly retired address reappears", []string{"10.0.0.1", "10.0.0.4", "10.0.0.5"}, original, "10.0.0.5", false},
		{"ordinary minority loss", []string{"10.0.0.1", "10.0.0.2", "10.0.0.5"}, original, "", false},
		{"incomplete membership", []string{"10.0.0.1", "10.0.0.5"}, original, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &config.Config{MyIP: original[0], MyName: nodeNameFromIP(original[0]), EtcdPeerPort: 2380,
				HostEtcdPeerPort: 2380, RetiredClusterIPs: tc.retired}
			_, cfg.EtcdInitialCluster = buildEtcdTopology(cfg, original)
			err := verifyPlacementTransition(cfg, placementCohort{Voters: original, Covered: tc.covered}, tc.current)
			if (err == nil) != tc.ok {
				t.Fatalf("unexpected result: %v", err)
			}
		})
	}
}

func TestPlacementTransitionTakesAnyMinorityOfSurvivors(t *testing.T) {
	voters := []string{"10.0.0.1", "10.0.0.2", "10.0.0.3", "10.0.0.4", "10.0.0.5"}
	cfg := &config.Config{MyIP: voters[0], MyName: nodeNameFromIP(voters[0]), EtcdPeerPort: 2380, HostEtcdPeerPort: 2380}
	_, cfg.EtcdInitialCluster = buildEtcdTopology(cfg, voters)
	for survivors, ok := range map[int]bool{1: true, 2: true, 3: false, 4: false, 5: false} {
		current := append([]string{}, voters[:survivors]...)
		for i := survivors; i < len(voters); i++ {
			current = append(current, "10.0.1."+strconv.Itoa(i))
		}
		err := verifyPlacementTransition(cfg, placementCohort{Voters: voters, Covered: voters}, current)
		if (err == nil) != ok {
			t.Errorf("%d of 5 survive: %v", survivors, err)
		}
	}
}

func TestPartialPlacementViewPreservesListingsWithoutAuthorizingRecovery(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/apps/location/myapp":
			_, _ = io.WriteString(w, `{"status":"success","data":[{"ip":"10.0.0.1"},{"ip":"10.0.0.2"}]}`)
		case "/apps/appspecifications/myapp":
			_, _ = io.WriteString(w, `{"status":"success","data":{"name":"myapp","instances":3}}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	ips, complete := fetchPlacementView(context.Background(), fluxapi.New(srv.URL), "myapp")
	if complete || !slices.Equal(ips, []string{"10.0.0.1", "10.0.0.2"}) {
		t.Fatalf("partial view = %v, complete = %v", ips, complete)
	}
}
