package main

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
)

// specAPI serves the app's specification as the Flux API does: an encrypted
// one with its compose withheld, a public one in the clear.
func specAPI(t *testing.T, cfg *config.Config, encrypted bool) {
	t.Helper()
	body := `{"status":"success","data":{"name":"` + cfg.AppName + `","version":8,"instances":3,"compose":[{"name":"postgres"}]}}`
	if encrypted {
		body = `{"status":"success","data":{"name":"` + cfg.AppName + `","version":8,"instances":3,"enterprise":"c2VjcmV0","compose":[]}}`
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(body)) }))
	t.Cleanup(srv.Close)
	cfg.FluxAPIURL = srv.URL
}

func TestSpecPrivacyDecision(t *testing.T) {
	down := errors.New("connection refused")
	cases := []struct {
		encrypted bool
		err       error
		creating  bool
		refused   bool
	}{
		{true, nil, true, false},
		{true, nil, false, false},
		{false, nil, true, true},    // a public spec never creates a cluster
		{false, nil, false, true},   // nor starts a member
		{false, down, true, true},   // creation needs the answer
		{false, down, false, false}, // a running member is not stopped by an API outage
	}
	for _, c := range cases {
		if got := specPrivacyProblem(c.encrypted, c.err, c.creating) != nil; got != c.refused {
			t.Errorf("encrypted=%v err=%v creating=%v: refused=%v, want %v", c.encrypted, c.err, c.creating, got, c.refused)
		}
	}
}

func TestCreationRefusesAPublicSpecification(t *testing.T) {
	cfg := bootstrapTestConfig()
	specAPI(t, cfg, false)
	token := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(token, []byte(strings.Repeat("x", 32)), 0600); err != nil {
		t.Fatal(err)
	}
	mount := t.TempDir()
	err := createCluster(cfg, mount, filepath.Join(mount, "pg18"), cfg.AppName, token)
	if !errors.Is(err, errPublicSpec) {
		t.Fatalf("public specification: %v", err)
	}
	if _, err := os.Stat(token + ".consumed"); err == nil {
		t.Fatal("token consumed by a refused creation")
	}

	cfg.FluxAPIURL = "http://127.0.0.1:1"
	if err := createCluster(cfg, mount, filepath.Join(mount, "pg18"), cfg.AppName, token); err == nil ||
		!strings.Contains(err.Error(), "cannot confirm") {
		t.Fatalf("unanswered Flux API: %v", err)
	}
}

func TestMemberStartChecksTheSpecification(t *testing.T) {
	cfg := bootstrapTestConfig()
	specAPI(t, cfg, false)
	if err := checkSpecPrivacy(cfg, false); !errors.Is(err, errPublicSpec) {
		t.Fatalf("public specification let a member start: %v", err)
	}
	specAPI(t, cfg, true)
	if err := checkSpecPrivacy(cfg, false); err != nil {
		t.Fatalf("encrypted specification refused: %v", err)
	}
	cfg.FluxAPIURL = "http://127.0.0.1:1"
	if err := checkSpecPrivacy(cfg, false); err != nil {
		t.Fatalf("an API outage stopped a member: %v", err)
	}
}
