package main

import (
	"errors"
	"testing"
)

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
