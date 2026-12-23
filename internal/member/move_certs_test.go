package member

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
	"github.com/RunOnFlux/flux-pg-cluster/internal/testkit"
)

func TestTheSourcesCertificatesAreDerivedUnderItsNameAndDirectory(t *testing.T) {
	dir := t.TempDir()
	script := filepath.Join(dir, "certs.sh")
	envOut := filepath.Join(dir, "env")
	if err := os.WriteFile(script, []byte("#!/bin/sh\nenv > "+envOut+"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{AppName: "target", TLSCASecret: "shared"}
	if err := RunCertsScript(script, cfg, "source", paths.SourceCerts); err != nil {
		t.Fatal(err)
	}
	env, _ := os.ReadFile(envOut)
	for _, want := range []string{"APP_NAME=source\n", "CERT_DIR=" + paths.SourceCerts + "\n", "TLS_CA_SECRET=shared\n"} {
		if !strings.Contains(string(env), want) {
			t.Errorf("the script ran without %q", strings.TrimSpace(want))
		}
	}
}

func TestTheMoveBundleHoldsBothCAs(t *testing.T) {
	dir := t.TempDir()
	own, src := filepath.Join(dir, "own.crt"), filepath.Join(dir, "src.crt")
	_ = os.WriteFile(own, []byte("OWN"), 0o644)
	_ = os.WriteFile(src, []byte("SOURCE\n"), 0o644)
	out := filepath.Join(dir, "move", "bundle.crt")
	if err := WritePeerCABundle(out, own, src); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(out); string(b) != "OWN\nSOURCE\n" {
		t.Fatalf("bundle %q", b)
	}
	if err := WritePeerCABundle(out, own, filepath.Join(dir, "missing")); err == nil {
		t.Fatal("a missing CA must fail the bundle")
	}
}

func TestTheCertificateScriptAlwaysGetsTheMembers(t *testing.T) {
	dir := t.TempDir()
	script := filepath.Join(dir, "certs.sh")
	envOut := filepath.Join(dir, "env")
	_ = os.WriteFile(script, []byte("#!/bin/sh\nenv > "+envOut+"\n"), 0o755)
	// The agent's daemon loads no ClusterIPs: only init discovers them.
	cfg := &config.Config{AppName: "source", MemberAddress: "10.0.0.1", EtcdHosts: "10.0.0.1:2379,10.0.0.2:2379"}
	if err := RunCertsScript(script, cfg, "pg-target", paths.TargetCerts); err != nil {
		t.Fatal(err)
	}
	env, _ := os.ReadFile(envOut)
	if !strings.Contains(string(env), "CLUSTER_IPS=10.0.0.1 10.0.0.2\n") {
		t.Fatalf("the script ran without the members: %s", testkit.GrepLine(string(env), "CLUSTER_IPS"))
	}
}
