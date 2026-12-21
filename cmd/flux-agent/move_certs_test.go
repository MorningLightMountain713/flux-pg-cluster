package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
)

func TestTheSourcesCertificatesAreDerivedUnderItsNameAndDirectory(t *testing.T) {
	dir := t.TempDir()
	script := filepath.Join(dir, "certs.sh")
	envOut := filepath.Join(dir, "env")
	if err := os.WriteFile(script, []byte("#!/bin/sh\nenv > "+envOut+"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{AppName: "target", SSLPassphrase: "shared"}
	if err := runCertsScript(script, cfg, "source", sourceCertDir); err != nil {
		t.Fatal(err)
	}
	env, _ := os.ReadFile(envOut)
	for _, want := range []string{"APP_NAME=source\n", "CERT_DIR=" + sourceCertDir + "\n", "SSL_PASSPHRASE=shared\n"} {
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
	if err := writeMoveCABundle(out, own, src); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(out); string(b) != "OWN\nSOURCE\n" {
		t.Fatalf("bundle %q", b)
	}
	if err := writeMoveCABundle(out, own, filepath.Join(dir, "missing")); err == nil {
		t.Fatal("a missing CA must fail the bundle")
	}
}

func TestAMovingMembersConnectionsTrustTheBundle(t *testing.T) {
	for _, moving := range []bool{false, true} {
		out := filepath.Join(t.TempDir(), "patroni.yml")
		cfg := config.FromEnv()
		cfg.SSLEnabled = true
		cfg.AppName = "target"
		cfg.EtcdHosts = "10.0.0.1:2379"
		if moving {
			cfg.MoveFrom, cfg.MoveFromPorts = "source", "1,2,3"
			cfg.MoveFromIPs = []string{"192.0.2.1"}
		}
		if err := renderPatroniConfig(filepath.Join("..", "..", "patroni.yml.tpl"), out, cfg, "/usr/lib/postgresql/18/bin", "/data"); err != nil {
			t.Fatal(err)
		}
		b, _ := os.ReadFile(out)
		bundle := strings.Count(string(b), "sslrootcert: "+moveCABundle)
		own := strings.Count(string(b), "sslrootcert: /etc/ssl/cluster/ca/ca.crt")
		if moving && (bundle == 0 || own != 0) || !moving && (bundle != 0 || own == 0) {
			t.Errorf("moving %v: %d client connections trust the bundle, %d the cluster CA", moving, bundle, own)
		}
		if !strings.Contains(string(b), "ssl_ca_file: '/etc/ssl/cluster/ca/ca.crt'") {
			t.Errorf("moving %v: the server must trust its own CA only", moving)
		}
	}
}

func TestAMovingClusterBootstrapsAsAStandbyOfTheSource(t *testing.T) {
	for _, moving := range []bool{false, true} {
		out := filepath.Join(t.TempDir(), "patroni.yml")
		cfg := config.FromEnv()
		cfg.AppName = "target"
		cfg.EtcdHosts = "10.0.0.1:2379"
		if moving {
			cfg.MoveFrom, cfg.MoveFromPorts = "source", "31000,31001,31002"
			cfg.MoveFromIPs = []string{"192.0.2.1", "192.0.2.2", "192.0.2.3"}
		}
		if err := renderPatroniConfig(filepath.Join("..", "..", "patroni.yml.tpl"), out, cfg, "/usr/lib/postgresql/18/bin", "/data"); err != nil {
			t.Fatal(err)
		}
		b, _ := os.ReadFile(out)
		yml := string(b)
		standby := strings.Contains(yml, "    standby_cluster:\n      host: 192.0.2.1,192.0.2.2,192.0.2.3\n      port: 31000\n"+
			"      application_name: flux-move-target\n      create_replica_methods:\n      - flux_move\n")
		method := strings.Contains(yml, "  flux_move:\n    command: /app/flux-agent move-clone\n    keep_data: false\n")
		if standby != moving || method != moving {
			t.Errorf("moving %v: standby_cluster rendered %v, flux_move %v", moving, standby, method)
		}
		if strings.Contains(yml, "__") {
			t.Errorf("moving %v: a placeholder was left: %s", moving, grepLine(yml, "__"))
		}
	}
	cfg := config.FromEnv()
	cfg.MoveFrom, cfg.MoveFromPorts = "source", "31000,31001,31002"
	if err := renderPatroniConfig(filepath.Join("..", "..", "patroni.yml.tpl"), filepath.Join(t.TempDir(), "p.yml"), cfg, "/x", "/data"); err == nil {
		t.Fatal("a move with no source address must not render")
	}
}
