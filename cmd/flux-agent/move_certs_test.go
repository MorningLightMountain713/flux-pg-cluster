package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
)

func TestTheSourcesCertificatesAreDerivedUnderItsNameAndDirectory(t *testing.T) {
	dir := t.TempDir()
	script := filepath.Join(dir, "certs.sh")
	envOut := filepath.Join(dir, "env")
	if err := os.WriteFile(script, []byte("#!/bin/sh\nenv > "+envOut+"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{AppName: "target", SSLPassphrase: "shared"}
	if err := runCertsScript(script, cfg, "source", paths.SourceCerts); err != nil {
		t.Fatal(err)
	}
	env, _ := os.ReadFile(envOut)
	for _, want := range []string{"APP_NAME=source\n", "CERT_DIR=" + paths.SourceCerts + "\n", "SSL_PASSPHRASE=shared\n"} {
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
	if err := writePeerCABundle(out, own, src); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(out); string(b) != "OWN\nSOURCE\n" {
		t.Fatalf("bundle %q", b)
	}
	if err := writePeerCABundle(out, own, filepath.Join(dir, "missing")); err == nil {
		t.Fatal("a missing CA must fail the bundle")
	}
}

func TestAMembersConnectionsTrustThePeerBundle(t *testing.T) {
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
		if strings.Count(string(b), "sslrootcert: "+paths.PeerCABundle) == 0 ||
			strings.Contains(string(b), "sslrootcert: /etc/ssl/cluster/ca/ca.crt") {
			t.Errorf("moving %v: client connections must trust the peer bundle", moving)
		}
		if !strings.Contains(string(b), "ssl_ca_file: '"+paths.PeerCABundle+"'") {
			t.Errorf("moving %v: the server must know the certificate every member shows", moving)
		}
		shown := paths.ClusterCerts
		if moving {
			shown = paths.SourceCerts
		}
		if strings.Count(string(b), "sslcert: "+shown+"/postgres/client.crt\n      sslkey: "+shown+"/postgres/client.key") != 2 {
			t.Errorf("moving %v: replication and superuser connections must show %s's certificate", moving, shown)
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

func TestThePeerBundleChangesOnlyWhenItsCAsDo(t *testing.T) {
	dir := t.TempDir()
	own, target := filepath.Join(dir, "own.crt"), filepath.Join(dir, "target.crt")
	_ = os.WriteFile(own, []byte("OWN\n"), 0o644)
	_ = os.WriteFile(target, []byte("TARGET\n"), 0o644)
	out := filepath.Join(dir, "peers", "bundle.crt")
	if changed, err := refreshPeerCABundle(out, []string{own}); err != nil || !changed {
		t.Fatalf("first bundle: %v %v", changed, err)
	}
	if changed, err := refreshPeerCABundle(out, []string{own}); err != nil || changed {
		t.Fatalf("the same CAs rewrote the bundle: %v %v", changed, err)
	}
	if changed, err := refreshPeerCABundle(out, []string{own, target}); err != nil || !changed {
		t.Fatalf("a CA added did not reach the bundle: %v %v", changed, err)
	}
	if b, _ := os.ReadFile(out); string(b) != "OWN\nTARGET\n" {
		t.Fatalf("bundle %q", b)
	}
	if _, err := os.Stat(out + ".next"); !os.IsNotExist(err) {
		t.Fatal("a staging file was left behind")
	}
}

func TestTheCertificateScriptAlwaysGetsTheMembers(t *testing.T) {
	dir := t.TempDir()
	script := filepath.Join(dir, "certs.sh")
	envOut := filepath.Join(dir, "env")
	_ = os.WriteFile(script, []byte("#!/bin/sh\nenv > "+envOut+"\n"), 0o755)
	// The agent's daemon loads no ClusterIPs: only init discovers them.
	cfg := &config.Config{AppName: "source", MyIP: "10.0.0.1", EtcdHosts: "10.0.0.1:2379,10.0.0.2:2379"}
	if err := runCertsScript(script, cfg, "pg-target", paths.TargetCerts); err != nil {
		t.Fatal(err)
	}
	env, _ := os.ReadFile(envOut)
	if !strings.Contains(string(env), "CLUSTER_IPS=10.0.0.1 10.0.0.2\n") {
		t.Fatalf("the script ran without the members: %s", grepLine(string(env), "CLUSTER_IPS"))
	}
}
