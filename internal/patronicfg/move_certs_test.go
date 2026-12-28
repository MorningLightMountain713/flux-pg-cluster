package patronicfg

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
	"github.com/RunOnFlux/flux-pg-cluster/internal/testkit"
)

func TestAMembersConnectionsTrustThePeerBundle(t *testing.T) {
	for _, moving := range []bool{false, true} {
		out := filepath.Join(t.TempDir(), "patroni.yml")
		cfg := config.FromEnv()
		cfg.TLSEnabled = true
		cfg.AppName = "target"
		cfg.EtcdHosts = "10.0.0.1:2379"
		if moving {
			cfg.MoveFrom, cfg.MoveFromPorts = "source", "1,2,3"
			cfg.MoveFromIPs = []string{"192.0.2.1"}
		}
		if err := RenderPatroniConfig(filepath.Join("..", "..", "patroni.yml.tpl"), out, cfg, "/usr/lib/postgresql/18/bin", "/data"); err != nil {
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
		if err := RenderPatroniConfig(filepath.Join("..", "..", "patroni.yml.tpl"), out, cfg, "/usr/lib/postgresql/18/bin", "/data"); err != nil {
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
			t.Errorf("moving %v: a placeholder was left: %s", moving, testkit.GrepLine(yml, "__"))
		}
	}
}

func TestAMemberStartedWithoutTheSourceKeepsTheCloneMethod(t *testing.T) {
	out := filepath.Join(t.TempDir(), "patroni.yml")
	cfg := config.FromEnv()
	cfg.AppName = "target"
	cfg.EtcdHosts = "10.0.0.1:2379"
	cfg.MoveFrom, cfg.MoveFromPorts = "source", "31000,31001,31002"
	if err := RenderPatroniConfig(filepath.Join("..", "..", "patroni.yml.tpl"), out, cfg, "/usr/lib/postgresql/18/bin", "/data"); err != nil {
		t.Fatal(err)
	}
	b, _ := os.ReadFile(out)
	if yml := string(b); strings.Contains(yml, "standby_cluster:") || !strings.Contains(yml, "  flux_move:\n") || strings.Contains(yml, "__") {
		t.Fatalf("without a source: standby_cluster %v, flux_move %v, placeholder %q", strings.Contains(yml, "standby_cluster:"),
			strings.Contains(yml, "  flux_move:\n"), testkit.GrepLine(yml, "__"))
	}
}
