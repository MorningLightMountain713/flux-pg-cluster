package patronicfg

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/testkit"
)

func TestRenderedPatroniConfigAllowsTheMembers(t *testing.T) {
	dir := t.TempDir()
	out := filepath.Join(dir, "patroni.yml")
	cfg := config.FromEnv()
	cfg.EtcdHosts = "10.0.0.1:2379,10.0.0.2:2379,10.0.0.3:2379"
	if err := RenderPatroniConfig(filepath.Join("..", "..", "patroni.yml.tpl"), out, cfg, "/usr/lib/postgresql/18/bin", "/data"); err != nil {
		t.Fatal(err)
	}
	b, _ := os.ReadFile(out)
	if !strings.Contains(string(b), "  allowlist: ['127.0.0.1', '10.0.0.1', '10.0.0.2', '10.0.0.3']\n") {
		t.Fatalf("rendered allowlist missing the members:\n%s", testkit.GrepLine(string(b), "allowlist"))
	}
}

func TestRenderedPatroniConfigPresentsTheMemberCertificate(t *testing.T) {
	out := filepath.Join(t.TempDir(), "patroni.yml")
	cfg := config.FromEnv()
	cfg.SSLEnabled = true
	cfg.EtcdHosts = "10.0.0.1:2379"
	if err := RenderPatroniConfig(filepath.Join("..", "..", "patroni.yml.tpl"), out, cfg, "/usr/lib/postgresql/18/bin", "/data"); err != nil {
		t.Fatal(err)
	}
	b, _ := os.ReadFile(out)
	for _, want := range []string{"\nctl:\n  certfile: /etc/ssl/cluster/patroni/server.crt\n  keyfile: /etc/ssl/cluster/patroni/server.key\n",
		"\n  verify_client: none\n", "\n  allowlist_include_members: true\n"} {
		if !strings.Contains(string(b), want) {
			t.Fatalf("rendered config lacks %q", want)
		}
	}
}

func TestRootLayoutMemberDoesNotArchive(t *testing.T) {
	cfg := config.FromEnv()
	for dataDir, want := range map[string]bool{"/var/lib/postgresql/data": true, "/var/lib/postgresql/data/pg18": false} {
		out := filepath.Join(t.TempDir(), "patroni.yml")
		if err := RenderPatroniConfig(filepath.Join("..", "..", "patroni.yml.tpl"), out, cfg, "/usr/lib/postgresql/18/bin", dataDir); err != nil {
			t.Fatal(err)
		}
		b, _ := os.ReadFile(out)
		if got := strings.Contains(string(b), "  parameters:\n    archive_mode: 'off'\n"); got != want {
			t.Fatalf("%s: archive_mode off rendered=%v, want %v", dataDir, got, want)
		}
	}
}

func TestThePatroniThreadPoolHoldsOverlappingFailsafeRounds(t *testing.T) {
	for hosts, want := range map[string]string{
		"10.0.0.1:2379": "thread_pool_size: 5\n",
		"10.0.0.1:2379,10.0.0.2:2379,10.0.0.3:2379":                             "thread_pool_size: 13\n",
		"10.0.0.1:2379,10.0.0.2:2379,10.0.0.3:2379,10.0.0.4:2379,10.0.0.5:2379": "thread_pool_size: 21\n",
	} {
		out := filepath.Join(t.TempDir(), "patroni.yml")
		cfg := config.FromEnv()
		cfg.EtcdHosts = hosts
		if err := RenderPatroniConfig(filepath.Join("..", "..", "patroni.yml.tpl"), out, cfg, "/usr/lib/postgresql/18/bin", "/data"); err != nil {
			t.Fatal(err)
		}
		b, _ := os.ReadFile(out)
		if !strings.Contains(string(b), "\n"+want) {
			t.Errorf("%d members: want %q, rendered %q", strings.Count(hosts, ",")+1, want, testkit.GrepLine(string(b), "thread_pool_size"))
		}
	}
}
