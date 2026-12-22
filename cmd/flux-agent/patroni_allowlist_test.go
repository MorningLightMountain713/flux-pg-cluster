package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
)

func TestPatroniAPIAllowlistNamesEveryMember(t *testing.T) {
	got := patroniAPIAllowlist("10.0.0.1:2379,10.0.0.2:2381,10.0.0.1:2379,bad,10.0.0.3:2383")
	want := "['127.0.0.1', '10.0.0.1', '10.0.0.2', '10.0.0.3']"
	if got != want {
		t.Fatalf("allowlist = %s, want %s", got, want)
	}
	if got := patroniAPIAllowlist(""); got != "['127.0.0.1']" {
		t.Fatalf("no members: %s", got)
	}
}

func TestRenderedPatroniConfigAllowsTheMembers(t *testing.T) {
	dir := t.TempDir()
	out := filepath.Join(dir, "patroni.yml")
	cfg := config.FromEnv()
	cfg.EtcdHosts = "10.0.0.1:2379,10.0.0.2:2379,10.0.0.3:2379"
	if err := renderPatroniConfig(filepath.Join("..", "..", "patroni.yml.tpl"), out, cfg, "/usr/lib/postgresql/18/bin", "/data"); err != nil {
		t.Fatal(err)
	}
	b, _ := os.ReadFile(out)
	if !strings.Contains(string(b), "  allowlist: ['127.0.0.1', '10.0.0.1', '10.0.0.2', '10.0.0.3']\n") {
		t.Fatalf("rendered allowlist missing the members:\n%s", grepLine(string(b), "allowlist"))
	}
}

func TestMemberChangeRewritesTheAllowlist(t *testing.T) {
	path := filepath.Join(t.TempDir(), "patroni.yml")
	before := "restapi:\n  allowlist: ['127.0.0.1', '10.0.0.1']\n  allowlist_include_members: true\n  verify_client: none\netcd3:\n  hosts: 127.0.0.1:2379\n"
	if err := os.WriteFile(path, []byte(before), 0o644); err != nil {
		t.Fatal(err)
	}
	updatePatroniYAMLMembers(path, "127.0.0.1:2379", patroniRESTAccess(false, "10.0.0.9:2379"))
	b, _ := os.ReadFile(path)
	if !strings.Contains(string(b), "  allowlist: ['127.0.0.1', '10.0.0.9']\n  allowlist_include_members: true\n  verify_client: none\n") {
		t.Fatalf("allowlist not rewritten:\n%s", b)
	}
	updatePatroniYAMLMembers(path, "127.0.0.1:2379", patroniRESTAccess(true, "10.0.0.9:2379"))
	b, _ = os.ReadFile(path)
	if !strings.Contains(string(b), "  allowlist: []\n  allowlist_include_members: false\n  verify_client: optional\n") {
		t.Fatalf("client-certificate access not written:\n%s", b)
	}
}

func grepLine(text, needle string) string {
	for _, l := range strings.Split(text, "\n") {
		if strings.Contains(l, needle) {
			return l
		}
	}
	return ""
}

func restCert(a memberAdvert) bool { return a.RESTClientCert }

func TestClientCertificatesRequiredOnlyOnceEveryMemberPresentsOne(t *testing.T) {
	members := []string{"a", "b", "c"}
	running := map[string]bool{"a": true, "b": true, "c": true}
	all := map[string]memberAdvert{"a": {RESTClientCert: true}, "b": {RESTClientCert: true}, "c": {RESTClientCert: true}}
	if want, known := everyMember(membersView{members: members, running: running, adverts: all}, restCert); !want || !known {
		t.Fatal("every member presents one, yet none is required")
	}
	oldImage := map[string]memberAdvert{"a": {RESTClientCert: true}, "b": {RESTClientCert: true}} // c advertises nothing
	if want, known := everyMember(membersView{members: members, running: running, adverts: oldImage}, restCert); want || !known {
		t.Fatal("required while a running member on an older image presents none")
	}
	if _, known := everyMember(membersView{members: nil, running: running, adverts: all}, restCert); known {
		t.Fatal("decided with no member read")
	}
}

func TestAMemberThatIsDownKeepsCertificatesRequired(t *testing.T) {
	members := []string{"a", "b", "c"}
	adverts := map[string]memberAdvert{"a": {RESTClientCert: true}, "b": {RESTClientCert: true}} // c's advert expired
	if want, known := everyMember(membersView{members: members, running: map[string]bool{"a": true, "b": true}, adverts: adverts}, restCert); !want || !known {
		t.Fatal("a member that is down dropped the certificate requirement")
	}
	if _, known := everyMember(membersView{members: members, running: map[string]bool{"x": true}, adverts: adverts}, restCert); known {
		t.Fatal("decided with no voting member running")
	}
}

func TestRenderedPatroniConfigPresentsTheMemberCertificate(t *testing.T) {
	out := filepath.Join(t.TempDir(), "patroni.yml")
	cfg := config.FromEnv()
	cfg.SSLEnabled = true
	cfg.EtcdHosts = "10.0.0.1:2379"
	if err := renderPatroniConfig(filepath.Join("..", "..", "patroni.yml.tpl"), out, cfg, "/usr/lib/postgresql/18/bin", "/data"); err != nil {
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
		if err := renderPatroniConfig(filepath.Join("..", "..", "patroni.yml.tpl"), out, cfg, "/usr/lib/postgresql/18/bin", dataDir); err != nil {
			t.Fatal(err)
		}
		b, _ := os.ReadFile(out)
		if got := strings.Contains(string(b), "  parameters:\n    archive_mode: 'off'\n"); got != want {
			t.Fatalf("%s: archive_mode off rendered=%v, want %v", dataDir, got, want)
		}
	}
}

func TestAnAdvertOutlivesTheMembersPatroniKey(t *testing.T) {
	for _, c := range []config.Config{{PatroniTTL: 30, UpdateIntervalSeconds: 5}, {PatroniTTL: 20, UpdateIntervalSeconds: 30}} {
		cfg := c
		if got := advertTTL(&cfg); got <= cfg.PatroniTTL+cfg.UpdateIntervalSeconds {
			t.Fatalf("advert TTL %d s does not outlive a Patroni key of %d s and a %d s cycle", got, cfg.PatroniTTL, cfg.UpdateIntervalSeconds)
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
		if err := renderPatroniConfig(filepath.Join("..", "..", "patroni.yml.tpl"), out, cfg, "/usr/lib/postgresql/18/bin", "/data"); err != nil {
			t.Fatal(err)
		}
		b, _ := os.ReadFile(out)
		if !strings.Contains(string(b), "\n"+want) {
			t.Errorf("%d members: want %q, rendered %q", strings.Count(hosts, ",")+1, want, grepLine(string(b), "thread_pool_size"))
		}
	}
}
