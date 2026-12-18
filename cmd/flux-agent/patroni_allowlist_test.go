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
	before := "restapi:\n  allowlist: ['127.0.0.1', '10.0.0.1']\n  allowlist_include_members: true\netcd3:\n  hosts: 127.0.0.1:2379\n"
	if err := os.WriteFile(path, []byte(before), 0o644); err != nil {
		t.Fatal(err)
	}
	updatePatroniYAMLMembers(path, "127.0.0.1:2379", "['127.0.0.1', '10.0.0.9']")
	b, _ := os.ReadFile(path)
	if !strings.Contains(string(b), "  allowlist: ['127.0.0.1', '10.0.0.9']\n  allowlist_include_members: true\n") {
		t.Fatalf("allowlist not rewritten:\n%s", b)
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
