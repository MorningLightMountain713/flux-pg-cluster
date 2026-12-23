package move

import (
	"strings"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/identity"
	"github.com/RunOnFlux/flux-pg-cluster/internal/testkit"
)

func TestACopyIsRefusedUnlessTheSourceCanBeCopiedHere(t *testing.T) {
	src := sourceFacts{Primary: true, SystemID: testkit.TestSystemID, Major: "15",
		Version: "PostgreSQL 15.12 on x86_64-pc-linux-gnu", Bytes: 10 << 30}
	here := localFacts{Major: "15", Arch: "amd64", FreeBytes: 20 << 30}
	if reason := moveCloneRefusal(src, here, ""); reason != "" {
		t.Fatalf("a copy that fits was refused: %s", reason)
	}
	if reason := moveCloneRefusal(src, here, testkit.TestSystemID); reason != "" {
		t.Fatalf("a copy of the pinned cluster was refused: %s", reason)
	}
	cases := map[string]func(*sourceFacts, *localFacts, *string){
		"pinned":       func(s *sourceFacts, l *localFacts, pin *string) { *pin = "7658016226426190000" },
		"major":        func(s *sourceFacts, l *localFacts, pin *string) { l.Major = "18" },
		"architecture": func(s *sourceFacts, l *localFacts, pin *string) { l.Arch = "arm64" },
		"space":        func(s *sourceFacts, l *localFacts, pin *string) { l.FreeBytes = 11 << 30 },
		"primary":      func(s *sourceFacts, l *localFacts, pin *string) { s.Primary = false },
	}
	for name, change := range cases {
		s, l, pin := src, here, ""
		change(&s, &l, &pin)
		if reason := moveCloneRefusal(s, l, pin); !strings.Contains(reason, name) {
			t.Errorf("%s: refusal %q", name, reason)
		}
	}
	arm := src
	arm.Version = "PostgreSQL 15.12 on aarch64-unknown-linux-gnu"
	if reason := moveCloneRefusal(arm, localFacts{Major: "15", Arch: "arm64", FreeBytes: 20 << 30}, ""); reason != "" {
		t.Fatalf("arm64 to arm64 was refused: %s", reason)
	}
}

func TestTheSourcesFactsAreReadFromOneRow(t *testing.T) {
	f, err := parseSourceFacts("primary|" + testkit.TestSystemID + "|150012|PostgreSQL 15.12 on x86_64-pc-linux-gnu, compiled by gcc|10737418240")
	if err != nil || !f.Primary || f.SystemID != testkit.TestSystemID || f.Major != "15" || f.Bytes != 10<<30 ||
		!strings.Contains(f.Version, "x86_64") {
		t.Fatalf("%+v %v", f, err)
	}
	if _, err := parseSourceFacts("f|x"); err == nil {
		t.Fatal("a short row must fail")
	}
	if g, err := parseSourceFacts("standby|" + testkit.TestSystemID + "|150012|x86_64|1"); err != nil || g.Primary {
		t.Fatalf("a standby row: %+v %v", g, err)
	}
	if _, err := parseSourceFacts("false|" + testkit.TestSystemID + "|150012|x86_64|1"); err == nil {
		t.Fatal("a row whose role is not named must fail, not read as a standby")
	}
}

func TestACopyTakesThisClustersIdentityAndKeepsTheSourcesLineage(t *testing.T) {
	cfg := testkit.BootstrapTestConfig()
	cfg.AppName, cfg.PatroniScope = "target", "target-scope"
	cfg.ClusterIPs = []string{"10.0.0.1", "10.0.0.2", "10.0.0.3"}
	dir := t.TempDir()
	if err := identity.StoreHistory(dir, identity.ClusterHistory{Version: 2, App: "source", Scope: "source-scope", SystemID: testkit.UpgradedSystemID,
		Members: []string{"192.0.2.1"}, Lineage: []string{testkit.TestSystemID}}); err != nil {
		t.Fatal(err)
	}
	if err := adoptMovedHistory(cfg, config.MoveSource{App: "source"}, dir, testkit.UpgradedSystemID); err != nil {
		t.Fatal(err)
	}
	h, err := identity.ReadHistory(dir)
	if err != nil {
		t.Fatal(err)
	}
	if h.App != "target" || h.Scope != "target-scope" || h.SystemID != testkit.UpgradedSystemID || h.MovedFrom != "source" ||
		len(h.Lineage) != 1 || h.Lineage[0] != testkit.TestSystemID || len(h.Members) != 3 || h.Version != 2 {
		t.Fatalf("history %+v", h)
	}
	cfg.ExpectedSystemID = testkit.TestSystemID // the pin from before the source's upgrade still names it
	if id, err := identity.ExpectedSystemIDAt(cfg, dir); err != nil || id != testkit.UpgradedSystemID {
		t.Fatalf("the moved copy is refused by its own guards: %q %v", id, err)
	}
}

func TestACloneFromTheSourceIsToldFromOneWithinTheCluster(t *testing.T) {
	src := []string{"192.0.2.1", "192.0.2.2", "192.0.2.3"}
	for conn, want := range map[string]bool{
		"dbname=postgres user=replicator host=192.0.2.2 port=31000 sslmode=verify-ca":                   true,
		"dbname=postgres host=192.0.2.1,192.0.2.2,192.0.2.3 port=31000 target_session_attrs=read-write": true,
		"postgresql://192.0.2.1,192.0.2.2:31000/postgres":                                               true,
		"dbname=postgres user=replicator host=10.0.0.13 port=5432 sslmode=verify-ca":                    false,
		"postgresql://replicator@10.0.0.13:5432/postgres":                                               false,
	} {
		if got := connectsToSource(conn, src); got != want {
			t.Errorf("%q: from the source %v, want %v", conn, got, want)
		}
	}
}
