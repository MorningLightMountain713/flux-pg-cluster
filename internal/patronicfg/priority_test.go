package patronicfg

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/testkit"
)

func TestTheFailoverPriorityIsSetInARenderedConfiguration(t *testing.T) {
	out := filepath.Join(t.TempDir(), "patroni.yml")
	if err := RenderPatroniConfig("../../patroni.yml.tpl", out, testkit.RecoveryTestConfig(), "/usr/lib/postgresql/18/bin", "/data"); err != nil {
		t.Fatal(err)
	}
	read := func() string {
		b, err := os.ReadFile(out)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	usual := read()
	if !strings.Contains(usual, "\n  failover_priority: 1\n") || strings.Contains(usual, "nofailover") {
		t.Fatal("a rendered configuration has not Patroni's usual priority, by one tag")
	}
	for _, step := range []struct {
		priority int
		changed  bool
	}{{1, false}, {2, true}, {2, false}, {1, true}} {
		changed, err := SetFailoverPriority(out, step.priority)
		if err != nil || changed != step.changed {
			t.Fatalf("to %d: changed %v, %v", step.priority, changed, err)
		}
	}
	if read() != usual {
		t.Fatal("something else than the priority changed")
	}
	if err := os.WriteFile(out, []byte("tags:\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := SetFailoverPriority(out, 2); err == nil {
		t.Fatal("a configuration without the tag was taken for one with it")
	}
}
