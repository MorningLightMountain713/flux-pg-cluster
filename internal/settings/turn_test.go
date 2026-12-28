package settings

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
)

func TestAMemberIsPreferredWhileAnotherHasItsTurnToCome(t *testing.T) {
	mine := Runs{What: "update-2/agent", Since: 1000}
	runs := func(what string, since int64) MemberAdvert {
		return MemberAdvert{Runs: &Runs{What: what, Since: since}}
	}
	for _, c := range []struct {
		name   string
		mine   Runs
		others map[string]MemberAdvert
		want   int
	}{
		{"another still runs the update before", mine, map[string]MemberAdvert{"b": runs("update-2/agent", 900), "c": runs("update-1/agent", 500)}, PriorityHadTurn},
		{"another runs an earlier image", mine, map[string]MemberAdvert{"b": {Version: "1.0.0"}}, PriorityHadTurn},
		{"all run the same", mine, map[string]MemberAdvert{"b": runs("update-2/agent", 900), "c": runs("update-2/agent", 500)}, PriorityUsual},
		{"this member's turn is to come", Runs{What: "update-1/agent", Since: 500}, map[string]MemberAdvert{"b": runs("update-2/agent", 900)}, PriorityUsual},
		{"another does not know what it runs", mine, map[string]MemberAdvert{"b": runs("", 500)}, PriorityUsual},
		{"this member does not know what it runs", Runs{Since: 1000}, map[string]MemberAdvert{"b": runs("update-1/agent", 500), "c": {}}, PriorityUsual},
		{"no other advertises", mine, nil, PriorityUsual},
	} {
		if got := failoverPriority(c.mine, c.others); got != c.want {
			t.Errorf("%s: %d, want %d", c.name, got, c.want)
		}
	}
}

func TestAContainerKeepsWhatItWasCreatedFor(t *testing.T) {
	was := paths.ContainerRuns
	t.Cleanup(func() { paths.ContainerRuns = was })
	paths.ContainerRuns = filepath.Join(t.TempDir(), "made", "runs.json")
	if got := *ContainerRuns(); got != (Runs{}) {
		t.Fatalf("nothing noted yet: %+v", got)
	}
	RecordContainerRuns(func() (string, error) { return "update-1", nil })
	first := *ContainerRuns()
	if !strings.HasPrefix(first.What, "update-1/") || len(first.What) != len("update-1/")+16 || first.Since == 0 {
		t.Fatalf("noted %+v", first)
	}
	RecordContainerRuns(func() (string, error) { return "update-2", nil }) // started again after the specification changed
	if got := *ContainerRuns(); got != first {
		t.Fatalf("a second start changed %+v to %+v", first, got)
	}
}

func TestAnUnreadSpecificationIsNotReadLater(t *testing.T) {
	was := paths.ContainerRuns
	t.Cleanup(func() { paths.ContainerRuns = was })
	paths.ContainerRuns = filepath.Join(t.TempDir(), "runs.json")
	RecordContainerRuns(func() (string, error) { return "", errors.New("no answer") })
	RecordContainerRuns(func() (string, error) { return "update-2", nil })
	if got := *ContainerRuns(); got.What != "" || got.Since == 0 {
		b, _ := os.ReadFile(paths.ContainerRuns)
		t.Fatalf("noted %s", b)
	}
}
