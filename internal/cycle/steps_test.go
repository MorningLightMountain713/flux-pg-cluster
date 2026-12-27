package cycle

import (
	"strings"
	"testing"
)

// The cycle's steps, their order and which of them wait for a quorum. A step
// that needs a quorum is marked q.
func TestTheCyclesStepsAndTheirOrder(t *testing.T) {
	want := []string{
		"desired members",
		"remember the membership",
		"find etcd",
		"quorum probe",
		"q major upgrade",
		"count cycles without quorum",
		"q record the cluster's ttl",
		"q Patroni's configuration",
		"q a move's stranded initialize key",
		"q a move's source members",
		"q follow the app this cluster moved to",
		"q a stuck replica",
		"q the timeline's first segment",
		"q etcd's leader off the primary",
		"q the REST API's certificate rule",
		"q who may log in",
		"q the data directory's layout",
		"q the roles' passwords",
		"q the primary's placement",
		"q Patroni's control-plane identity",
		"rejoin an etcd rebuilt without this member",
		"recover without quorum",
		"etcd's members",
		"q the placement cohort and etcd's voters",
		"remember the committed members",
		"q former members",
		"the initialize key",
		"remove absent members",
		"promote learners",
		"note an unsettled membership",
	}
	var got []string
	for _, s := range cycleSteps() {
		name := s.name
		if s.needs == withQuorum {
			name = "q " + name
		}
		got = append(got, name)
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("the cycle's steps are\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestACycleRunsItsStepsInOrderPassesOverWhatNeedsAQuorumAndEndsWhereAStepSays(t *testing.T) {
	var ran []string
	note := func(name string, end bool) func(*cycle) bool {
		return func(*cycle) bool { ran = append(ran, name); return end }
	}
	steps := func(quorum, endAtThird bool) []step {
		return []step{
			{"first", always, note("first", false)},
			{"probe", always, func(c *cycle) bool { ran = append(ran, "probe"); c.quorum = quorum; return false }},
			{"third", withQuorum, note("third", endAtThird)},
			{"fourth", always, note("fourth", false)},
			{"fifth", withQuorum, note("fifth", false)},
		}
	}
	for _, c := range []struct {
		quorum, end bool
		want        string
	}{
		{true, false, "first probe third fourth fifth"},
		{false, false, "first probe fourth"},
		{true, true, "first probe third"},
		{false, true, "first probe fourth"},
	} {
		ran = nil
		(&cycle{agent: &agent{}}).run(steps(c.quorum, c.end))
		if got := strings.Join(ran, " "); got != c.want {
			t.Errorf("quorum %v, the third step ends the cycle %v: ran %q, want %q", c.quorum, c.end, got, c.want)
		}
	}
}
