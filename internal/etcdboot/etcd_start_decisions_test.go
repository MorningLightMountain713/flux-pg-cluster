package etcdboot

import "testing"

func TestEtcdDataIsStartedUnlessAPeerAnswersAndDoesNotListThisMember(t *testing.T) {
	for _, c := range []struct {
		reachable, knowsUs bool
		want               existingDataAction
		why                string
	}{
		{true, true, startExistingData, "live peer confirms this member — preserving local etcd data"},
		{true, false, archiveAndRejoin, "live peer does not recognize this member — archiving local etcd data for an identity-checked rejoin"},
		{false, false, startExistingData, "no peers reachable — preserving and starting existing etcd state"},
		{false, true, startExistingData, "no peers reachable — preserving and starting existing etcd state"},
	} {
		got, why := decideExistingData(c.reachable, c.knowsUs)
		if got != c.want || why != c.why {
			t.Errorf("a peer answers %v, lists this member %v: %v %q, want %v %q", c.reachable, c.knowsUs, got, why, c.want, c.why)
		}
	}
}

func TestAFailedJoinFormsNothingBeforeEveryRefusalIsPassed(t *testing.T) {
	asked := 0
	may := func(answer bool) func() bool { return func() bool { asked++; return answer } }
	for _, c := range []struct {
		splitBrain, forcedWithData, mayEvaluate bool
		want                                    failedJoinAction
		asks                                    int
	}{
		{true, true, true, refuseSplitBrain, 0},
		{true, false, true, refuseSplitBrain, 0},
		{false, true, true, refuseAfterArchive, 0},
		{false, false, false, giveUpAsNonCandidate, 1},
		{false, false, true, evaluateBootstrap, 1},
	} {
		asked = 0
		got := decideAfterFailedJoin(c.splitBrain, c.forcedWithData, may(c.mayEvaluate))
		if got != c.want || asked != c.asks {
			t.Errorf("split-brain risk %v, rejoin forced with data %v, may evaluate %v: %v after %d looks at the data, want %v after %d",
				c.splitBrain, c.forcedWithData, c.mayEvaluate, got, asked, c.want, c.asks)
		}
	}
}
