package etcdboot

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	"github.com/RunOnFlux/flux-pg-cluster/internal/files"
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
)

// realMember is a member's etcd as the agent starts it. The members share the
// address 127.0.0.1 and differ in their ports.
type realMember struct {
	t    *testing.T
	bin  string
	cfg  *config.Config
	dir  string
	cmd  *exec.Cmd
	logs bytes.Buffer
}

func newRealMember(t *testing.T, bin, name string) *realMember {
	ports := freePorts(t, 2)
	m := &realMember{t: t, bin: bin, dir: t.TempDir(), cfg: &config.Config{MemberName: name, MemberAddress: "127.0.0.1",
		EtcdClientPort: ports[0], HostEtcdClientPort: ports[0], EtcdPeerPort: ports[1], HostEtcdPeerPort: ports[1]}}
	t.Cleanup(m.kill)
	return m
}

func (m *realMember) entry() string {
	return fmt.Sprintf("%s=http://127.0.0.1:%d", m.cfg.MemberName, m.cfg.EtcdPeerPort)
}

func (m *realMember) start(state string, initial ...string) {
	m.t.Helper()
	m.cfg.EtcdInitialCluster = strings.Join(initial, ",")
	m.logs.Reset()
	m.cmd = exec.Command(m.bin, buildEtcdArgs(m.cfg, m.dir, "learner-test", state, nil)...)
	m.cmd.Stdout, m.cmd.Stderr = &m.logs, &m.logs
	if err := m.cmd.Start(); err != nil {
		m.t.Fatal(err)
	}
}

func (m *realMember) kill() {
	if m.cmd != nil {
		_ = m.cmd.Process.Kill()
		_ = m.cmd.Wait()
		m.cmd = nil
	}
}

func (m *realMember) ctl(args ...string) error {
	etcdctl, _ := exec.LookPath("etcdctl")
	_, err := etcdctlRun(etcdctl, fmt.Sprintf("http://127.0.0.1:%d", m.cfg.EtcdClientPort), args...)
	return err
}

func until(t *testing.T, what string, check func() bool) {
	t.Helper()
	for deadline := time.Now().Add(30 * time.Second); !check(); time.Sleep(100 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("not within 30 s: %s", what)
		}
	}
}

// voterAndLearner runs a cluster of one voter that a second member has joined
// as a learner, which holds all of the voter's state.
func voterAndLearner(t *testing.T) (voter, learner *realMember) {
	t.Helper()
	bin, _ := etcdBinaries(t)
	voter, learner = newRealMember(t, bin, "node-a"), newRealMember(t, bin, "node-b")
	voter.start("new", voter.entry())
	until(t, "the voter serves", func() bool { return voter.ctl("endpoint", "health") == nil })
	if err := voter.ctl("put", "/kept", "1"); err != nil {
		t.Fatal(err)
	}
	if err := voter.ctl("member", "add", "node-b", "--learner", "--peer-urls="+strings.TrimPrefix(learner.entry(), "node-b=")); err != nil {
		t.Fatal(err)
	}
	learner.start("existing", voter.entry(), learner.entry())
	until(t, "the learner knows itself as one", func() bool {
		self := ownEntry(learner)
		return self != nil && self.IsLearner && self.Name == "node-b"
	})
	return voter, learner
}

func ownEntry(m *realMember) *etcdmgr.Member {
	members, err := member.OwnEtcdMembers(m.cfg)
	if err != nil {
		return nil
	}
	return member.OwnEtcdEntry(m.cfg, members)
}

func voterNames(m *realMember) []string {
	members, _ := member.OwnEtcdMembers(m.cfg)
	names := []string{}
	for _, one := range members {
		if !one.IsLearner {
			names = append(names, one.Name)
		}
	}
	slices.Sort(names)
	return names
}

func TestALearnerWithoutItsVoterStillSaysWhoVotes(t *testing.T) {
	voter, learner := voterAndLearner(t)
	voter.kill()
	if got := voterNames(learner); !reflect.DeepEqual(got, []string{"node-a"}) {
		t.Fatalf("the running learner names %v as voters", got)
	}
	learner.kill()
	if _, err := member.OwnEtcdMembers(learner.cfg); err == nil {
		t.Fatal("an etcd that does not run said who votes")
	}
	learner.start("existing", voter.entry(), learner.entry())
	until(t, "a learner started without any voter says who votes", func() bool {
		return reflect.DeepEqual(voterNames(learner), []string{"node-a"})
	})
	// Such an etcd serves no client, so whether it runs is not asked there.
	if member.EtcdHealthReachable(fmt.Sprintf("http://127.0.0.1:%d", learner.cfg.EtcdClientPort), learner.cfg) {
		t.Fatal("an etcd without a quorum since its start answers clients: its peer port need not be asked")
	}
}

func TestALearnerGetsItsVoteByAskingForIt(t *testing.T) {
	voter, learner := voterAndLearner(t)
	// The members differ in their ports here, so the voter is asked at its own.
	asked := *learner.cfg
	asked.HostEtcdClientPort = voter.cfg.EtcdClientPort
	until(t, "the learner votes", func() bool {
		members, err := member.OwnEtcdMembers(learner.cfg)
		if err != nil {
			return false
		}
		self := member.OwnEtcdEntry(learner.cfg, members)
		if self != nil && self.IsLearner {
			_ = askForVote(&asked, members, self.ID)
		}
		return self != nil && !self.IsLearner
	})
}

// What is left of a lost quorum forms etcd anew and keeps the cluster's keys,
// whether it voted or not.
func TestEtcdIsFormedAnewFromTheKeysAMemberHolds(t *testing.T) {
	if _, err := exec.LookPath("etcdutl"); err != nil {
		if os.Getenv("REQUIRE_ETCD") != "" {
			t.Fatal(err)
		}
		t.Skip("etcdutl is not on PATH")
	}
	for _, left := range []string{"learner", "voter"} {
		t.Run(left, func(t *testing.T) {
			voter, learner := voterAndLearner(t)
			m := map[string]*realMember{"learner": learner, "voter": voter}[left]
			before := ownEntry(m).ID
			voter.kill()
			learner.kill()
			beside := filepath.Join(m.dir, filepath.Base(paths.PlacementCohort))
			if err := os.WriteFile(beside, []byte("{}"), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := FormFromOwnKeys(m.cfg, m.dir); err != nil {
				t.Fatal(err)
			}
			if !files.Exists(beside) {
				t.Fatal("what the agent keeps beside etcd's state is gone")
			}
			m.start("existing", m.entry())
			until(t, "the member serves alone", func() bool { return m.ctl("endpoint", "health") == nil })
			if self := ownEntry(m); self == nil || self.IsLearner || self.ID == before || !reflect.DeepEqual(voterNames(m), []string{m.cfg.MemberName}) {
				t.Fatalf("not a new cluster of one voter: %+v, voters %v", self, voterNames(m))
			}
			etcdctl, _ := exec.LookPath("etcdctl")
			if got, err := etcdctlRun(etcdctl, fmt.Sprintf("http://127.0.0.1:%d", m.cfg.EtcdClientPort), "get", "/kept", "--print-value-only"); err != nil || got != "1" {
				t.Fatalf("the cluster's keys are lost: %q %v", got, err)
			}
		})
	}
}

// A member that joins while the quorum is being lost receives nothing. Its etcd
// lists the members it was started with, all of them as voters, itself too.
func TestAMemberThatHasReceivedNothingDoesNotSayWhoVotes(t *testing.T) {
	bin, _ := etcdBinaries(t)
	a, b, c := newRealMember(t, bin, "node-a"), newRealMember(t, bin, "node-b"), newRealMember(t, bin, "node-c")
	a.start("new", a.entry(), b.entry())
	b.start("new", a.entry(), b.entry())
	until(t, "both voters serve", func() bool { return a.ctl("endpoint", "health") == nil && b.ctl("endpoint", "health") == nil })
	// etcd refuses a change of members until the voters have been connected for some seconds.
	until(t, "the member is added", func() bool {
		return a.ctl("member", "add", "node-c", "--learner", "--peer-urls="+strings.TrimPrefix(c.entry(), "node-c=")) == nil
	})
	b.kill()
	c.start("existing", a.entry(), b.entry(), c.entry())
	var listed []etcdmgr.Member
	until(t, "the member that joined answers", func() bool {
		var err error
		listed, err = member.OwnEtcdMembers(c.cfg)
		return err == nil && len(listed) == 3
	})
	if self := member.OwnEtcdEntry(c.cfg, listed); self == nil || self.IsLearner {
		t.Fatalf("it lists itself as a learner: %+v; nothing needs to tell its list from one it applied", listed)
	}
	if member.Applied(listed) {
		t.Fatalf("a list from its start is taken for one it applied: %+v", listed)
	}
	kept, err := member.OwnEtcdMembers(a.cfg)
	if err != nil || !member.Applied(kept) || !reflect.DeepEqual(voterNames(a), []string{"node-a", "node-b"}) {
		t.Fatalf("the voter that is left: %+v %v", kept, err)
	}
	c.kill()
	if err := FormFromOwnKeys(c.cfg, c.dir); err != nil {
		t.Fatalf("a member that received nothing cannot form etcd: %v", err)
	}
	c.start("existing", c.entry())
	until(t, "it serves alone", func() bool { return c.ctl("endpoint", "health") == nil })
}
