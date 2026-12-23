package etcdboot

import (
	"bytes"
	"context"
	"fmt"
	"os/exec"
	"reflect"
	"testing"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	"github.com/RunOnFlux/flux-pg-cluster/internal/placement"
)

// startEtcdPair runs two etcd members of one cluster with the arguments the
// agent builds and returns their client endpoints once both serve.
func startEtcdPair(t *testing.T, etcd string) [2]string {
	t.Helper()
	ports := freePorts(t, 4)
	initial := fmt.Sprintf("node-a=http://127.0.0.1:%d,node-b=http://127.0.0.1:%d", ports[1], ports[3])
	var endpoints [2]string
	for i, name := range []string{"node-a", "node-b"} {
		client, peer := ports[2*i], ports[2*i+1]
		cfg := &config.Config{MemberName: name, MemberAddress: "127.0.0.1", EtcdClientPort: client, HostEtcdClientPort: client,
			EtcdPeerPort: peer, HostEtcdPeerPort: peer, EtcdInitialCluster: initial}
		cmd := exec.Command(etcd, buildEtcdArgs(cfg, t.TempDir(), "leader-test", "new", false, nil)...)
		var logs bytes.Buffer
		cmd.Stdout, cmd.Stderr = &logs, &logs
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			if t.Failed() {
				t.Logf("%s output:\n%s", name, logs.String())
			}
		})
		endpoints[i] = fmt.Sprintf("http://127.0.0.1:%d", client)
	}
	etcdctl, _ := exec.LookPath("etcdctl")
	deadline := time.Now().Add(30 * time.Second)
	for _, ep := range endpoints {
		for {
			if _, err := etcdctlRun(etcdctl, ep, "endpoint", "health"); err == nil {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("etcd at %s did not become healthy within 30 s", ep)
			}
			time.Sleep(200 * time.Millisecond)
		}
	}
	return endpoints
}

func TestEtcdFollowersAreMembersThatNameThisLeader(t *testing.T) {
	etcd, _ := etcdBinaries(t)
	endpoints := startEtcdPair(t, etcd)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	st, err := etcdmgr.New(endpoints[0], nil).Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	members, err := etcdmgr.New(endpoints[0], nil).MemberList(ctx)
	if err != nil || len(members) != 2 {
		t.Fatalf("member list %v: %v", members, err)
	}
	var leader, follower etcdmgr.Member
	for _, m := range members {
		if m.ID == st.LeaderID {
			leader = m
		} else {
			follower = m
		}
	}
	if leader.ID == "" || follower.ID == "" {
		t.Fatalf("no leader %q among %v", st.LeaderID, members)
	}
	cfg := &config.Config{}
	asLeader := etcdmgr.Status{MemberID: leader.ID, LeaderID: leader.ID}

	if got := placement.EtcdFollowers(ctx, cfg, asLeader, members); !reflect.DeepEqual(got, map[string]bool{follower.ID: true}) {
		t.Fatalf("followers %v, want only %s", got, follower.ID)
	}
	asFollower := etcdmgr.Status{MemberID: follower.ID, LeaderID: leader.ID}
	if got := placement.EtcdFollowers(ctx, cfg, asFollower, members); len(got) != 0 {
		t.Fatalf("followers of a member that does not lead: %v", got)
	}
	// A member whose listed endpoint answers as another member.
	misplaced := []etcdmgr.Member{leader, {ID: follower.ID, Name: follower.Name, ClientURLs: leader.ClientURLs}}
	if got := placement.EtcdFollowers(ctx, cfg, asLeader, misplaced); len(got) != 0 {
		t.Fatalf("followers %v from an endpoint answering as another member", got)
	}
	// A member that does not answer: the killed primary's.
	dead := []etcdmgr.Member{leader, {ID: "deadbeef", Name: "node-c",
		ClientURLs: fmt.Sprintf("http://127.0.0.1:%d", freePort(t))}}
	start := time.Now()
	if got := placement.EtcdFollowers(ctx, cfg, asLeader, dead); len(got) != 0 {
		t.Fatalf("followers %v include a member that does not answer", got)
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Fatalf("asking a member that does not answer took %s", took)
	}
}
