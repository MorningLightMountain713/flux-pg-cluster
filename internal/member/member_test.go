package member

import (
	"slices"
	"strings"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
)

func TestEtcdIsAskedWithTheClustersCertificatesOnlyUnderTLS(t *testing.T) {
	if got := EtcdTLS(&config.Config{}); got != nil {
		t.Fatalf("without TLS: %v", got)
	}
	got := strings.Join(EtcdTLS(&config.Config{TLSEnabled: true}), " ")
	want := "--cert=/etc/ssl/cluster/etcd/client.crt --key=/etc/ssl/cluster/etcd/client.key --cacert=/etc/ssl/cluster/ca/ca.crt"
	if got != want {
		t.Fatalf("with TLS: %s", got)
	}
}

func TestEveryMemberThatVotesIsCountedStartedOrNot(t *testing.T) {
	members, err := parsePeerMembers([]byte(`[
		{"id":97720233366875379,"peerURLs":["https://192.0.2.11:12380"],"name":"node-b","clientURLs":["https://192.0.2.11:12379"]},
		{"id":5080924121857780774,"peerURLs":["https://192.0.2.10:12380"],"name":""},
		{"id":5636400006761185489,"peerURLs":["https://192.0.2.12:12380"],"isLearner":true,"name":"node-c","clientURLs":["https://192.0.2.12:12379"]}]`))
	if err != nil {
		t.Fatal(err)
	}
	if got := VotingIPs(members); !slices.Equal(got, []string{"192.0.2.10", "192.0.2.11"}) {
		t.Fatalf("voters %v", got)
	}
	if members[0].ID != "15b2c08d5336cf3" {
		t.Fatalf("ID %s is not in the form etcdctl takes", members[0].ID)
	}
	cfg := &config.Config{TLSEnabled: true, MemberAddress: "192.0.2.12", HostEtcdPeerPort: 12380}
	if self := OwnEtcdEntry(cfg, members); self == nil || !self.IsLearner {
		t.Fatalf("this member's own entry: %+v", self)
	}
	if !Applied(members) || Applied(members[1:2]) || Applied(nil) {
		t.Fatal("a list with a published client address is applied, one without is not")
	}
	for _, bad := range []string{`{}`, `[{"name":"x"}]`, `404 page not found`} {
		if _, err := parsePeerMembers([]byte(bad)); err == nil {
			t.Errorf("%s was taken for a membership", bad)
		}
	}
}
