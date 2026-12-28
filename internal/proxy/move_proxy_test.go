package proxy

import (
	"io"
	"net"
	"testing"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/move"
	"github.com/RunOnFlux/flux-pg-cluster/internal/testkit"
)

func TestAForwardedConnectionReachesTheTargetsPrimary(t *testing.T) {
	backend, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer backend.Close()
	got := make(chan string, 1)
	go func() {
		c, err := backend.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		b := make([]byte, 8)
		n, _ := io.ReadFull(c, b)
		got <- string(b[:n])
	}()
	client, proxySide := net.Pipe()
	go handleProxyConn(proxySide, backend.Addr().String(), &config.Config{MemberAddress: "10.0.0.1", ProxyEnabled: true}, 5432, newProxyAccess(), &tunnelCount{})
	_ = client.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := client.Write([]byte("STARTUP!")); err != nil {
		t.Fatal(err)
	}
	select {
	case s := <-got:
		if s != "STARTUP!" {
			t.Fatalf("the target received %q", s)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the forwarded connection never reached the target")
	}
	client.Close()
}

func TestOnlyAMovedClusterWithNoPrimaryOfItsOwnForwards(t *testing.T) {
	targetPrimaries := map[string]string{"192.0.2.5": testkit.TestSystemID}
	to := move.MovedTo{App: "pg-target", PGPort: 31000, APIPort: 31001}
	if got := forwardTarget(true, "", true, to, testkit.TestSystemID, targetPrimaries); got != "192.0.2.5:31000" {
		t.Fatalf("got %q", got)
	}
	if postgres, proxy, moved := movedPrimary("192.0.2.5:31000"); postgres != "192.0.2.5:31000" || proxy != "" || !moved {
		t.Fatalf("a target that gave no proxy port: %q %q %v", postgres, proxy, moved)
	}
	to.ProxyPort = 31003
	if postgres, proxy, moved := movedPrimary(forwardTarget(true, "", true, to, testkit.TestSystemID, targetPrimaries)); postgres != "192.0.2.5:31000" ||
		proxy != "192.0.2.5:31003" || !moved {
		t.Fatalf("got %q %q %v", postgres, proxy, moved)
	}
	if _, _, moved := movedPrimary("192.0.2.5"); moved {
		t.Fatal("this cluster's own primary is taken for a moved one")
	}
	cases := map[string]string{
		"own primary": forwardTarget(true, "10.0.0.1", true, to, testkit.TestSystemID, targetPrimaries),
		"no majority": forwardTarget(false, "", true, to, testkit.TestSystemID, targetPrimaries),
		"not moved":   forwardTarget(true, "", false, to, testkit.TestSystemID, targetPrimaries),
		"foreign":     forwardTarget(true, "", true, to, "7658016226426190000", targetPrimaries),
		"two":         forwardTarget(true, "", true, to, testkit.TestSystemID, map[string]string{"192.0.2.5": testkit.TestSystemID, "192.0.2.6": testkit.TestSystemID}),
	}
	for name, got := range cases {
		if got != "" {
			t.Errorf("%s: forwarded to %q", name, got)
		}
	}
}
