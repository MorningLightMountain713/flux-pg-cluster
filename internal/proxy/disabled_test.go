package proxy

import (
	"context"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/identity"
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
	"github.com/RunOnFlux/flux-pg-cluster/internal/testkit"
)

func TestADisabledProxyAnswersMembersAndRefusesClients(t *testing.T) {
	cfg := testkit.BootstrapTestConfig()
	cfg.ProxyEnabled, cfg.MemberAddress, cfg.MemberName = false, "127.0.0.1", member.NodeNameFromIP("127.0.0.1")
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cfg.HostProxyPort = listener.Addr().(*net.TCPAddr).Port
	ctx, stop := context.WithTimeout(context.Background(), time.Minute)
	defer stop()
	done := make(chan struct{})
	go func() { serveProxy(ctx, listener, cfg, 5432); close(done) }()

	if id, err := identity.ProbePeerIdentity(ctx, cfg, cfg.MemberAddress); err != nil || id.NodeName != cfg.MemberName {
		t.Fatalf("identity %q, %v", id.NodeName, err)
	}

	client, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if _, err := client.Write(pgPacket(196608, []byte("user\x00postgres\x00\x00"))); err != nil {
		t.Fatal(err)
	}
	reply, err := io.ReadAll(client)
	if err != nil || !strings.Contains(string(reply), "C57P03\x00") || !strings.Contains(string(reply), "PROXY_ENABLED=false") {
		t.Fatalf("a client was answered %q, %v", reply, err)
	}

	stop()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("it did not end with its context")
	}
}
