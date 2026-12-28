package proxy

import (
	"io"
	"net"
	"net/netip"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/access"
	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
)

func TestTheProxyHoldsItsClientsToTheClustersAccess(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	from := func(ip string) net.Addr { return net.TCPAddrFromAddrPort(netip.MustParseAddrPort(ip + ":40000")) }
	for mode, wants := range map[string]map[string]bool{
		"members": {"127.0.0.1": true, "192.0.2.1": false, "203.0.113.5": false, "203.0.113.9": true},
		"any":     {"127.0.0.1": true, "192.0.2.1": true, "203.0.113.5": true, "203.0.113.9": true},
	} {
		a := newProxyAccess()
		a.dataDir = t.TempDir
		a.load = func() (*config.Config, error) {
			return &config.Config{TLSEnabled: true, ClientAccess: mode, EtcdVoters: "192.0.2.1", ClientAddresses: "203.0.113.9"}, nil
		}
		var stored []string
		a.store = func(_ *config.Config, kept []access.OutsideLogin) {
			stored = nil
			for _, l := range kept {
				stored = append(stored, l.Address)
			}
		}
		for ip, want := range wants {
			if got := a.admits(from(ip), true, now); got != want {
				t.Errorf("CLIENT_ACCESS=%s, %s over TLS: admitted %v", mode, ip, got)
			}
		}
		if got := a.admits(from("192.0.2.1"), false, now); got != (mode == "any") {
			t.Errorf("CLIENT_ACCESS=%s, a member's address without TLS: admitted %v", mode, got)
		}
		var seen []string
		for _, l := range a.outside.List() {
			seen = append(seen, l.Address)
		}
		sort.Strings(seen)
		if want := map[string]string{"members": "", "any": "192.0.2.1 192.0.2.1 203.0.113.5"}[mode]; strings.Join(seen, " ") != want {
			t.Errorf("CLIENT_ACCESS=%s: reported %v, want %s", mode, seen, want)
		}
		sort.Strings(stored)
		if strings.Join(stored, " ") != strings.Join(seen, " ") {
			t.Errorf("CLIENT_ACCESS=%s: kept in etcd %v, reported %v", mode, stored, seen)
		}
	}
	a := newProxyAccess()
	a.load = func() (*config.Config, error) { return nil, os.ErrNotExist }
	if a.admits(from("203.0.113.5"), true, now) {
		t.Error("a proxy that does not know the cluster's setting let an outsider in")
	}
}

func TestAnOutsiderIsToldAtTheProxyAndNothingReachesThePrimary(t *testing.T) {
	ca := newTestCA(t)
	p := startPrimary(t, ca.server(t))
	held := newProxyAccess()
	held.dataDir = t.TempDir
	held.load = func() (*config.Config, error) {
		return &config.Config{TLSEnabled: true, ClientAccess: access.AccessMembers}, nil
	}
	client, proxySide := net.Pipe()
	defer client.Close()
	outside := addressedConn{proxySide, net.TCPAddrFromAddrPort(netip.MustParseAddrPort("203.0.113.5:40000"))}
	go handleProxyConn(outside, p.addr, &config.Config{TLSEnabled: true, ProxyEnabled: true}, 0, held, &tunnelCount{})
	_ = client.SetDeadline(time.Now().Add(10 * time.Second))
	go func() { _, _ = client.Write(startupMessage) }()
	if answer, _ := io.ReadAll(client); !strings.Contains(string(answer), "may not log in") {
		t.Fatalf("the outsider was told %q", answer)
	}
	select {
	case got := <-p.first:
		t.Fatalf("the primary got %q", got)
	default:
	}
}

// addressedConn is a connection from remote.
type addressedConn struct {
	net.Conn
	remote net.Addr
}

func (c addressedConn) RemoteAddr() net.Addr { return c.remote }
