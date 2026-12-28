package member

import (
	"net/netip"
	"os"
	"path/filepath"
	"testing"
)

func TestTheGatewayIsTheDefaultRoutes(t *testing.T) {
	keep := routeTable
	t.Cleanup(func() { routeTable = keep })
	head := "Iface\tDestination\tGateway \tFlags\tRefCnt\tUse\tMetric\tMask\t\tMTU\tWindow\tIRTT\n"
	own := "eth0\t000217AC\t00000000\t0001\t0\t0\t0\t00FFFFFF\t0\t0\t0\n"
	for name, c := range map[string]struct {
		table string
		want  netip.Addr
	}{
		"a container on a node": {head + own + "eth0\t00000000\t010217AC\t0003\t0\t0\t0\t00000000\t0\t0\t0\n", netip.MustParseAddr("172.23.2.1")},
		"another route first": {head + "eth0\t0000000A\t020217AC\t0003\t0\t0\t0\t00000000\t0\t0\t0\n" +
			"eth0\t00000000\t010217AC\t0003\t0\t0\t0\t00000000\t0\t0\t0\n", netip.MustParseAddr("172.23.2.1")},
		"no default route":     {head + own, netip.Addr{}},
		"a route by interface": {head + "eth0\t00000000\t00000000\t0001\t0\t0\t0\t00000000\t0\t0\t0\n", netip.Addr{}},
		"half the addresses":   {head + "eth0\t00000000\t010217AC\t0003\t0\t0\t0\t00000080\t0\t0\t0\n", netip.Addr{}},
	} {
		routeTable = filepath.Join(t.TempDir(), "route")
		if err := os.WriteFile(routeTable, []byte(c.table), 0o600); err != nil {
			t.Fatal(err)
		}
		if got := Gateway(); got != c.want {
			t.Errorf("%s: %v, want %v", name, got, c.want)
		}
	}
	routeTable = filepath.Join(t.TempDir(), "none")
	if Gateway().IsValid() {
		t.Error("a gateway without a route table")
	}
}
