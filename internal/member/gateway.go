package member

import (
	"encoding/binary"
	"encoding/hex"
	"net/netip"
	"os"
	"strings"
)

// routeTable is the kernel's IPv4 routes. Tests point it elsewhere.
var routeTable = "/proc/net/route"

// Gateway is the address of the network this container is on: its default
// route. Docker gives it to every connection that comes to a published port
// from the node itself, another app's containers included, so it is no address
// of the app's own network. The zero Addr when there is none.
func Gateway() netip.Addr {
	b, err := os.ReadFile(routeTable)
	if err != nil {
		return netip.Addr{}
	}
	for _, line := range strings.Split(string(b), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 8 || fields[1] != "00000000" || fields[7] != "00000000" {
			continue
		}
		raw, err := hex.DecodeString(fields[2]) // in the machine's byte order, little-endian on every one we run on
		if err != nil || len(raw) != 4 || binary.LittleEndian.Uint32(raw) == 0 {
			continue
		}
		return netip.AddrFrom4([4]byte{raw[3], raw[2], raw[1], raw[0]})
	}
	return netip.Addr{}
}
