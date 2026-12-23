package identity

import (
	"fmt"

	"github.com/RunOnFlux/flux-pg-cluster/internal/pg"
)

// selectNewest is the copy a recovery starts the cluster from: on the highest
// timeline, whose promotion needed a holder of every acknowledged write, the
// primary, which wrote all of it, or else the replica with the furthest WAL.
func selectNewest(copies []peerIdentityResult) (recoveryAuthority, bool, string) {
	refused := func(format string, args ...any) (recoveryAuthority, bool, string) {
		return recoveryAuthority{}, false, fmt.Sprintf(format, args...)
	}
	var best peerIdentityResult
	var at pg.Position
	for _, node := range copies {
		p := node.Identity
		if p.PostgresSystemIdentifier != copies[0].Identity.PostgresSystemIdentifier {
			return refused("PostgreSQL system IDs disagree: nodes %s and %s", copies[0].IP, node.IP)
		}
		if p.PostgresDurableRole != "primary" && p.PostgresDurableRole != "replica" {
			return refused("node %s has PostgreSQL data but durable role %q is ambiguous", node.IP, p.PostgresDurableRole)
		}
		lsn, err := pg.ParseLSN(p.PostgresWALPosition)
		if err != nil || lsn == 0 || p.PostgresTimeline == 0 {
			return refused("node %s has no readable durable WAL position", node.IP)
		}
		pos := pg.Position{Timeline: p.PostgresTimeline, LSN: lsn}
		leads, bestLeads := p.PostgresDurableRole == "primary", best.Identity.PostgresDurableRole == "primary"
		newer := false
		switch {
		case best.IP == "" || pos.Timeline != at.Timeline:
			newer = pos.Timeline > at.Timeline
		case leads && bestLeads:
			// Refused below if this timeline turns out to be the newest.
			best.Err = fmt.Errorf("multiple durable primary candidates on timeline %d: %s and %s", at.Timeline, best.IP, node.IP)
		case leads != bestLeads:
			newer = leads
		default:
			newer = pos.LSN > at.LSN || pos.LSN == at.LSN && p.NodeName < best.Identity.NodeName
		}
		if newer {
			best, at = node, pos
		}
	}
	if best.Err != nil {
		return refused("%v", best.Err)
	}
	return recoveryAuthority{IP: best.IP, NodeName: best.Identity.NodeName, SystemID: best.Identity.PostgresSystemIdentifier}, true,
		fmt.Sprintf("of %d copies %s holds the newest data: %s, timeline %d LSN %s",
			len(copies), best.Identity.NodeName, best.Identity.PostgresDurableRole, at.Timeline, at.LSN.String())
}
