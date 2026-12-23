package identity

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	"github.com/RunOnFlux/flux-pg-cluster/internal/files"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
	"github.com/RunOnFlux/flux-pg-cluster/internal/pgdata"
)

type placementCohort struct {
	Protocol int      `json:"protocol"`
	Source   string   `json:"source"`
	App      string   `json:"app"`
	Scope    string   `json:"scope"`
	SystemID string   `json:"system_id"`
	Voters   []string `json:"voters"`
	Covered  []string `json:"covered"`
}

func readPlacementCohort(cfg *config.Config, id string) (placementCohort, bool) {
	var cohort placementCohort
	data, err := os.ReadFile(paths.PlacementCohort)
	if err != nil || json.Unmarshal(data, &cohort) != nil ||
		cohort.Protocol != placementProtocol || cohort.Source != placementSource(cfg) ||
		cohort.App != cfg.AppName || cohort.Scope != cfg.PatroniScope || cohort.SystemID != id ||
		len(cohort.Voters) < 3 || !slices.Equal(cohort.Voters, member.UnionIPs(cohort.Voters)) ||
		!slices.Contains(cohort.Voters, cfg.MemberAddress) {
		return placementCohort{}, false
	}
	return cohort, true
}

// Record enrollment only while the original cluster has a quorum. Old images
// can continue normal operation but cannot supply a placement guard proof.
func RememberPlacementCohort(cfg *config.Config, ec *etcdmgr.Client, members []etcdmgr.Member) {
	view, ok := readPlacementView()
	if !ok || !view.Armed || !slices.Contains(view.IPs, cfg.MemberAddress) {
		return
	}
	var voters []string
	for _, m := range members {
		if m.IsLearner || m.Unstarted || m.Name == "" {
			return
		}
		ip := member.ExtractHostFromURL(m.PeerURLs)
		if m.Name != member.NodeNameFromIP(ip) {
			return
		}
		voters = append(voters, ip)
	}
	voters = member.UnionIPs(voters)
	if len(voters) < 3 || !slices.Equal(voters, view.IPs) || len(voters) != len(members) {
		return
	}
	id, err := ExpectedSystemID(cfg)
	if err != nil {
		return
	}
	previous, known := readPlacementCohort(cfg, id)
	remembered := member.OtherIPsFromInitialCluster(cfg.EtcdInitialCluster, "")
	knownCutoffs := member.UnionIPs(previous.Covered, config.List(cfg.FencedFormerMemberAddresses))
	if known && slices.Equal(previous.Voters, voters) && slices.Equal(member.UnionIPs(knownCutoffs, remembered), knownCutoffs) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(cfg.PeerProbeTimeout+1)*time.Second)
	defer cancel()
	if err := ValidatePeerCluster(ctx, cfg, ec); err != nil {
		return
	}
	var peers []string
	for _, ip := range voters {
		if ip != cfg.MemberAddress {
			peers = append(peers, ip)
		}
	}
	covered := member.UnionIPs(previous.Covered, voters)
	for _, result := range probeAllPeerIdentities(ctx, cfg, peers) {
		p := result.Identity
		if result.Err != nil || !p.PlacementArmed || !matchesPlacementView(cfg, p, voters) ||
			p.AppName != cfg.AppName || p.PatroniScope != cfg.PatroniScope ||
			p.NodeName != member.NodeNameFromIP(result.IP) || p.PostgresSystemIdentifier != id || p.IdentityError != "" {
			return
		}
		// Inherit earlier cutoff evidence from authenticated members of the
		// live quorum so a newly cloned voter can survive the next incident.
		covered = member.UnionIPs(covered, p.PlacementCovered)
	}
	current, ok := readPlacementView()
	if !ok || !current.Armed || current.Since != view.Since || !slices.Equal(current.IPs, voters) {
		return
	}
	cohort := placementCohort{
		Protocol: placementProtocol, Source: placementSource(cfg),
		App: cfg.AppName, Scope: cfg.PatroniScope, SystemID: id, Voters: voters,
		Covered: covered,
	}
	if known && slices.Equal(previous.Voters, cohort.Voters) && slices.Equal(previous.Covered, cohort.Covered) {
		return
	}
	data, err := json.Marshal(cohort)
	if err == nil {
		err = files.WriteAtomic(paths.PlacementCohort, data)
	}
	if err != nil {
		pkglog.Warnf("could not persist placement guard cohort: %v", err)
		return
	}
	pkglog.Infof("all etcd voters enrolled in the placement guard: %v", voters)
}

func matchesPlacementView(cfg *config.Config, identity NodeIdentity, ips []string) bool {
	return identity.PlacementProtocol == placementProtocol && identity.PlacementSource == placementSource(cfg) &&
		slices.Equal(identity.PlacementIPs, ips)
}

func verifyPlacementTransition(cfg *config.Config, cohort placementCohort, current []string) error {
	if len(current) != len(cohort.Voters) || !slices.Contains(current, cfg.MemberAddress) {
		return fmt.Errorf("replacement view differs from the enrolled placement count")
	}
	survivors := 0
	for _, ip := range cohort.Voters {
		if slices.Contains(current, ip) {
			survivors++
		}
	}
	if survivors == 0 || 2*survivors > len(cohort.Voters) {
		return fmt.Errorf("automatic retirement requires that a majority of the enrolled cohort was replaced and not all of it: %d of %d remain",
			survivors, len(cohort.Voters))
	}
	manualRetirements := config.List(cfg.FencedFormerMemberAddresses)
	for _, ip := range manualRetirements {
		if slices.Contains(current, ip) {
			return fmt.Errorf("placement %s is explicitly retired", ip)
		}
	}
	for _, ip := range member.OtherIPsFromInitialCluster(cfg.EtcdInitialCluster, cfg.MemberName) {
		if !slices.Contains(current, ip) && !slices.Contains(cohort.Covered, ip) &&
			!slices.Contains(manualRetirements, ip) {
			return fmt.Errorf("absent placement %s has no recorded write cutoff", ip)
		}
	}

	return nil
}

// A complete, independently confirmed Flux view has to stay stable longer
// than the maximum running lease before the old members may be excluded.
func discoverPlacementRecovery(cfg *config.Config) (recoveryAuthority, bool, string) {
	view, ok := readPlacementView()
	now, err := PlacementUptime()
	if !ok || err != nil || !view.Armed || now-view.Since < placementRecoveryDelay {
		return recoveryAuthority{}, false, "waiting for a stable replacement view and write cutoff"
	}
	id, err := ExpectedSystemID(cfg)
	if err != nil {
		return recoveryAuthority{}, false, err.Error()
	}
	cohort, ok := readPlacementCohort(cfg, id)
	if !ok {
		return recoveryAuthority{}, false, "no prior proof that all former voters enforce the write cutoff"
	}
	// Another member led after a former one was gone: it takes no more writes.
	cohort.Covered = member.UnionIPs(cohort.Covered, formerMembers(pgdata.DataDir()))
	if err := verifyPlacementTransition(cfg, cohort, view.IPs); err != nil {
		return recoveryAuthority{}, false, err.Error()
	}

	var omitted []string
	for _, ip := range member.UnionIPs(cohort.Voters, config.List(cfg.FencedFormerMemberAddresses),
		member.OtherIPsFromInitialCluster(cfg.EtcdInitialCluster, cfg.MemberName)) {
		if !slices.Contains(view.IPs, ip) {
			omitted = append(omitted, ip)
		}
	}
	// A signed response from an omitted node contradicts the expected
	// shutdown. Absence of a response is only used after the lease window.
	probeTimeout := time.Duration(cfg.PeerProbeTimeout+1) * time.Second
	retiredCtx, cancelRetired := context.WithTimeout(context.Background(), probeTimeout)
	retiredResults := probeAllPeerIdentities(retiredCtx, cfg, omitted)
	cancelRetired()
	for _, result := range retiredResults {
		if result.Err == nil {
			return recoveryAuthority{}, false, fmt.Sprintf("omitted placement %s is still serving", result.IP)
		}
	}

	filtered := *cfg
	filtered.ExpectedSystemID = id
	_, filtered.EtcdInitialCluster = member.BuildEtcdTopology(&filtered, view.IPs)
	ctx, cancel := context.WithTimeout(context.Background(), probeTimeout)
	defer cancel()
	peers := member.OtherIPsFromInitialCluster(filtered.EtcdInitialCluster, filtered.MemberName)
	results := probeAllPeerIdentities(ctx, &filtered, peers)
	for i := range results {
		result := &results[i]
		p := &result.Identity
		if result.Err == nil && matchesPlacementView(cfg, *p, view.IPs) && slices.Contains(cohort.Voters, result.IP) {
			// Another survivor: which one holds the newest data is decided below.
			if p.PGDataEmpty || p.PostgresSystemIdentifier != id {
				return recoveryAuthority{}, false, fmt.Sprintf("survivor %s no longer holds the database", result.IP)
			}
			p.MembershipView = MembershipNames(filtered.EtcdInitialCluster)
			continue
		}
		if result.Err != nil || !matchesPlacementView(cfg, *p, view.IPs) ||
			!p.PGDataEmpty || !p.BootstrapEtcdEmpty || p.PostgresListening ||
			(p.RememberedSystemID != "" && p.RememberedSystemID != id) {
			return recoveryAuthority{}, false, fmt.Sprintf("replacement %s lacks matching placement or empty-storage evidence", result.IP)
		}
		p.MembershipView = MembershipNames(filtered.EtcdInitialCluster)
	}
	latest, ok := readPlacementView()
	if !ok || !latest.Armed || latest.Since != view.Since || !slices.Equal(latest.IPs, view.IPs) {
		return recoveryAuthority{}, false, "placement view changed during recovery confirmation"
	}
	local := positionedIdentity(&filtered)
	if local.PGDataEmpty || local.PostgresSystemIdentifier != id || local.PostgresTimeline == 0 || local.PostgresWALPosition == "" {
		return recoveryAuthority{}, false, "survivor lacks readable PostgreSQL identity or WAL position"
	}
	authority, safe, reason := evaluateRecoveryAuthority(&filtered, local, results)
	if !safe {
		return authority, false, reason
	}
	return authority, true, "Flux replacement confirmed after the former members' write cutoff"
}
