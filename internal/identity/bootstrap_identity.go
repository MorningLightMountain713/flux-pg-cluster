package identity

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/files"
	"github.com/RunOnFlux/flux-pg-cluster/internal/fluxapi"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
	"github.com/RunOnFlux/flux-pg-cluster/internal/pgdata"
)

const ClusterIdentityPath = "/cluster-identity"

// NodeIdentity is deliberately small and contains no credentials. The proxy
// serves it even while Patroni is unavailable, so bootstrap and recovery can
// distinguish empty placements from preserved data that cannot currently start.
type NodeIdentity struct {
	PlacementProtocol        int               `json:"placement_protocol,omitempty"`
	PlacementSource          string            `json:"placement_source,omitempty"`
	PlacementIPs             []string          `json:"placement_ips,omitempty"`
	PlacementArmed           bool              `json:"placement_armed,omitempty"`
	PlacementCovered         []string          `json:"placement_covered,omitempty"`
	BootstrapProtocol        int               `json:"bootstrap_protocol,omitempty"`
	BootstrapEtcdEmpty       bool              `json:"bootstrap_etcd_empty,omitempty"`
	RememberedSystemID       string            `json:"remembered_system_id,omitempty"`
	PostgresListening        bool              `json:"postgres_listening,omitempty"`
	AppName                  string            `json:"app_name"`
	PatroniScope             string            `json:"patroni_scope"`
	NodeName                 string            `json:"node_name"`
	PGDataEmpty              bool              `json:"pgdata_empty"`
	PostgresSystemIdentifier string            `json:"postgres_system_id,omitempty"`
	PostgresDurableRole      string            `json:"postgres_durable_role,omitempty"`
	PostgresControlState     string            `json:"postgres_control_state,omitempty"`
	PostgresTimeline         uint64            `json:"postgres_timeline,omitempty"`
	PostgresWALPosition      string            `json:"postgres_wal_position,omitempty"`
	EtcdDataEmpty            bool              `json:"etcd_data_empty"`
	EtcdVoters               []string          `json:"etcd_voters,omitempty"` // whom this member's etcd counts, asked for a recovery
	MembershipView           []string          `json:"membership_view"`
	FormerMembers            []string          `json:"former_members,omitempty"` // remembered addresses the cluster has replaced
	IdentityError            string            `json:"identity_error,omitempty"`
	Join                     *replacementProof `json:"join,omitempty"`
}

type peerIdentityResult struct {
	IP       string
	Identity NodeIdentity
	Err      error
}

type recoveryAuthority struct {
	IP       string
	NodeName string
	SystemID string
}

func localNodeIdentity(cfg *config.Config) NodeIdentity {
	identity := NodeIdentity{
		BootstrapProtocol:  1,
		BootstrapEtcdEmpty: EtcdDataDirectoryIsFresh(paths.EtcdData),
		AppName:            cfg.AppName,
		PatroniScope:       cfg.PatroniScope,
		NodeName:           cfg.MemberName,
		PGDataEmpty:        DirectoryIsEmpty(paths.PostgresMount),
		EtcdDataEmpty:      etcdRecoveryDataEmpty(paths.EtcdData),
		MembershipView:     MembershipNames(cfg.EtcdInitialCluster),
		FormerMembers:      formerMembers(pgdata.DataDir()),
	}
	if view, ok := readPlacementView(); ok && slices.Contains(view.IPs, cfg.MemberAddress) {
		identity.PlacementProtocol, identity.PlacementSource = placementProtocol, placementSource(cfg)
		identity.PlacementIPs, identity.PlacementArmed = view.IPs, view.Armed
	}
	if identity.PGDataEmpty {
		identity.PostgresListening = PostgresListening(cfg)
	}
	// A legacy empty-state reply did not check remembered replacement identity.
	// Only the versioned, signed reply can positively authorize new creation.
	remembered := *cfg
	if err := RestoreReplacementIdentity(&remembered, paths.ReplacementIdentity); err != nil {
		identity.IdentityError = err.Error()
	}
	identity.RememberedSystemID = remembered.ExpectedSystemID
	if !identity.PGDataEmpty {
		if control, _, err := pgdata.ReadLocalPGControlData(); err == nil {
			identity.PostgresSystemIdentifier = control.SystemID
			identity.PostgresControlState = control.State
		}
		identity.PostgresDurableRole = PostgresDurableRole(pgdata.DataDir())
	}
	if files.Exists(filepath.Join(pgdata.DataDir(), "global", "pg_control")) {
		if _, err := ExpectedSystemID(cfg); err != nil {
			identity.IdentityError = err.Error()
		}
	}
	return identity
}

// positionedIdentity is this member's identity with what a recovery compares: the
// position its data reaches, for which it reads through a WAL segment, and the
// voters its etcd counts, where it holds etcd state.
func positionedIdentity(cfg *config.Config) NodeIdentity {
	identity := localNodeIdentity(cfg)
	if !identity.EtcdDataEmpty {
		identity.EtcdDataEmpty, identity.EtcdVoters = etcdEvidence(member.OwnEtcdMembers(cfg))
	}
	if identity.PGDataEmpty {
		return identity
	}
	if control, binDir, err := pgdata.ReadLocalPGControlData(); err == nil {
		if position, err := pgdata.DurablePosition(control, binDir, pgdata.DataDir()); err == nil {
			identity.PostgresTimeline = position.Timeline
			identity.PostgresWALPosition = position.LSN.String()
		}
	}
	return identity
}

// A missing data directory must not be treated as an empty deployment while a
// local server still accepts connections (for example after a live mount loss).
func PostgresListening(cfg *config.Config) bool {
	if cfg.PostgresPort <= 0 {
		return false
	}
	conn, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", fmt.Sprint(cfg.PostgresPort)), 200*time.Millisecond)
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}

// PostgresDurableRole reports the role encoded in PGDATA independently of
// Patroni or etcd availability. Patroni-managed replicas retain standby.signal
// (or recovery.signal during recovery), while the writable primary does not.
// An unknown/partial data directory returns an empty role and can never be used
// as positive recovery evidence.
func PostgresDurableRole(dataDir string) string {
	if !files.DirExists(dataDir + "/global") {
		return ""
	}
	// A copy has backup_label until it first starts, before Patroni writes its signal.
	for _, mark := range []string{"standby.signal", "recovery.signal", "backup_label"} {
		if files.Exists(filepath.Join(dataDir, mark)) {
			return "replica"
		}
	}
	return "primary"
}

func MembershipNames(initial string) []string {
	var names []string
	for _, part := range strings.Split(initial, ",") {
		name, _, ok := strings.Cut(strings.TrimSpace(part), "=")
		if ok && name != "" {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	return names
}

// DirectoryIsEmpty is deliberately strict: a partial basebackup, an etcd WAL,
// or any other leftover file is preserved-state evidence and must block a new
// epoch. Only a missing directory or a directory with zero entries is empty.
func DirectoryIsEmpty(path string) bool {
	entries, err := os.ReadDir(path)
	if os.IsNotExist(err) {
		return true
	}
	return err == nil && len(entries) == 0
}

// EtcdDataDirectoryIsFresh applies the same strict empty-directory policy as
// DirectoryIsEmpty, except for the agent's own .etcd3_api breadcrumb and
// mark. Both are written before execing etcd and are not etcd state; treating them as
// preserved state prevents an otherwise fresh node from ever retrying a safe
// bootstrap after an unsuccessful etcd launch.
func EtcdDataDirectoryIsFresh(path string) bool {
	entries, err := os.ReadDir(path)
	if os.IsNotExist(err) {
		return true
	}
	if err != nil {
		return false
	}
	for _, entry := range entries {
		if entry.Name() != ".etcd3_api" && entry.Name() != etcdMarkFile || !entry.Type().IsRegular() {
			return false
		}
	}
	return true
}

// IdentityProbeToken authenticates the read-only peer probe without exposing
// the replication password itself. The endpoint still returns no secrets, but
// requiring a shared HMAC prevents arbitrary Internet clients from inventorying
// cluster state on the public proxy port.
func IdentityProbeToken(cfg *config.Config) string {
	mac := hmac.New(sha256.New, []byte(cfg.PostgresReplicationPassword))
	_, _ = mac.Write([]byte(cfg.AppName + "\x00" + cfg.PatroniScope))
	return hex.EncodeToString(mac.Sum(nil))
}

func validIdentityProbeToken(cfg *config.Config, got string) bool {
	want := IdentityProbeToken(cfg)
	if len(got) != len(want) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(got), []byte(want)) == 1
}

func WriteIdentityResponse(w http.ResponseWriter, cfg *config.Config, r *http.Request) {
	if r.Method != http.MethodGet || r.URL.Path != ClusterIdentityPath {
		http.NotFound(w, r)
		return
	}
	if !validIdentityProbeToken(cfg, r.Header.Get("X-Flux-Cluster-Probe")) {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	joining := r.Header.Get("X-Flux-Join-Probe") == "1"
	identity := localNodeIdentity
	if !joining {
		identity = positionedIdentity
	}
	writeSignedIdentity(w, cfg, r, identity(cfg), joining)
}

func writeSignedIdentity(w http.ResponseWriter, cfg *config.Config, r *http.Request, identity NodeIdentity, joining bool) {
	if identity.PlacementArmed && identity.IdentityError == "" && identity.PostgresSystemIdentifier != "" {
		if cohort, ok := readPlacementCohort(cfg, identity.PostgresSystemIdentifier); ok {
			identity.PlacementCovered = cohort.Covered
		}
	}
	if joining {
		ctx, cancel := context.WithTimeout(r.Context(), joinProofTimeout)
		identity.Join = localReplacementProof(ctx, cfg, identity)
		cancel()
	}
	body, err := json.Marshal(identity)
	if err != nil {
		http.Error(w, "identity unavailable", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("X-Flux-Identity-Signature", identityResponseSignature(cfg, r.Header.Get("X-Flux-Probe-Nonce"), body))
	_, _ = w.Write(body)
}

func ProbePeerIdentity(ctx context.Context, cfg *config.Config, ip string) (NodeIdentity, error) {
	return probePeerIdentityWithJoin(ctx, cfg, ip, false)
}

func probePeerIdentityWithJoin(ctx context.Context, cfg *config.Config, ip string, join bool) (NodeIdentity, error) {
	url := fmt.Sprintf("http://%s:%d%s", ip, cfg.HostProxyPort, ClusterIdentityPath)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return NodeIdentity{}, err
	}
	req.Header.Set("X-Flux-Cluster-Probe", IdentityProbeToken(cfg))
	if join {
		req.Header.Set("X-Flux-Join-Probe", "1")
	}
	var nonceBytes [32]byte
	if _, err := rand.Read(nonceBytes[:]); err != nil {
		return NodeIdentity{}, err
	}
	nonce := hex.EncodeToString(nonceBytes[:])
	req.Header.Set("X-Flux-Probe-Nonce", nonce)
	client := &http.Client{Timeout: time.Duration(cfg.PeerProbeTimeout) * time.Second}
	if join {
		client.Timeout = joinProbeTimeout
	}
	resp, err := client.Do(req)
	if err == nil {
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return NodeIdentity{}, fmt.Errorf("identity endpoint status %d", resp.StatusCode)
		}
		body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		if err != nil {
			return NodeIdentity{}, err
		}
		want := identityResponseSignature(cfg, nonce, body)
		if !hmac.Equal([]byte(want), []byte(resp.Header.Get("X-Flux-Identity-Signature"))) {
			return NodeIdentity{}, fmt.Errorf("unauthenticated identity response")
		}
		var identity NodeIdentity
		if err := json.Unmarshal(body, &identity); err != nil {
			return NodeIdentity{}, err
		}
		return identity, nil
	}

	// Compatibility/safety fallback for a peer still running an older image:
	// Patroni can prove that PGDATA is non-empty, which is sufficient to block a
	// fresh bootstrap. It can never provide positive "empty" evidence.
	pc := member.PeerPatroni(cfg)
	defer pc.Close()
	patroniCtx, cancel := context.WithTimeout(ctx, time.Duration(cfg.PeerProbeTimeout)*time.Second)
	defer cancel()
	info, patroniErr := pc.GetInfo(patroniCtx, ip)
	if patroniErr == nil && info != nil && info.DatabaseSystemIdentifier != "" {
		return NodeIdentity{
			AppName:                  cfg.AppName,
			PatroniScope:             cfg.PatroniScope,
			NodeName:                 member.NodeNameFromIP(ip),
			PGDataEmpty:              false,
			PostgresSystemIdentifier: info.DatabaseSystemIdentifier,
			// Unknown is intentionally represented as non-empty. This result is
			// evidence to refuse initdb, never evidence to permit it.
			EtcdDataEmpty:  false,
			MembershipView: nil,
		}, nil
	}
	return NodeIdentity{}, fmt.Errorf("identity probe failed: %w", err)
}

func probeAllPeerIdentities(ctx context.Context, cfg *config.Config, ips []string) []peerIdentityResult {
	results := make([]peerIdentityResult, len(ips))
	var wg sync.WaitGroup
	for i, ip := range ips {
		wg.Add(1)
		go func(i int, ip string) {
			defer wg.Done()
			identity, err := ProbePeerIdentity(ctx, cfg, ip)
			results[i] = peerIdentityResult{IP: ip, Identity: identity, Err: err}
		}(i, ip)
	}
	wg.Wait()
	return results
}

// evaluateFreshPeerEvidence is pure so the safety policy can be exhaustively
// unit tested. Bootstrap requires positive, unanimous evidence: every expected
// peer must answer, identify the same app/scope and membership view, and report
// both PGDATA and etcd as empty.
// evaluateFreshPeerEvidence says whether every peer is empty enough for a new
// cluster to form. pinnedSource is a move's pinned source identity, which a
// peer may remember; "" for a new cluster, whose peers may remember none.
func evaluateFreshPeerEvidence(cfg *config.Config, results []peerIdentityResult, pinnedSource string) (bool, string) {
	expectedPeers := len(member.OtherIPsFromInitialCluster(cfg.EtcdInitialCluster, cfg.MemberName))
	if len(results) != expectedPeers {
		return false, fmt.Sprintf("received %d peer results, expected %d", len(results), expectedPeers)
	}
	expectedView := MembershipNames(cfg.EtcdInitialCluster)
	seen := make(map[string]bool)
	for _, result := range results {
		if seen[result.IP] || !slices.Contains(member.OtherIPsFromInitialCluster(cfg.EtcdInitialCluster, cfg.MemberName), result.IP) {
			return false, "duplicate or unexpected peer evidence"
		}
		seen[result.IP] = true
		if result.Err != nil {
			return false, fmt.Sprintf("peer %s unreachable or ambiguous: %v", result.IP, result.Err)
		}
		identity := result.Identity
		if identity.BootstrapProtocol != 1 {
			return false, fmt.Sprintf("peer %s must be upgraded before automatic bootstrap", result.IP)
		}
		if !identity.BootstrapEtcdEmpty || identity.RememberedSystemID != "" && identity.RememberedSystemID != pinnedSource {
			return false, fmt.Sprintf("peer %s retains etcd state or a database identity", result.IP)
		}
		if identity.IdentityError != "" {
			return false, identity.IdentityError
		}
		if identity.AppName != cfg.AppName || identity.PatroniScope != cfg.PatroniScope {
			return false, fmt.Sprintf("peer %s belongs to app/scope %q/%q", result.IP, identity.AppName, identity.PatroniScope)
		}
		expectedName := member.NodeNameFromIP(result.IP)
		if identity.NodeName != expectedName {
			return false, fmt.Sprintf("peer %s identifies as %q, expected %q", result.IP, identity.NodeName, expectedName)
		}
		if !identity.PGDataEmpty || identity.PostgresSystemIdentifier != "" || identity.PostgresListening {
			return false, fmt.Sprintf("peer %s has PostgreSQL data (system_id=%s)", result.IP, identity.PostgresSystemIdentifier)
		}
		if !identity.EtcdDataEmpty {
			return false, fmt.Sprintf("peer %s has existing etcd data", result.IP)
		}
		if !slices.Equal(identity.MembershipView, expectedView) {
			return false, fmt.Sprintf("peer %s has membership view %v, expected %v", result.IP, identity.MembershipView, expectedView)
		}
	}
	return true, "all expected peers explicitly confirmed empty state"
}

// evaluateRecoveryAuthority permits automatic dead-cluster recovery only when
// every expected node provides authenticated, mutually consistent evidence;
// members the cluster has replaced are not expected (silentFormers).
// A single PGDATA-bearing node remains authoritative for restore workflows. Of
// several copies the newest wins (selectNewest), once no etcd state is left or
// what is left can never regain a quorum (quorumMayReturn). Any ambiguity blocks
// creation of a new epoch.
func evaluateRecoveryAuthority(cfg *config.Config, local NodeIdentity, results []peerIdentityResult) (recoveryAuthority, bool, string) {
	expectedPeers := len(member.OtherIPsFromInitialCluster(cfg.EtcdInitialCluster, cfg.MemberName))
	if len(results) != expectedPeers {
		return recoveryAuthority{}, false, fmt.Sprintf("received %d peer results, expected %d", len(results), expectedPeers)
	}

	silent := silentFormers(local, results)
	expectedView := presentView(local, MembershipNames(cfg.EtcdInitialCluster), silent)
	all := []peerIdentityResult{{IP: cfg.MemberAddress, Identity: local}}
	for _, result := range results {
		if !silent[member.NodeNameFromIP(result.IP)] {
			all = append(all, result)
		}
	}
	var dataNodes []peerIdentityResult
	allEtcdEmpty := true

	for _, result := range all {
		if result.Err != nil {
			return recoveryAuthority{}, false, fmt.Sprintf("peer %s unreachable or ambiguous: %v", result.IP, result.Err)
		}
		identity := result.Identity
		if identity.IdentityError != "" {
			return recoveryAuthority{}, false, identity.IdentityError
		}
		if identity.AppName != cfg.AppName || identity.PatroniScope != cfg.PatroniScope {
			return recoveryAuthority{}, false, fmt.Sprintf("node %s belongs to app/scope %q/%q", result.IP, identity.AppName, identity.PatroniScope)
		}
		expectedName := member.NodeNameFromIP(result.IP)
		if identity.NodeName != expectedName {
			return recoveryAuthority{}, false, fmt.Sprintf("node %s identifies as %q, expected %q", result.IP, identity.NodeName, expectedName)
		}
		if view := presentView(identity, expectedView, silent); !slices.Equal(view, expectedView) {
			return recoveryAuthority{}, false, fmt.Sprintf("node %s has membership view %v, expected %v", result.IP, view, expectedView)
		}
		if !identity.EtcdDataEmpty {
			allEtcdEmpty = false
		}
		if identity.PGDataEmpty {
			if identity.PostgresSystemIdentifier != "" || identity.PostgresDurableRole != "" ||
				identity.PostgresTimeline != 0 || identity.PostgresWALPosition != "" {
				return recoveryAuthority{}, false, fmt.Sprintf(
					"node %s reports empty PGDATA with PostgreSQL identity metadata", result.IP)
			}
			continue
		}
		if identity.PostgresSystemIdentifier == "" {
			return recoveryAuthority{}, false, fmt.Sprintf("node %s has PostgreSQL data but its system ID is unreadable", result.IP)
		}
		if cfg.ExpectedSystemID != "" && identity.PostgresSystemIdentifier != cfg.ExpectedSystemID {
			return recoveryAuthority{}, false, "recovery data differs from pinned PostgreSQL identity"
		}
		dataNodes = append(dataNodes, result)
	}

	if len(dataNodes) == 0 {
		return recoveryAuthority{}, false, "no PostgreSQL data-bearing node found"
	}
	if len(dataNodes) == 1 {
		identity := dataNodes[0].Identity
		authority := recoveryAuthority{IP: dataNodes[0].IP, NodeName: identity.NodeName, SystemID: identity.PostgresSystemIdentifier}
		return authority, true, fmt.Sprintf("all expected nodes confirmed %s as the sole PostgreSQL authority", authority.NodeName)
	}

	if !allEtcdEmpty {
		// Members with etcd state are one cluster whose quorum may return. It
		// cannot once a majority of its voters is gone for good.
		if reason := quorumMayReturn(all); reason != "" {
			return recoveryAuthority{}, false, fmt.Sprintf(
				"%d PostgreSQL copies exist but at least one node retains etcd state: %s", len(dataNodes), reason)
		}
	}
	return selectNewest(dataNodes)
}

func discoverRecoveryAuthority(cfg *config.Config) (recoveryAuthority, bool, string) {
	id, err := ExpectedSystemID(cfg)
	if err != nil {
		return recoveryAuthority{}, false, err.Error()
	}
	recoveryCfg := *cfg
	recoveryCfg.ExpectedSystemID = id
	cfg = &recoveryCfg
	// Retirement is an operator's assertion of fencing. Any live response from
	// a retired address contradicts that assertion and blocks rebuilding DCS.
	retired := member.UnionIPs(config.List(cfg.FencedFormerMemberAddresses))
	if len(retired) > 0 {
		ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
		results := probeAllPeerIdentities(ctx, cfg, retired)
		cancel()
		for _, result := range results {
			if result.Err == nil {
				return recoveryAuthority{}, false, "retired member is still reachable: " + result.IP
			}
		}
	}
	otherIPs := member.OtherIPsFromInitialCluster(cfg.EtcdInitialCluster, cfg.MemberName)
	timeout := time.Duration(cfg.PeerProbeTimeout) * time.Second
	if timeout < time.Second {
		timeout = time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout+time.Second)
	results := probeAllPeerIdentities(ctx, cfg, otherIPs)
	cancel()
	return evaluateRecoveryAuthority(cfg, positionedIdentity(cfg), results)
}

// ConfirmRecoveryAuthorityWithPeers requires the same unique authority across
// repeated probes. This prevents a single transient view during Flux churn
// from authorizing a new etcd epoch.
func ConfirmRecoveryAuthorityWithPeers(cfg *config.Config) (recoveryAuthority, bool, string) {
	cycles := cfg.PeerConfirmationCycles
	if cycles < 1 {
		cycles = 1
	}
	interval := time.Duration(cfg.PeerProbeInterval) * time.Second
	if interval < time.Second {
		interval = time.Second
	}

	var confirmed recoveryAuthority
	for cycle := 1; cycle <= cycles; cycle++ {
		authority, ok, reason := discoverRecoveryAuthority(cfg)
		if !ok {
			var placementReason string
			authority, ok, placementReason = discoverPlacementRecovery(cfg)
			if ok {
				pkglog.Infof("%s", placementReason)
			} else {
				reason += "; automatic retirement: " + placementReason
			}
		}
		if !ok {
			return recoveryAuthority{}, false, reason
		}
		if cycle > 1 && authority != confirmed {
			return recoveryAuthority{}, false, fmt.Sprintf(
				"recovery authority changed between probes: %#v != %#v", confirmed, authority)
		}
		confirmed = authority
		pkglog.Infof("recovery authority confirmation %d/%d: %s (%s)",
			cycle, cycles, authority.NodeName, authority.SystemID)
		if cycle < cycles {
			time.Sleep(interval)
		}
	}
	return confirmed, true, fmt.Sprintf(
		"all expected nodes repeatedly confirmed %s as the PostgreSQL recovery authority", confirmed.NodeName)
}

// ConfirmFreshClusterWithPeers confirms, over several cycles, that this
// member and every peer hold no data, so a cluster may form. pinnedSource is a
// move's pinned source identity, the one identity a member may remember.
func ConfirmFreshClusterWithPeers(cfg *config.Config, pinnedSource string) bool {
	otherIPs := member.OtherIPsFromInitialCluster(cfg.EtcdInitialCluster, cfg.MemberName)
	if err := CheckSpecPrivacy(cfg, true); err != nil {
		pkglog.Errorf("AUTOMATIC BOOTSTRAP BLOCKED: %v", err)
		return false
	}
	api := fluxapi.New(cfg.FluxAPIURL)
	cycles := cfg.PeerConfirmationCycles
	if cycles < 1 {
		cycles = 1
	}
	interval := time.Duration(cfg.PeerProbeInterval) * time.Second
	if interval < time.Second {
		interval = time.Second
	}

	confirmed := 0
	for confirmed < cycles {
		// Do not infer completeness from the current gossip/location response.
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		count, err := api.InstanceCount(ctx, cfg.AppName)
		var ips []string
		if err == nil {
			ips, err = api.ListIPs(ctx, cfg.AppName)
		}
		cancel()
		if err == nil {
			if problem := ClusterSizeProblem(count); problem != "" {
				pkglog.Errorf("AUTOMATIC BOOTSTRAP BLOCKED: %s", problem)
				return false
			}
			if note := clusterSizeNote(count); note != "" {
				pkglog.Warnf("%s", note)
			}
		}
		view := member.UnionIPs(ips)
		var names []string
		for _, ip := range view {
			names = append(names, member.NodeNameFromIP(ip))
		}
		sort.Strings(names)
		if err != nil || count != len(view) || !slices.Contains(view, cfg.MemberAddress) ||
			!slices.Equal(names, MembershipNames(cfg.EtcdInitialCluster)) {
			pkglog.Errorf("AUTOMATIC BOOTSTRAP BLOCKED: incomplete or changing deployment (expected=%d discovered=%d error=%v)", count, len(view), err)
			return false
		}
		local := localNodeIdentity(cfg)
		if !local.PGDataEmpty || local.PostgresListening || !EtcdDataDirectoryIsFresh(paths.EtcdData) ||
			local.IdentityError != "" || local.RememberedSystemID != "" && local.RememberedSystemID != pinnedSource {
			pkglog.Errorf("AUTOMATIC BOOTSTRAP BLOCKED: local data or database identity survives")
			return false
		}
		ctx, cancel = context.WithTimeout(context.Background(),
			time.Duration(cfg.PeerProbeTimeout+1)*time.Second)
		results := probeAllPeerIdentities(ctx, cfg, otherIPs)
		cancel()
		ok, reason := evaluateFreshPeerEvidence(cfg, results, pinnedSource)
		if !ok {
			pkglog.Errorf("FRESH BOOTSTRAP BLOCKED: %s", reason)
			return false
		}
		confirmed++
		pkglog.Infof("fresh-state peer confirmation %d/%d: %s", confirmed, cycles, reason)
		if confirmed < cycles {
			time.Sleep(interval)
		}
	}
	return true
}

func identityResponseSignature(cfg *config.Config, nonce string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(cfg.PostgresReplicationPassword))
	digest := sha256.Sum256(body)
	_, _ = mac.Write([]byte("flux-identity-v1\x00" + cfg.AppName + "\x00" + cfg.PatroniScope + "\x00" + nonce + "\x00"))
	_, _ = mac.Write(digest[:])
	return hex.EncodeToString(mac.Sum(nil))
}
