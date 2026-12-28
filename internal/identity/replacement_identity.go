package identity

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	"github.com/RunOnFlux/flux-pg-cluster/internal/files"
	"github.com/RunOnFlux/flux-pg-cluster/internal/keys"
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
	"github.com/RunOnFlux/flux-pg-cluster/internal/patroni"
)

var errUnknownIdentity = errors.New("no known PostgreSQL cluster identity")
var errConflictingReplacement = errors.New("conflicting replacement identity evidence")

// This proof is only added to nonce-signed join responses after a live local
// database and linearizable DCS reads agree. It never authorizes initdb.
type replacementProof struct {
	SystemID string `json:"system_id"`
	DCSID    string `json:"dcs_id"`
	Leader   string `json:"leader"`
}

func RestoreReplacementIdentity(cfg *config.Config, path string) error {
	b, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	var h ClusterHistory
	if err := json.Unmarshal(b, &h); err != nil {
		return fmt.Errorf("replacement history: %w", err)
	}
	if !validHistoryVersion(h.Version) || h.App != cfg.AppName || h.Scope != cfg.PatroniScope || !validSystemID(h.SystemID) {
		return errors.New("replacement history belongs to an invalid or different cluster")
	}
	if cfg.ExpectedSystemID != "" && !identityAccepts(cfg.ExpectedSystemID, h) {
		return errors.New("deployment identity conflicts with remembered replacement identity")
	}
	cfg.ExpectedSystemID = h.SystemID
	cfg.KnownMemberAddresses = strings.Join(member.UnionIPs(config.List(cfg.KnownMemberAddresses), h.Members), ",")
	return nil
}

// SaveReplacementIdentity remembers the identity an empty member learned.
// lineage lists the identities the cluster had before major upgrades.
func SaveReplacementIdentity(cfg *config.Config, dataDir, path, id string, peers, lineage []string) error {
	if !DirectoryIsEmpty(dataDir) || !validSystemID(id) {
		return errors.New("only a strictly empty replacement may learn a valid identity")
	}
	copyCfg := *cfg
	if err := RestoreReplacementIdentity(&copyCfg, path); err != nil {
		return err
	}
	h := ClusterHistory{Version: HistoryVersionFor(lineage), App: cfg.AppName, Scope: cfg.PatroniScope, SystemID: id, Members: peers, Lineage: lineage}
	if copyCfg.ExpectedSystemID != "" && !identityAccepts(copyCfg.ExpectedSystemID, h) {
		return errors.New("refusing to replace an existing cluster identity")
	}
	b, err := json.MarshalIndent(h, "", "  ")
	if err != nil {
		return err
	}
	if err := files.WriteAtomic(path, b); err != nil {
		return err
	}
	cfg.ExpectedSystemID = id
	return nil
}

// Get uses etcd's default linearizable consistency, so a member without quorum
// cannot supply the initialization/leader proof even if member list is cached.
func readReplacementDCS(ctx context.Context, cfg *config.Config, ec *etcdmgr.Client) (replacementProof, error) {
	var p replacementProof
	var members []etcdmgr.Member
	prefix := keys.Patroni(cfg.PatroniScope)
	// Together: each is several round trips on a new connection. Whoever uses
	// the proof compares it with another reading, so a change between them only
	// costs one more try.
	err := together(
		func() (err error) { p.SystemID, err = ec.Get(ctx, prefix+"/initialize"); return },
		func() (err error) { p.Leader, err = ec.Get(ctx, prefix+"/leader"); return },
		func() (err error) { p.DCSID, err = ec.ClusterID(ctx); return },
		func() (err error) { members, err = ec.MemberList(ctx); return },
	)
	if err != nil {
		return replacementProof{}, err
	}
	if !validSystemID(p.SystemID) || p.Leader == "" || p.DCSID == "" {
		return p, errors.New("DCS has no initialized cluster with a leader")
	}
	leader := etcdmgr.FindByName(members, p.Leader)
	if leader == nil || leader.IsLearner || leader.Unstarted {
		return p, errors.New("DCS leader is not a registered voting member")
	}
	return p, nil
}

// together runs the reads at once and returns what failed.
func together(reads ...func() error) error {
	errs := make([]error, len(reads))
	var wg sync.WaitGroup
	for i, read := range reads {
		wg.Go(func() { errs[i] = read() })
	}
	wg.Wait()
	return errors.Join(errs...)
}

func localReplacementProof(ctx context.Context, cfg *config.Config, identity NodeIdentity) *replacementProof {
	if identity.IdentityError != "" || !validSystemID(identity.PostgresSystemIdentifier) {
		return nil
	}
	ec := member.Etcd(cfg)
	p, err := readReplacementDCS(ctx, cfg, ec)
	if err != nil || p.SystemID != identity.PostgresSystemIdentifier {
		return nil
	}
	pc := member.Patroni(cfg)
	defer pc.Close()
	info, err := pc.GetInfo(ctx, "127.0.0.1")
	if err != nil || !runningReplacementDatabase(info, p.SystemID) {
		return nil
	}
	return &p
}

// runningReplacementDatabase reports whether a member runs the database id. A
// standby leader does: it leads a cluster that follows another.
func runningReplacementDatabase(info *patroni.NodeInfo, id string) bool {
	return info != nil && info.DatabaseSystemIdentifier == id &&
		(info.State == "running" || info.State == "streaming") &&
		slices.Contains([]string{"primary", "master", "standby_leader", "replica"}, info.Role)
}

// Older images do not sign identity responses. Only certificate-verified HTTPS
// may authenticate their live database; the ordinary curl-k polling client is
// deliberately not used as positive trust evidence here.
func legacyReplacementInfo(ctx context.Context, cfg *config.Config, ip string) (*patroni.NodeInfo, error) {
	return legacyReplacementInfoAt(ctx, cfg, ip, paths.ClusterCA)
}

func legacyReplacementInfoAt(ctx context.Context, cfg *config.Config, ip, caPath string) (*patroni.NodeInfo, error) {
	if !cfg.TLSEnabled {
		return nil, errors.New("legacy peer without TLS cannot authenticate a replacement identity")
	}
	ca, err := os.ReadFile(caPath)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return nil, errors.New("invalid cluster CA")
	}
	tr := &http.Transport{
		TLSClientConfig:     &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12},
		TLSHandshakeTimeout: 2 * time.Second,
	}
	defer tr.CloseIdleConnections()
	client := &http.Client{Transport: tr, Timeout: 3 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	req, err := http.NewRequestWithContext(ctx, "GET", "https://"+net.JoinHostPort(ip, fmt.Sprint(cfg.HostPatroniAPIPort))+"/patroni", nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("legacy Patroni status %d", resp.StatusCode)
	}
	var info patroni.NodeInfo
	err = json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&info)
	return &info, err
}

func replacementEvidence(ctx context.Context, cfg *config.Config, ip string, ec *etcdmgr.Client) (replacementProof, error) {
	p, err := readReplacementDCS(ctx, cfg, ec)
	if err != nil {
		return p, err
	}
	identity, probeErr := probePeerIdentityWithJoin(ctx, cfg, ip, true)
	if probeErr == nil {
		if identity.AppName != cfg.AppName || identity.PatroniScope != cfg.PatroniScope ||
			identity.NodeName != member.NodeNameFromIP(ip) || identity.IdentityError != "" ||
			(identity.PostgresSystemIdentifier != "" && identity.PostgresSystemIdentifier != p.SystemID) ||
			(identity.PGDataEmpty && identity.PostgresSystemIdentifier != "") {
			return p, errConflictingReplacement
		}
		if identity.PGDataEmpty || identity.PostgresSystemIdentifier == "" {
			return p, errors.New("peer has not restored its database yet")
		}
		if identity.Join != nil {
			if *identity.Join != p {
				return p, errConflictingReplacement
			}
			return p, nil
		}
	}
	info, err := legacyReplacementInfo(ctx, cfg, ip)
	if err != nil {
		return p, err
	}
	if !runningReplacementDatabase(info, p.SystemID) {
		return p, errConflictingReplacement
	}
	return p, nil
}

func agreeReplacementEvidence(proofs []replacementProof) (replacementProof, error) {
	if len(proofs) == 0 {
		return replacementProof{}, errors.New("no authenticated healthy initialized peer")
	}
	first := proofs[0]
	if !validSystemID(first.SystemID) || first.DCSID == "" || first.Leader == "" {
		return replacementProof{}, errors.New("incomplete replacement proof")
	}
	for _, p := range proofs[1:] {
		if p != first {
			return replacementProof{}, errConflictingReplacement
		}
	}
	return first, nil
}

// A member proves the database it runs from its own etcd and Patroni, several
// requests one after another, on a host that may be busy. The peer that asked
// waits a little longer, and all peers are asked at once.
const (
	joinProofTimeout = 8 * time.Second
	joinProbeTimeout = joinProofTimeout + 2*time.Second
)

// gatherReplacementProofs asks the seed and the other members at once. The seed
// has to prove its database, any member can veto it, and one that does not
// answer or has none yet says nothing.
func gatherReplacementProofs(ctx context.Context, seed string, others []string,
	evidence func(context.Context, string) (replacementProof, error)) ([]replacementProof, error) {
	ctx, cancel := context.WithTimeout(ctx, joinProbeTimeout)
	defer cancel()
	ips := append([]string{seed}, others...)
	proofs, errs := make([]replacementProof, len(ips)), make([]error, len(ips))
	var wg sync.WaitGroup
	for i, ip := range ips {
		wg.Go(func() { proofs[i], errs[i] = evidence(ctx, ip) })
	}
	wg.Wait()
	var proven []replacementProof
	for i, err := range errs {
		switch {
		case errors.Is(err, errConflictingReplacement):
			return nil, err
		case err == nil:
			proven = append(proven, proofs[i])
		case i == 0:
			return nil, fmt.Errorf("joining peer did not authenticate its initialized database: %w", err)
		}
	}
	return proven, nil
}

func learnReplacementIdentity(ctx context.Context, cfg *config.Config, seed *etcdmgr.Client) (string, error) {
	if cfg.PostgresReplicationPassword == "" || !DirectoryIsEmpty(paths.PostgresMount) {
		return "", errors.New("identity learning requires cluster credentials and empty PGDATA")
	}
	u, err := url.Parse(seed.Endpoint)
	if err != nil || net.ParseIP(u.Hostname()) == nil {
		return "", errors.New("invalid replacement seed")
	}
	seedIP := u.Hostname()
	ips := member.UnionIPs(member.CandidateIPs(cfg), []string{seedIP})
	var others []string
	for _, ip := range ips {
		if ip != seedIP && ip != cfg.MemberAddress {
			others = append(others, ip)
		}
	}
	proofs, err := gatherReplacementProofs(ctx, seedIP, others, func(ctx context.Context, ip string) (replacementProof, error) {
		ec := etcdmgr.New(fmt.Sprintf("%s://%s", cfg.EtcdProtocol(), net.JoinHostPort(ip, fmt.Sprint(cfg.HostEtcdClientPort))), member.EtcdTLS(cfg))
		return replacementEvidence(ctx, cfg, ip, ec)
	})
	if err != nil {
		return "", err
	}
	p, err := agreeReplacementEvidence(proofs)
	if err != nil {
		return "", err
	}
	current, err := readReplacementDCS(ctx, cfg, seed)
	if err != nil || current != p {
		return "", errors.New("replacement authority changed during verification")
	}
	if err := SaveReplacementIdentity(cfg, paths.PostgresMount, paths.ReplacementIdentity, p.SystemID, ips, nil); err != nil {
		return "", err
	}
	// Patroni starts as postgres and cannot traverse etcd's private directory.
	// Publish the learned value in the existing runtime config before joining.
	if err := cfg.WriteClusterEnv(); err != nil {
		return "", err
	}
	return p.SystemID, nil
}

func learnedSystemID(cfg *config.Config, dataDir, path string) (string, error) {
	copyCfg := *cfg
	if err := RestoreReplacementIdentity(&copyCfg, filepath.Clean(path)); err != nil {
		return "", err
	}
	return ExpectedSystemIDAt(&copyCfg, dataDir)
}
