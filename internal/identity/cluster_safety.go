package identity

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"syscall"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	"github.com/RunOnFlux/flux-pg-cluster/internal/files"
	"github.com/RunOnFlux/flux-pg-cluster/internal/keys"
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
	"github.com/RunOnFlux/flux-pg-cluster/internal/pg"
	"github.com/RunOnFlux/flux-pg-cluster/internal/pgdata"
)

func NewDCSBootstrapToken(base string) (string, error) {
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return "", err
	}
	return base + "-" + hex.EncodeToString(nonce[:]), nil
}

// This identity is inherited by physical replicas. It is evidence about this
// database, not an election service. EXPECTED_POSTGRES_SYSTEM_ID in deployment
// configuration is what protects entirely new replacement volumes.
type ClusterHistory struct {
	Version  int      `json:"version"`
	App      string   `json:"app"`
	Scope    string   `json:"scope"`
	SystemID string   `json:"system_id"`
	Members  []string `json:"members"`
	// Former are the remembered addresses the cluster has replaced (former.go).
	Former []string `json:"former,omitempty"`
	// Lineage holds the system identifiers this cluster had before major
	// upgrades gave it a new one, oldest first.
	Lineage []string `json:"lineage,omitempty"`
	// MovedFrom names the app this cluster's data was copied from.
	MovedFrom string `json:"moved_from,omitempty"`
	// ClientAccess is the CLIENT_ACCESS the cluster was created with, empty for
	// one created by an image before the setting.
	ClientAccess string `json:"client_access,omitempty"`
}

// historyVersion is the version of a history with a lineage; one without is
// version 1, which the image released before this one also reads.
const historyVersion = 2

func validHistoryVersion(v int) bool { return v == 1 || v == historyVersion }

// HistoryVersionFor is the version a history with this lineage is written as.
func HistoryVersionFor(lineage []string) int {
	if len(lineage) == 0 {
		return 1
	}
	return historyVersion
}

// identityAccepts reports whether an identity pinned before a major upgrade,
// or the cluster's current one, names the cluster h describes.
func identityAccepts(pin string, h ClusterHistory) bool {
	return pin == h.SystemID || slices.Contains(h.Lineage, pin)
}

func HistoryPath(dataDir string) string { return filepath.Join(dataDir, ".flux-agent", "cluster.json") }

func ReadHistory(dataDir string) (ClusterHistory, error) {
	var h ClusterHistory
	b, err := os.ReadFile(HistoryPath(dataDir))
	if err != nil {
		return h, err
	}
	if err := json.Unmarshal(b, &h); err != nil {
		return h, err
	}
	if !validHistoryVersion(h.Version) || !validSystemID(h.SystemID) || h.App == "" || h.Scope == "" {
		return h, errors.New("invalid persisted cluster identity")
	}
	return h, nil
}

func validSystemID(id string) bool {
	n, err := strconv.ParseUint(id, 10, 64)
	return err == nil && n != 0 && strconv.FormatUint(n, 10) == id
}

func ReadPGSystemID(dataDir string) (string, error) {
	bin, err := pgdata.DiscoverPostgresBinDir()
	if err != nil {
		return "", err
	}
	control, err := pg.ReadControl(bin, dataDir)
	if err != nil {
		return "", fmt.Errorf("read PostgreSQL control data: %w", err)
	}
	if !validSystemID(control.SystemID) {
		return "", errors.New("PostgreSQL system identifier unreadable")
	}
	return control.SystemID, nil
}

func ExpectedSystemIDAt(cfg *config.Config, dataDir string) (string, error) {
	id := cfg.ExpectedSystemID
	if id != "" && !validSystemID(id) {
		return "", errors.New("EXPECTED_POSTGRES_SYSTEM_ID must be a PostgreSQL system identifier")
	}
	h, err := ReadHistory(dataDir)
	if err == nil {
		if h.App != cfg.AppName || h.Scope != cfg.PatroniScope {
			return "", errors.New("persisted cluster app/scope mismatch")
		}
		if id != "" && !identityAccepts(id, h) {
			return "", errors.New("deployment identity conflicts with persisted cluster identity; preserve data and restore the correct deployment configuration")
		}
		id = h.SystemID
	} else if !os.IsNotExist(err) {
		return "", fmt.Errorf("cluster history: %w", err)
	}
	if files.Exists(filepath.Join(dataDir, "global", "pg_control")) {
		local, err := ReadPGSystemID(dataDir)
		if err != nil {
			return "", err
		}
		if id != "" && local != id {
			return "", fmt.Errorf("PGDATA identity %s differs from expected %s", local, id)
		}
		id = local // Migration of existing volumes never trusts a peer's identity.
	}
	if id == "" {
		return "", fmt.Errorf("%w: join a verified initialized cluster, restore existing PGDATA, or explicitly create the first cluster", errUnknownIdentity)
	}
	return id, nil
}

func ExpectedSystemID(cfg *config.Config) (string, error) {
	id, err := ExpectedSystemIDAt(cfg, pgdata.DataDir())
	if errors.Is(err, errUnknownIdentity) {
		return learnedSystemID(cfg, pgdata.DataDir(), paths.ReplacementIdentity)
	}
	return id, err
}

func RememberClusterAt(cfg *config.Config, dataDir string, ips []string) error {
	if !files.Exists(filepath.Join(dataDir, "global", "pg_control")) {
		return nil
	}
	id, err := ExpectedSystemIDAt(cfg, dataDir)
	if err != nil {
		return err
	}
	h, err := ReadHistory(dataDir)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	return StoreHistory(dataDir, rememberedHistory(cfg, h, id, ips))
}

// rememberedHistory is h with these addresses remembered too.
func rememberedHistory(cfg *config.Config, h ClusterHistory, id string, ips []string) ClusterHistory {
	h.Version, h.App, h.Scope, h.SystemID = HistoryVersionFor(h.Lineage), cfg.AppName, cfg.PatroniScope, id
	h.Members = member.UnionIPs(h.Members, ips)
	return h
}

// UpdateHistory applies change to the history of an existing database and stores
// what it changed. A member without a history has nothing to update.
func UpdateHistory(dataDir string, change func(*ClusterHistory)) error {
	h, err := ReadHistory(dataDir)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	before := h
	change(&h)
	if reflect.DeepEqual(before, h) {
		return nil
	}
	return StoreHistory(dataDir, h)
}

func StoreHistory(dataDir string, h ClusterHistory) error {
	b, err := json.MarshalIndent(h, "", "  ")
	if err != nil {
		return err
	}
	if err = files.WriteAtomic(HistoryPath(dataDir), b); err != nil {
		return err
	}
	// The agent runs as root; Patroni/basebackup must be able to copy history.
	if os.Geteuid() == 0 {
		info, err := os.Stat(dataDir)
		if err != nil {
			return err
		}
		if st, ok := info.Sys().(*syscall.Stat_t); ok {
			if err := os.Chown(filepath.Dir(HistoryPath(dataDir)), int(st.Uid), int(st.Gid)); err != nil {
				return err
			}
			return os.Chown(HistoryPath(dataDir), int(st.Uid), int(st.Gid))
		}
	}
	return nil
}

func DiscoveryIPsAt(cfg *config.Config, dataDir string, discovered []string) ([]string, error) {
	h, err := ReadHistory(dataDir)
	if err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	if err == nil && (h.App != cfg.AppName || h.Scope != cfg.PatroniScope) {
		return nil, errors.New("persisted membership belongs to another app/scope")
	}
	ips := member.UnionIPs(discovered, member.CandidateIPs(cfg), member.OtherIPsFromInitialCluster(cfg.EtcdInitialCluster, ""), h.Members, config.List(cfg.KnownMemberAddresses), []string{cfg.MemberAddress})
	retired := config.List(cfg.FencedFormerMemberAddresses)
	var active []string
	for _, ip := range ips {
		if ip == cfg.MemberAddress || !slices.Contains(retired, ip) {
			active = append(active, ip)
		}
	}
	return active, nil
}

// peerIdentityAccepted decides from a peer DCS's /initialize value: it must
// be our pinned identity. The one empty key that is authority is a moving
// cluster's own copy in progress, known by the copier's lease in that DCS:
// Patroni writes the identity only once the copy is done, which can take
// hours, and members must be able to join meanwhile.
func peerIdentityAccepted(got, id string, moving, copyRunning bool) bool {
	return got == id || got == "" && moving && copyRunning
}

// AwaitsCopy reports whether err, from ExpectedSystemID, only says that this
// member's cluster is still to be copied from its move's source: the member
// has no identity yet and knows the source's.
func AwaitsCopy(cfg *config.Config, err error) bool {
	_, moving, _ := cfg.MoveSource()
	return errors.Is(err, errUnknownIdentity) && moving && validSystemID(cfg.MoveSourceSystemID)
}

// ClusterHasDatabase reports whether another member's etcd names this
// cluster's database.
func ClusterHasDatabase(cfg *config.Config) bool {
	others := slices.DeleteFunc(member.CandidateIPs(cfg), func(ip string) bool { return ip == cfg.MemberAddress })
	for _, id := range member.Answering(others, func(ip string) (string, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return member.EtcdAt(cfg, ip, cfg.HostEtcdClientPort).Get(ctx, keys.PatroniInitialize(cfg.PatroniScope))
	}) {
		if validSystemID(id) {
			return true
		}
	}
	return false
}

// A peer's live DCS must carry our already pinned identity. A larger etcd
// membership, a familiar name, or an empty /initialize key is never authority,
// save a moving cluster's copy in progress (peerIdentityAccepted). A member
// without an identity joins such a copy, and any other cluster only on proof
// of its database.
func ValidatePeerCluster(ctx context.Context, cfg *config.Config, ec *etcdmgr.Client) error {
	got, err := ec.Get(ctx, keys.PatroniInitialize(cfg.PatroniScope))
	if err != nil {
		return err
	}
	_, moving, _ := cfg.MoveSource()
	copyRunning := false
	if got == "" && moving {
		lease, err := ec.GetRevisioned(ctx, keys.MoveClone(cfg.PatroniScope))
		if err != nil {
			return err
		}
		copyRunning = lease.ModRev != 0
	}
	id, err := ExpectedSystemID(cfg)
	if copyRunning && AwaitsCopy(cfg, err) {
		return nil
	}
	if errors.Is(err, errUnknownIdentity) {
		id, err = learnReplacementIdentity(ctx, cfg, ec)
	}
	if err != nil {
		return err
	}
	if !peerIdentityAccepted(got, id, moving, copyRunning) {
		return fmt.Errorf("peer DCS identity %q differs from expected %s", got, id)
	}
	return nil
}

func EtcdHasLocalState(dataDir string) bool {
	// WAL-only state is still durable state: never silently discard a partially
	// written or recoverable member just because snap/db is absent.
	entries, err := os.ReadDir(filepath.Join(dataDir, "member"))
	return err == nil && len(entries) > 0
}

// Archived Raft data is retained for inspection, but cannot vote or serve DCS.
// Unknown files and any active member state still block total-DCS recovery.
func etcdRecoveryDataEmpty(dataDir string) bool {
	entries, err := os.ReadDir(dataDir)
	if os.IsNotExist(err) {
		return true
	}
	if err != nil {
		return false
	}
	for _, entry := range entries {
		switch entry.Name() {
		case ".etcd3_api", etcdMarkFile, ".flux-pg-identity.json", filepath.Base(paths.PlacementCohort), filepath.Base(paths.PatroniTTL):
			if !entry.Type().IsRegular() {
				return false
			}
		case ".flux-etcd-archives":
			if !entry.IsDir() {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// ReplaceEtcdState has write make new etcd state in a directory of its own and
// puts it in the place of this member's, which goes to the archives. What the
// agent keeps beside etcd's state stays.
func ReplaceEtcdState(dataDir string, write func(into string) error) error {
	archive := filepath.Join(dataDir, ".flux-etcd-archives", strconv.FormatInt(time.Now().UnixNano(), 10))
	if err := os.MkdirAll(archive, 0o700); err != nil {
		return err
	}
	made := filepath.Join(archive, "new")
	if err := write(made); err != nil {
		return err
	}
	if err := os.Rename(filepath.Join(dataDir, "member"), filepath.Join(archive, "member")); err != nil {
		return err
	}
	if err := os.Rename(filepath.Join(made, "member"), filepath.Join(dataDir, "member")); err != nil {
		return err
	}
	return os.Remove(made)
}

func ArchiveEtcdData(dataDir string) error {
	entries, err := os.ReadDir(dataDir)
	if err != nil {
		return err
	}
	dest := filepath.Join(dataDir, ".flux-etcd-archives", strconv.FormatInt(time.Now().UnixNano(), 10))
	if err := os.MkdirAll(dest, 0700); err != nil {
		return err
	}
	for _, entry := range entries {
		switch entry.Name() {
		case ".flux-etcd-archives", ".flux-pg-identity.json", filepath.Base(paths.PatroniTTL):
			continue // this member's own, not etcd's
		}
		if err := os.Rename(filepath.Join(dataDir, entry.Name()), filepath.Join(dest, entry.Name())); err != nil {
			return err
		}
	}
	return nil
}
