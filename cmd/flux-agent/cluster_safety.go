package main

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	"github.com/RunOnFlux/flux-pg-cluster/internal/files"
	"github.com/RunOnFlux/flux-pg-cluster/internal/fluxapi"
	"github.com/RunOnFlux/flux-pg-cluster/internal/keys"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
	"github.com/RunOnFlux/flux-pg-cluster/internal/pg"
)

func newDCSBootstrapToken(base string) (string, error) {
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return "", err
	}
	return base + "-" + hex.EncodeToString(nonce[:]), nil
}

// Patroni caches Raft terms in memory. A brand-new DCS can legitimately have a
// lower term; reset that client only after the pinned PostgreSQL identity has
// been verified. This marker belongs to the local Patroni process, not PGDATA.
func reconcilePatroniDCSEpoch(cfg *config.Config, ec *etcdmgr.Client, marker string, restart func() error) error {
	old, err := os.ReadFile(marker)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := validatePeerCluster(ctx, cfg, ec); err != nil {
		return err
	}
	id, err := ec.ClusterID(ctx)
	if err != nil {
		return err
	}
	if strings.TrimSpace(string(old)) == id {
		return nil
	}
	if err := restart(); err != nil {
		return err
	}
	// The marker is owned by postgres in sticky /tmp. Root must not open it
	// with O_CREAT (fs.protected_regular rejects that), or every loop retries
	// an already successful restart. Preserve its owner for the next startup.
	f, err := os.OpenFile(marker, os.O_WRONLY|os.O_TRUNC|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return err
	}
	if _, err = f.WriteString(id + "\n"); err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	return closeErr
}

// This identity is inherited by physical replicas. It is evidence about this
// database, not an election service. EXPECTED_POSTGRES_SYSTEM_ID in deployment
// configuration is what protects entirely new replacement volumes.
type clusterHistory struct {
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

// historyVersionFor is the version a history with this lineage is written as.
func historyVersionFor(lineage []string) int {
	if len(lineage) == 0 {
		return 1
	}
	return historyVersion
}

// identityAccepts reports whether an identity pinned before a major upgrade,
// or the cluster's current one, names the cluster h describes.
func identityAccepts(pin string, h clusterHistory) bool {
	return pin == h.SystemID || slices.Contains(h.Lineage, pin)
}

func historyPath(dataDir string) string { return filepath.Join(dataDir, ".flux-agent", "cluster.json") }

func readHistory(dataDir string) (clusterHistory, error) {
	var h clusterHistory
	b, err := os.ReadFile(historyPath(dataDir))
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

func readPGSystemID(dataDir string) (string, error) {
	bin, err := discoverPostgresBinDir()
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

func expectedSystemIDAt(cfg *config.Config, dataDir string) (string, error) {
	id := cfg.ExpectedSystemID
	if id != "" && !validSystemID(id) {
		return "", errors.New("EXPECTED_POSTGRES_SYSTEM_ID must be a PostgreSQL system identifier")
	}
	h, err := readHistory(dataDir)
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
		local, err := readPGSystemID(dataDir)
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

func expectedSystemID(cfg *config.Config) (string, error) {
	id, err := expectedSystemIDAt(cfg, pgDataDir())
	if errors.Is(err, errUnknownIdentity) {
		return learnedSystemID(cfg, pgDataDir(), paths.ReplacementIdentity)
	}
	return id, err
}

func rememberClusterAt(cfg *config.Config, dataDir string, ips []string) error {
	if !files.Exists(filepath.Join(dataDir, "global", "pg_control")) {
		return nil
	}
	id, err := expectedSystemIDAt(cfg, dataDir)
	if err != nil {
		return err
	}
	h, err := readHistory(dataDir)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	return storeHistory(dataDir, rememberedHistory(cfg, h, id, ips))
}

// rememberedHistory is h with these addresses remembered too.
func rememberedHistory(cfg *config.Config, h clusterHistory, id string, ips []string) clusterHistory {
	h.Version, h.App, h.Scope, h.SystemID = historyVersionFor(h.Lineage), cfg.AppName, cfg.PatroniScope, id
	h.Members = unionIPs(h.Members, ips)
	return h
}

// updateHistory applies change to the history of an existing database and stores
// what it changed. A member without a history has nothing to update.
func updateHistory(dataDir string, change func(*clusterHistory)) error {
	h, err := readHistory(dataDir)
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
	return storeHistory(dataDir, h)
}

func storeHistory(dataDir string, h clusterHistory) error {
	b, err := json.MarshalIndent(h, "", "  ")
	if err != nil {
		return err
	}
	if err = files.WriteAtomic(historyPath(dataDir), b); err != nil {
		return err
	}
	// The agent runs as root; Patroni/basebackup must be able to copy history.
	if os.Geteuid() == 0 {
		info, err := os.Stat(dataDir)
		if err != nil {
			return err
		}
		if st, ok := info.Sys().(*syscall.Stat_t); ok {
			if err := os.Chown(filepath.Dir(historyPath(dataDir)), int(st.Uid), int(st.Gid)); err != nil {
				return err
			}
			return os.Chown(historyPath(dataDir), int(st.Uid), int(st.Gid))
		}
	}
	return nil
}

func unionIPs(groups ...[]string) []string {
	seen := map[string]bool{}
	for _, group := range groups {
		for _, ip := range group {
			ip = strings.TrimSpace(ip)
			if net.ParseIP(ip) != nil {
				seen[ip] = true
			}
		}
	}
	var ips []string
	for ip := range seen {
		ips = append(ips, ip)
	}
	sort.Strings(ips)
	return ips
}

func discoveryIPsAt(cfg *config.Config, dataDir string, discovered []string) ([]string, error) {
	h, err := readHistory(dataDir)
	if err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	if err == nil && (h.App != cfg.AppName || h.Scope != cfg.PatroniScope) {
		return nil, errors.New("persisted membership belongs to another app/scope")
	}
	ips := unionIPs(discovered, candidateIPs(cfg), otherIPsFromInitialCluster(cfg.EtcdInitialCluster, ""), h.Members, config.List(cfg.ClusterSeedIPs), []string{cfg.MyIP})
	retired := config.List(cfg.RetiredClusterIPs)
	var active []string
	for _, ip := range ips {
		if ip == cfg.MyIP || !slices.Contains(retired, ip) {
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

// A peer's live DCS must carry our already pinned identity. A larger etcd
// membership, a familiar name, or an empty /initialize key is never authority,
// save a moving cluster's copy in progress (peerIdentityAccepted).
func validatePeerCluster(ctx context.Context, cfg *config.Config, ec *etcdmgr.Client) error {
	id, err := expectedSystemID(cfg)
	if errors.Is(err, errUnknownIdentity) {
		id, err = learnReplacementIdentity(ctx, cfg, ec)
	}
	if err != nil {
		return err
	}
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
	if !peerIdentityAccepted(got, id, moving, copyRunning) {
		return fmt.Errorf("peer DCS identity %q differs from expected %s", got, id)
	}
	return nil
}

func etcdHasLocalState(dataDir string) bool {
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
		case ".etcd3_api", ".flux-pg-identity.json", filepath.Base(paths.PlacementCohort), filepath.Base(paths.PatroniTTL), filepath.Base(paths.EtcdVoters):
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

func archiveEtcdData(dataDir string) error {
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

func clusterMemberReachable(cfg *config.Config, ip string) bool {
	host := ip
	port := cfg.HostEtcdClientPort
	if ip == cfg.MyIP {
		host = "127.0.0.1"
		port = cfg.EtcdClientPort
	}
	if etcdHealthReachable(fmt.Sprintf("%s://%s:%d", cfg.EtcdProtocol(), host, port), cfg) {
		return true
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := probePeerIdentity(ctx, cfg, ip)
	if err == nil {
		return true
	}
	// Positive legacy Patroni liveness also prevents eviction during rollout;
	// an unsigned response can never authorize recovery or identity adoption.
	pc := member.PeerPatroni(cfg)
	defer pc.Close()
	return pc.IsAlive(ctx, ip)
}

func anyDCSQuorum(cfg *config.Config) bool {
	for _, ip := range unionIPs(candidateIPs(cfg), []string{cfg.MyIP}) {
		host, port := ip, cfg.HostEtcdClientPort
		if ip == cfg.MyIP {
			host, port = "127.0.0.1", cfg.EtcdClientPort
		}
		ec := member.EtcdAt(cfg, host, port)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, err := ec.Get(ctx, keys.QuorumProbe)
		cancel()
		if err == nil {
			return true
		}
	}
	return false
}

func runCreateCluster(args []string) {
	fs := flag.NewFlagSet("create-cluster", flag.ExitOnError)
	confirm := fs.String("confirm-new-cluster", "", "application name; authorizes first creation only")
	token := fs.String("operator-token-file", "", "one-time file containing at least 32 random characters; consumed before initdb")
	_ = fs.Parse(args)
	cfg := config.FromEnv()
	dataDir, err := newClusterDataDir()
	if err != nil {
		pkglog.Fatalf("cluster creation refused: %v", err)
	}
	if err := createCluster(cfg, paths.PostgresMount, dataDir, *confirm, *token); err != nil {
		pkglog.Fatalf("cluster creation refused: %v", err)
	}
	id, err := readPGSystemID(dataDir)
	if err != nil {
		pkglog.Fatalf("read created identity: %v", err)
	}
	fmt.Printf("EXPECTED_POSTGRES_SYSTEM_ID=%s\n", id)
}

func createCluster(cfg *config.Config, mount, dataDir, confirm, tokenFile string) error {
	if confirm == "" || confirm != cfg.AppName {
		return errors.New("--confirm-new-cluster must exactly match APP_NAME")
	}
	if cfg.ExpectedSystemID != "" {
		return errors.New("deployment already has an expected identity; restore it instead")
	}
	if err := checkSpecPrivacy(cfg, true); err != nil {
		return err
	}
	if !directoryIsEmpty(mount) {
		return errors.New("the PostgreSQL volume is not strictly empty; refusing reinitialization")
	}
	if cfg.FluxAPIURL != "" {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		count, err := fluxapi.New(cfg.FluxAPIURL).InstanceCount(ctx, cfg.AppName)
		cancel()
		// The operator's command also runs where no Flux API answers; the
		// declared size is enforced when it can be read.
		if err != nil {
			pkglog.Warnf("cannot read the app's instance count (%v); creating without the size check", err)
		} else if problem := clusterSizeProblem(count); problem != "" {
			return errors.New(problem)
		}
	}
	token, err := os.ReadFile(tokenFile)
	if err != nil {
		return err
	}
	if len(strings.TrimSpace(string(token))) < 32 {
		return errors.New("operator token must contain at least 32 random characters")
	}
	// O_EXCL also prevents concurrent invocations and reuse after a failed initdb.
	used, err := os.OpenFile(tokenFile+".consumed", os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return fmt.Errorf("consume operator token: %w", err)
	}
	if err = used.Sync(); err != nil {
		used.Close()
		return err
	}
	if err = used.Close(); err != nil {
		return err
	}
	if err = os.Remove(tokenFile); err != nil {
		return err
	}
	return initializePostgresCluster(cfg, mount, dataDir)
}

// Both the explicit operator command and the unanimously authorized automatic
// path share the same non-destructive initializer. A local lock, beside the
// volume rather than in it, also prevents an operator command racing the
// supervised bootstrap process. mount is the PostgreSQL volume, which must be
// strictly empty; dataDir is the new cluster's directory inside it.
func initializePostgresCluster(cfg *config.Config, mount, dataDir string) error {
	if err := defaultPasswordProblem(cfg); err != nil {
		return err
	}
	lock, err := os.OpenFile(mount+".create.lock", os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return fmt.Errorf("another database creation is in progress: %w", err)
	}
	defer syscall.Flock(int(lock.Fd()), syscall.LOCK_UN)
	if cfg.ExpectedSystemID != "" || !directoryIsEmpty(mount) {
		return errors.New("database identity or a nonempty PostgreSQL volume blocks initialization")
	}
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return err
	}
	bin, err := discoverPostgresBinDir()
	if err != nil {
		return err
	}
	pw, err := os.CreateTemp("", "flux-initdb-password-*")
	if err != nil {
		return err
	}
	defer os.Remove(pw.Name())
	if _, err = pw.WriteString(cfg.PostgresSuperuserPassword + "\n"); err != nil {
		pw.Close()
		return err
	}
	if err = pw.Close(); err != nil {
		return err
	}
	cmdArgs := []string{filepath.Join(bin, "initdb"), "-D", dataDir, "--username=postgres", "--encoding=UTF8", "--data-checksums", "--auth-host=" + passwordEncryption, "--auth-local=peer", "--pwfile=" + pw.Name()}
	if os.Geteuid() == 0 {
		if out, err := exec.Command("chown", "postgres:postgres", pw.Name(), dataDir).CombinedOutput(); err != nil {
			return fmt.Errorf("set initdb ownership: %w: %s", err, out)
		}
	}
	cmd := pg.Command(context.Background(), cmdArgs[0], cmdArgs[1:]...)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Run(); err != nil {
		return err
	}
	// Existing-PGDATA startup can receive DCS configuration while PostgreSQL is
	// still starting, before Patroni applies dynamic HBA changes. Seed the same
	// access rules as the normal bootstrap so cloning never depends on that race.
	created := loginRules{TLS: cfg.SSLEnabled, Members: cfg.ClientAccess != accessAny, Certs: cfg.SSLEnabled, Addresses: accessAddresses(cfg)}
	if err := os.WriteFile(filepath.Join(dataDir, "pg_hba.conf"), []byte(strings.Join(created.lines(), "\n")+"\n"), 0600); err != nil {
		return err
	}
	if err := rememberClusterAt(cfg, dataDir, unionIPs(config.List(cfg.ClusterSeedIPs), candidateIPs(cfg),
		otherIPsFromInitialCluster(cfg.EtcdInitialCluster, ""))); err != nil {
		return err
	}
	if err := updateHistory(dataDir, func(h *clusterHistory) { h.ClientAccess = accessMembers }); err != nil {
		return err
	}
	// Existing-PGDATA startup bypasses Patroni's post_bootstrap callback. Record
	// the one-time application setup so the healthy primary performs it via SQL.
	return os.WriteFile(firstCreationMarker(dataDir), []byte("pending\n"), 0644)
}

// firstCreationMarker exists from a database's creation until its first primary
// has set up the application's role and database.
func firstCreationMarker(dataDir string) string {
	return filepath.Join(dataDir, ".flux-agent", "first-creation")
}

// Patroni has no independent initdb fallback. The bootstrap candidate must
// preinitialize an authorized empty deployment; other nodes clone that seed.
func runRefuseInitDB() {
	pkglog.Fatalf("Patroni cannot run initdb; use the opt-in all-empty bootstrap policy, flux-agent create-cluster, or restore the pinned cluster")
}

// postgresHome is the postgres user's home, which Patroni and PostgreSQL get
// as HOME.
const postgresHome = "/var/lib/postgresql"

// adoptClusterEnv gives the environment the cluster environment file's value
// for every setting the environment already has. Patroni and PostgreSQL
// inherit it: what init and the cycle settled on stands over what the
// container was started with, and nothing the container lacks is added.
func adoptClusterEnv(values [][2]string) {
	for _, kv := range values {
		if _, has := os.LookupEnv(kv[0]); has {
			_ = os.Setenv(kv[0], kv[1])
		}
	}
}

// etcdHealthURL is where this member's etcd answers its health check.
func etcdHealthURL(cfg *config.Config) string {
	return fmt.Sprintf("%s://localhost:%d/health", cfg.EtcdProtocol(), cfg.EtcdClientPort)
}

// etcdAnswersHere reports whether this member's etcd answers its health check
// at all, healthy or not, with a certificate of the cluster's CA.
func etcdAnswersHere(cfg *config.Config) bool {
	var tlsCfg *tls.Config
	if cfg.SSLEnabled {
		ca, err := os.ReadFile(paths.ClusterCA)
		if err != nil {
			return false
		}
		cert, err := tls.LoadX509KeyPair(paths.EtcdClientCert, paths.EtcdClientKey)
		if err != nil {
			return false
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(ca) {
			return false
		}
		tlsCfg = &tls.Config{RootCAs: pool, Certificates: []tls.Certificate{cert}}
	}
	_, err := httpStatus(etcdHealthURL(cfg), tlsCfg, 5*time.Second)
	return err == nil
}

// beforePatroni is what comes before Patroni may be started: the pause in
// which a promise this member gave another primary runs out, then the wait for
// this member's etcd. Each stage is a line in Patroni's log.
func beforePatroni(cfg *config.Config, out io.Writer, promise time.Duration, etcdAnswers func() bool, pause func(time.Duration)) {
	pause(promise)
	who := "?"
	if u, err := user.Current(); err == nil {
		who = u.Username
	}
	fmt.Fprintln(out, "PATRONI STARTING:", time.Now().Format("Mon Jan _2 15:04:05 MST 2006"))
	fmt.Fprintln(out, "Config file:", paths.PatroniConfig)
	fmt.Fprintln(out, "User:", who)
	fmt.Fprintln(out, "Waiting for etcd...")
	fmt.Fprintln(out, "Checking etcd health at:", etcdHealthURL(cfg))
	for !etcdAnswers() {
		fmt.Fprintln(out, "Waiting for etcd...")
		pause(2 * time.Second)
	}
	fmt.Fprintln(out, "etcd ready, starting Patroni")
}

func runPatroniStart() {
	cfg, err := member.Load()
	if err != nil {
		pkglog.Fatalf("load cluster environment: %v", err)
	}
	if values, err := config.ClusterEnvValues(); err == nil {
		adoptClusterEnv(values)
	}
	_ = os.Setenv("HOME", postgresHome)
	beforePatroni(cfg, os.Stdout, time.Duration(promiseSeconds(cfg, pgDataDir(), paths.PatroniTTL))*time.Second,
		func() bool { return etcdAnswersHere(cfg) }, time.Sleep)
	_ = os.Remove(paths.PatroniHeld)
	for {
		if err := config.LoadClusterEnv(cfg); err != nil {
			pkglog.Fatalf("reload cluster environment: %v", err)
		}
		if _, err := expectedSystemID(cfg); err != nil {
			pkglog.Errorf("Patroni startup blocked: %v", err)
			_ = os.WriteFile(paths.PatroniHeld, nil, 0o644)
			time.Sleep(10 * time.Second)
			continue
		}
		if why := upgradeHoldsPatroni(cfg); why != "" {
			pkglog.Infof("Patroni startup held: %s", why)
			_ = os.WriteFile(paths.PatroniHeld, nil, 0o644)
			time.Sleep(10 * time.Second)
			continue
		}
		break
	}
	_ = os.Remove(paths.PatroniHeld)
	ec := member.Etcd(cfg)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	id, err := ec.ClusterID(ctx)
	cancel()
	if err != nil {
		pkglog.Fatalf("read Patroni control-plane identity: %v", err)
	}
	if err := os.WriteFile(paths.PatroniDCSIdentity, []byte(id+"\n"), 0600); err != nil {
		pkglog.Fatalf("record Patroni control-plane identity: %v", err)
	}
	// The others take a member seen running without an advert for an earlier
	// image, so the advert comes before Patroni.
	if plan, err := currentPostgresPlan(); err != nil {
		pkglog.Warnf("advertise image: %v", err)
	} else {
		advertiseImage(cfg, ec, plan, &sharedLinks{})
	}
	// PostgreSQL inherits Patroni's stdin. A backend whose synchronous-commit
	// wait ends with the postmaster's death reads its next command from stdin
	// and exits at end of file, as it does under pg_ctl; supervisord's stdin
	// pipe never ends, so the backend would hold the old shared memory and no
	// postmaster could start again.
	if err := stdinFromDevNull(); err != nil {
		pkglog.Fatalf("stdin from /dev/null: %v", err)
	}
	// CPython resolves a bare argv[0] through PATH to locate its venv. Preserve
	// the absolute interpreter name even when a legacy deployment supplies PATH.
	if err := syscall.Exec(paths.PatroniPython, []string{paths.PatroniPython, "-m", "patroni", paths.PatroniConfig}, os.Environ()); err != nil {
		pkglog.Fatalf("start Patroni: %v", err)
	}
}

func runVerifyPromotion() {
	cfg, err := member.Load()
	if err != nil {
		pkglog.Fatalf("promotion config: %v", err)
	}
	if !files.Exists(filepath.Join(pgDataDir(), "global", "pg_control")) {
		pkglog.Fatalf("promotion requires existing PostgreSQL data")
	}
	ec := member.Etcd(cfg)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := validatePeerCluster(ctx, cfg, ec); err != nil {
		pkglog.Fatalf("promotion refused: %v", err)
	}
	systemID, err := readPGSystemID(pgDataDir())
	if err != nil {
		pkglog.Fatalf("promotion refused: %v", err)
	}
	aloneCtx, aloneCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer aloneCancel()
	if why, err := refusePromotionAlone(aloneCtx, cfg, ec); err != nil {
		pkglog.Fatalf("promotion refused: %v", err)
	} else if why != "" {
		pkglog.Fatalf("promotion refused: %s", why)
	}
	claimCtx, claimCancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer claimCancel()
	tli, err := claimTimeline(etcdTimelines{ec: ec, ctx: claimCtx}, cfg.PatroniScope, systemID, cfg.MyName,
		filepath.Join(pgDataDir(), "pg_wal"), filepath.Join(walArchiveDir, systemID))
	if err != nil {
		pkglog.Fatalf("promotion refused: %v", err)
	}
	pkglog.Infof("promotion: timeline %d claimed for this member", tli)
}
