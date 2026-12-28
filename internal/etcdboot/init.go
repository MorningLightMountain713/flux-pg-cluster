package etcdboot

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/files"
	"github.com/RunOnFlux/flux-pg-cluster/internal/fluxapi"
	"github.com/RunOnFlux/flux-pg-cluster/internal/identity"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
	"github.com/RunOnFlux/flux-pg-cluster/internal/move"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
	"github.com/RunOnFlux/flux-pg-cluster/internal/patronicfg"
	"github.com/RunOnFlux/flux-pg-cluster/internal/pgdata"
	"github.com/RunOnFlux/flux-pg-cluster/internal/settings"
)

// RunInit runs once as the container starts, before the supervisor starts
// anything: it settles what this member is called and who its peers are,
// derives the certificates, renders Patroni's configuration and writes the
// cluster environment file every other program reads.
func RunInit(args []string) {
	pkglog.Section("FLUX PG CLUSTER — DYNAMIC PATRONI CLUSTER (Go agent)")
	if err := containerWait().begin(); err != nil {
		pkglog.Warnf("note the start of the wait before Patroni: %v", err)
	}
	initVolume()
	warnOfEtcdMount()

	cfg := config.FromEnv()
	initSettingNames()
	node := initAppName(cfg)
	initRefuseUnsafeSpec(cfg)
	settings.RecordContainerRuns(func() (string, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return fluxapi.New(cfg.FluxAPIURL).SpecHash(ctx, cfg.AppName)
	})
	initMembers(cfg, node)
	initClusterSettings(cfg)
	if cfg.TLSEnabled {
		initCertificates(cfg)
	}
	patronicfg.ApplyDCSConfigThroughPeers(cfg)
	initMoveSource(cfg)
	initPatroniConfig(cfg)
	initDirectories()

	pkglog.Section("WRITING CLUSTER ENV FILE")
	if err := cfg.WriteClusterEnv(); err != nil {
		pkglog.Fatalf("write cluster env: %v", err)
	}
	pkglog.Infof("wrote %s", config.ClusterEnvFile)
	pkglog.Section("INITIALIZATION COMPLETE")
}

// initSettingNames says which settings the specification gives under a former
// name, and which of its settings no longer do anything.
func initSettingNames() {
	for _, f := range config.FormerNamesInUse() {
		if f.Overruled {
			pkglog.Warnf("%s and its former name %s are both set, to different values: %s stands", f.Name, f.Former, f.Name)
		} else {
			pkglog.Infof("%s is set under its former name %s", f.Name, f.Former)
		}
	}
	for _, name := range config.SettingsWithoutEffect() {
		pkglog.Warnf("%s is set and has no effect", name)
	}
}

// initVolume clears what the previous container left and finds the data
// directory, before the supervisor starts PostgreSQL.
func initVolume() {
	if err := pgdata.RemoveStaleSocketLocks(paths.PostgresSockets); err != nil {
		pkglog.Fatalf("remove the previous container's socket locks: %v", err)
	}
	if pgdata.LayoutMoveInProgress(paths.PostgresMount) {
		dest, err := pgdata.MoveRootCluster(paths.PostgresMount, "")
		if err != nil {
			pkglog.Fatalf("finish moving the cluster into the versioned layout: %v", err)
		}
		pkglog.Infof("finished moving the cluster into %s", dest)
	}
	if _, _, err := pgdata.LocateDataDir(paths.PostgresMount); err != nil {
		pkglog.Fatalf("PostgreSQL data directory: %v", err)
	}
	if data, err := os.ReadFile(paths.ImageVersion); err == nil {
		pkglog.Infof("version: %s", strings.TrimSpace(string(data)))
	}
}

// initAppName settles the app's name. APP_NAME in the environment decides.
// Otherwise Flux's hostinfo is asked until it answers: its service may not be
// up when the container starts, and one failed look would put the fallback
// name into the cluster environment, where the members' identity signatures
// would then disagree. It returns hostinfo's answer, empty where it was not
// asked or did not answer.
func initAppName(cfg *config.Config) hostInfo {
	if explicitAppName := config.GivenAppName(); explicitAppName != "" {
		cfg.AppName = explicitAppName
		pkglog.Infof("APP_NAME from environment: %s", cfg.AppName)
		return hostInfo{}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	node := discoverHostInfo(ctx, time.Second, 5*time.Second)
	cancel()
	if node.AppName != "" {
		cfg.AppName = node.AppName
		pkglog.Infof("APP_NAME resolved from hostinfo API: %s", node.AppName)
	} else {
		pkglog.Warnf("hostinfo APP_NAME discovery timed out — using fallback: %s", cfg.AppName)
	}
	return node
}

// initRefuseUnsafeSpec ends the start for a spec that is not private or whose
// passwords Patroni's SQL cannot carry.
func initRefuseUnsafeSpec(cfg *config.Config) {
	if err := identity.CheckSpecPrivacy(cfg, false); err != nil {
		pkglog.Fatalf("refusing to start: %v", err)
	}

	if strings.Contains(cfg.PostgresSuperuserPassword, "$") {
		pkglog.Fatalf("POSTGRES_SUPERUSER_PASSWORD contains '$' which breaks Patroni's SQL")
	}
	if strings.Contains(cfg.PostgresReplicationPassword, "$") {
		pkglog.Fatalf("POSTGRES_REPLICATION_PASSWORD contains '$' which breaks Patroni's SQL")
	}
}

// initMembers finds this member's address and the cluster's members: Flux's
// list, joined with the members the data remembers.
func initMembers(cfg *config.Config, node hostInfo) {
	pkglog.Section("IP DISCOVERY")
	memberAddress, err := discoverMemberAddress(node)
	if err != nil {
		pkglog.Fatalf("could not discover MEMBER_ADDRESS: %v", err)
	}
	cfg.MemberAddress = memberAddress
	pkglog.Infof("MEMBER_ADDRESS: %s", memberAddress)

	pkglog.Section("FLUX API DISCOVERY")
	ips, err := member.DiscoverClusterIPs(cfg)
	if err != nil {
		pkglog.Warnf("Flux API lookup failed: %v — falling back to MEMBER_ADDRESS only", err)
		ips = []string{memberAddress}
	}
	if len(ips) == 0 {
		pkglog.Warnf("No cluster IPs from API, using MEMBER_ADDRESS only")
		ips = []string{memberAddress}
	}
	if err := identity.RestoreReplacementIdentity(cfg, paths.ReplacementIdentity); err != nil {
		pkglog.Fatalf("replacement identity: %v", err)
	}
	if err := identity.DropReturnedMembers(pgdata.DataDir(), ips); err != nil {
		pkglog.Fatalf("former members: %v", err)
	}
	ips, err = identity.DiscoveryIPsAt(cfg, pgdata.DataDir(), ips)
	if err != nil {
		pkglog.Fatalf("load durable cluster membership: %v", err)
	}
	if files.Exists(filepath.Join(pgdata.DataDir(), "global", "pg_control")) {
		id, err := identity.ExpectedSystemID(cfg)
		if err != nil {
			pkglog.Fatalf("cluster identity: %v", err)
		}
		cfg.ExpectedSystemID = id
	}
	cfg.ClusterIPs = ips
	pkglog.Infof("Cluster IPs: %v", ips)
}

// initClusterSettings names this member and lays out etcd's cluster.
func initClusterSettings(cfg *config.Config) {
	pkglog.Section("CLUSTER CONFIGURATION GENERATION")
	cfg.MemberName = member.NodeNameFromIP(cfg.MemberAddress)
	buildEtcdConfig(cfg)
	if err := identity.RememberClusterAt(cfg, pgdata.DataDir(), member.CandidateIPs(cfg)); err != nil {
		pkglog.Fatalf("persist cluster identity: %v", err)
	}
	pkglog.Infof("MEMBER_NAME: %s", cfg.MemberName)
	pkglog.Infof("ETCD_HOSTS: %s", cfg.EtcdHosts)
	pkglog.Infof("ETCD_INITIAL_CLUSTER: %s", cfg.EtcdInitialCluster)

	if err := identity.DefaultPasswordProblem(cfg); err != nil {
		pkglog.Warnf("SECURITY: %v", err)
	}
}

// initCertificates derives the cluster's certificates, the source's while this
// cluster moves or after it moved, and the bundle of CAs its members trust.
func initCertificates(cfg *config.Config) {
	pkglog.Section("SSL CERTIFICATE GENERATION")
	if cfg.TLSCASecret == "" {
		pkglog.Fatalf("TLS_ENABLED=true but TLS_CA_SECRET is empty")
	}
	if err := member.RunCertsScript(paths.CertsScript, cfg, cfg.AppName, paths.ClusterCerts); err != nil {
		pkglog.Fatalf("certificate generation failed: %v", err)
	}
	pkglog.Infof("certificate generation complete")
	if src, moving, err := cfg.MoveSource(); err != nil {
		pkglog.Fatalf("move: %v", err)
	} else if moving {
		if err := member.RunCertsScript(paths.CertsScript, cfg, src.App, paths.SourceCerts); err != nil {
			pkglog.Fatalf("certificates of the move's source %s: %v", src.App, err)
		}
		pkglog.Infof("certificates of the move's source %s derived", src.App)
	} else if h, err := identity.ReadHistory(pgdata.DataDir()); err == nil && h.MovedFrom != "" && h.MovedFrom != cfg.AppName {
		// The app this cluster came from follows it as the way back, and a
		// member not yet restarted without MOVE_FROM still shows its certificate.
		if err := member.RunCertsScript(paths.CertsScript, cfg, h.MovedFrom, paths.SourceCerts); err != nil {
			pkglog.Warnf("certificates of %s, which this cluster moved from: %v", h.MovedFrom, err)
		}
	}
	if err := member.WritePeerCABundle(paths.PeerCABundle, member.PeerCAs(cfg)...); err != nil {
		pkglog.Fatalf("peer CA bundle: %v", err)
	}
}

// initMoveSource finds a move's source members and, for a member that may have
// to copy it, the database the source runs. Only such a member needs the
// source: one with data, or whose cluster has a database, starts without it.
func initMoveSource(cfg *config.Config) {
	src, moving, _ := cfg.MoveSource()
	if !moving {
		return
	}
	_, hasData, err := pgdata.LocateDataDir(paths.PostgresMount)
	if err != nil {
		pkglog.Fatalf("PostgreSQL data directory: %v", err)
	}
	mayCopy := mayHaveToCopy(cfg, hasData)
	ips, err := moveSourceMembers(cfg, src.App, mayCopy)
	if len(ips) == 0 {
		if mayCopy {
			pkglog.Fatalf("the move's source %s has no member the Flux API knows: %v", src.App, err)
		}
		pkglog.Warnf("the move's source %s has no member the Flux API knows (%v): this member starts without it", src.App, err)
		return
	}
	cfg.MoveFromIPs = ips
	pkglog.Infof("moving from %s: %s", src.App, strings.Join(ips, ","))
	if err := member.RecordMoveSourceIPs(ips); err != nil {
		pkglog.Warnf("record the source's members for WAL restores: %v", err)
	}
	if !mayCopy {
		return
	}
	db, err := move.ReadSourceDatabase(cfg, src)
	if err != nil {
		pkglog.Fatalf("the move's source database: %v", err)
	}
	if err := pgdata.RecordMajorToClone(db.Major); err != nil {
		pkglog.Fatalf("record the move's source major: %v", err)
	}
	cfg.MoveSourceSystemID = db.SystemID
	pkglog.Infof("%s runs PostgreSQL %s, cluster %s: this member runs that major to copy and follow it", src.App, db.Major, db.SystemID)
}

// mayHaveToCopy reports whether a moving cluster's member may be the one that
// copies the source: it has no data, and no other member says that the cluster
// has a database.
func mayHaveToCopy(cfg *config.Config, hasData bool) bool {
	return !hasData && !identity.ClusterHasDatabase(cfg)
}

// moveSourceMembers are the source's members by the Flux API, which is asked
// for a minute when this member cannot start without them and once otherwise.
func moveSourceMembers(cfg *config.Config, app string, needed bool) ([]string, error) {
	if needed {
		return member.DiscoverAppIPs(cfg, app)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return fluxapi.New(cfg.FluxAPIURL).ListIPs(ctx, app)
}

// initPatroniConfig chooses the PostgreSQL major and renders Patroni's
// configuration.
func initPatroniConfig(cfg *config.Config) {
	pkglog.Section("PATRONI CONFIGURATION GENERATION")
	plan, err := pgdata.CurrentPostgresPlan()
	if err != nil {
		pkglog.Fatalf("choose PostgreSQL major: %v", err)
	}
	pgBinDir := filepath.Join(paths.PostgresRoot, plan.Run, "bin")
	dataDir, err := pgdata.NewClusterDataDir()
	if err != nil {
		pkglog.Fatalf("PostgreSQL data directory: %v", err)
	}
	pkglog.Infof("PostgreSQL %s, bin_dir %s, data_dir %s", plan.Run, pgBinDir, dataDir)
	if plan.UpgradeTo != "" {
		pkglog.Infof("POSTGRES_MAJOR asks for PostgreSQL %s; the cluster upgrades once every member's spec asks for it and its image carries it", plan.UpgradeTo)
	}
	if err := os.MkdirAll(filepath.Dir(paths.PatroniConfig), 0o755); err != nil {
		pkglog.Fatalf("mkdir patroni dir: %v", err)
	}
	if err := patronicfg.RenderPatroniConfig(paths.PatroniTemplate, paths.PatroniConfig, cfg, pgBinDir, dataDir); err != nil {
		pkglog.Fatalf("render patroni config: %v", err)
	}
	// patroni-start, which runs as postgres, sets this member's priority in it.
	if err := exec.Command("chown", "postgres:postgres", paths.PatroniConfig).Run(); err != nil {
		pkglog.Warnf("give %s to postgres: %v", paths.PatroniConfig, err)
	}
	pkglog.Infof("patroni.yml written to %s", paths.PatroniConfig)
}

// initDirectories makes the data directories and gives PostgreSQL's to the
// postgres user.
func initDirectories() {
	if err := os.MkdirAll(paths.PostgresMount, 0o700); err != nil {
		pkglog.Errorf("mkdir postgres data: %v", err)
	}
	_ = exec.Command("chown", "-R", "postgres:postgres", paths.PostgresMount).Run()
	_ = exec.Command("chmod", "700", paths.PostgresMount).Run()

	if err := os.MkdirAll(paths.EtcdData, 0o700); err != nil {
		pkglog.Errorf("mkdir etcd data: %v", err)
	}
}

// memberAddressEchoes are services on the internet that answer a caller with
// the address its request came from.
var memberAddressEchoes = []string{"http://ifconfig.me", "http://ipinfo.io/ip"}

// hostInfoAddressWait is how long Flux's hostinfo is asked for the address
// alone, where the app's name was given and hostinfo not yet asked.
var hostInfoAddressWait = 20 * time.Second

// discoverMemberAddress is this member's address. MEMBER_ADDRESS decides where
// the deployment sets it. On Flux it is the address the node is listed at,
// which Flux's hostinfo gives and the member list holds: node is hostinfo's
// answer when it was asked for the app's name. The address a request to the
// internet leaves from can be another one (a second uplink, an outbound VPN),
// so an echo service is asked only where hostinfo does not answer, a
// deployment outside Flux; last comes the first interface's address.
func discoverMemberAddress(node hostInfo) (string, error) {
	if ip := config.GivenMemberAddress(); ip != "" {
		if net.ParseIP(ip) == nil {
			return "", fmt.Errorf("MEMBER_ADDRESS=%q is not an address", ip)
		}
		return ip, nil
	}
	if node.AppName == "" {
		ctx, cancel := context.WithTimeout(context.Background(), hostInfoAddressWait)
		node = discoverHostInfo(ctx, time.Second, 5*time.Second)
		cancel()
	}
	if net.ParseIP(node.IP) != nil {
		pkglog.Infof("MEMBER_ADDRESS from Flux's hostinfo, the address the node is listed at")
		return node.IP, nil
	}
	for _, url := range memberAddressEchoes {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			cancel()
			continue
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 256))
		resp.Body.Close()
		cancel()
		ip := strings.TrimSpace(string(body))
		if net.ParseIP(ip) != nil {
			pkglog.Infof("MEMBER_ADDRESS from %s: Flux's hostinfo gave none", url)
			return ip, nil
		}
	}
	if ip := pickFirstNonLoopbackIP(); ip != "" {
		pkglog.Warnf("MEMBER_ADDRESS is the first interface's: neither Flux's hostinfo nor an echo service gave one")
		return ip, nil
	}
	return "", errors.New("no address found: set MEMBER_ADDRESS")
}

func pickFirstNonLoopbackIP() string {
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return ""
	}
	for _, a := range addrs {
		ip, _, err := net.ParseCIDR(a.String())
		if err != nil {
			continue
		}
		if ip.IsLoopback() {
			continue
		}
		v4 := ip.To4()
		if v4 != nil {
			return v4.String()
		}
	}
	return ""
}

// hostInfo is what a Flux node tells an app's container about itself.
type hostInfo struct {
	AppName string // the app this container belongs to
	IP      string // the address the node is listed at on the Flux network
}

// hostInfoURL is where FluxOS serves hostinfo to an app's containers.
var hostInfoURL = "http://fluxnode.service:16101/hostinfo"

// hostInfoProbe asks hostinfo once.
var hostInfoProbe = tryGetHostInfo

// discoverHostInfo asks Flux's hostinfo until it names the app or ctx ends:
// its service may not be up when the container starts.
func discoverHostInfo(ctx context.Context, initialDelay, maxDelay time.Duration) hostInfo {
	if initialDelay <= 0 {
		initialDelay = time.Second
	}
	if maxDelay < initialDelay {
		maxDelay = initialDelay
	}
	delay := initialDelay
	for {
		probeCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		node := hostInfoProbe(probeCtx)
		cancel()
		if node.AppName != "" {
			return node
		}

		pkglog.Infof("Flux hostinfo unavailable; retrying in %s", delay)
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return hostInfo{}
		case <-timer.C:
		}
		if delay < maxDelay {
			delay += time.Second
			if delay > maxDelay {
				delay = maxDelay
			}
		}
	}
}

// tryGetHostInfo performs one hostinfo request. An answer that is not a
// success, as while the node does not know its address yet, is empty.
func tryGetHostInfo(ctx context.Context) hostInfo {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, hostInfoURL, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return hostInfo{}
	}
	defer resp.Body.Close()
	var answer struct {
		Status string `json:"status"`
		Data   struct {
			AppName string `json:"appName"`
			IP      string `json:"ip"`
		} `json:"data"`
	}
	if json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&answer) != nil || answer.Status != "success" {
		return hostInfo{}
	}
	return hostInfo{AppName: answer.Data.AppName, IP: answer.Data.IP}
}

func buildEtcdConfig(cfg *config.Config) {
	ips := make([]string, len(cfg.ClusterIPs))
	copy(ips, cfg.ClusterIPs)
	// Ensure MEMBER_ADDRESS is included (mirrors entrypoint.sh)
	have := false
	for _, ip := range ips {
		if ip == cfg.MemberAddress {
			have = true
			break
		}
	}
	if !have {
		ips = append(ips, cfg.MemberAddress)
		pkglog.Warnf("MEMBER_ADDRESS %s not in Flux API list — added it", cfg.MemberAddress)
	}
	sort.Strings(ips)
	cfg.ClusterIPs = ips

	cfg.EtcdHosts, cfg.EtcdInitialCluster = member.BuildEtcdTopology(cfg, ips)
	cfg.PatroniEtcdHosts = PatroniEtcdHosts(cfg, ips)
}

// patroniOtherEtcds is how many other members' etcds Patroni may use. Patroni
// divides a request's time between its endpoints, so more would leave each too
// little on a long link.
const patroniOtherEtcds = 2

// PatroniEtcdHosts are Patroni's etcd endpoints: this member's own over
// loopback, then the next members' in address order. While the link to the
// member leading etcd is cut, this member's etcd has no leader and the
// others' have. Its own public address is left out: a router without hairpin
// NAT refuses it.
func PatroniEtcdHosts(cfg *config.Config, ips []string) string {
	var after, before []string
	for _, ip := range ips {
		if ip > cfg.MemberAddress {
			after = append(after, ip)
		} else if ip < cfg.MemberAddress {
			before = append(before, ip)
		}
	}
	sort.Strings(after)
	sort.Strings(before)
	others := append(after, before...)
	hosts := []string{fmt.Sprintf("127.0.0.1:%d", cfg.EtcdClientPort)}
	for _, ip := range others[:min(len(others), patroniOtherEtcds)] {
		hosts = append(hosts, fmt.Sprintf("%s:%d", ip, cfg.HostEtcdClientPort))
	}
	return strings.Join(hosts, ",")
}
