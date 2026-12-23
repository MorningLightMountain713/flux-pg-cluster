package main

import (
	"context"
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
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
)

// runInit performs the one-shot cluster initialization that entrypoint.sh used
// to do: discover MY_IP, query Flux API for cluster members, render patroni.yml
// from template, generate SSL certificates, write /etc/cluster_env.
// runInit runs once as the container starts, before the supervisor starts
// anything: it settles what this member is called and who its peers are,
// derives the certificates, renders Patroni's configuration and writes the
// cluster environment file every other program reads.
func runInit(args []string) {
	pkglog.Section("FLUX PG CLUSTER — DYNAMIC PATRONI CLUSTER (Go agent)")
	initVolume()

	cfg := config.FromEnv()
	initAppName(cfg)
	initRefuseUnsafeSpec(cfg)
	initMembers(cfg)
	initClusterSettings(cfg)
	if cfg.SSLEnabled {
		initCertificates(cfg)
	}
	applyDCSConfigThroughPeers(cfg)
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

// initVolume clears what the previous container left and finds the data
// directory, before the supervisor starts PostgreSQL.
func initVolume() {
	if err := removeStaleSocketLocks(paths.PostgresSockets); err != nil {
		pkglog.Fatalf("remove the previous container's socket locks: %v", err)
	}
	if layoutMoveInProgress(paths.PostgresMount) {
		dest, err := moveRootCluster(paths.PostgresMount, "")
		if err != nil {
			pkglog.Fatalf("finish moving the cluster into the versioned layout: %v", err)
		}
		pkglog.Infof("finished moving the cluster into %s", dest)
	}
	if _, _, err := locateDataDir(paths.PostgresMount); err != nil {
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
// would then disagree.
func initAppName(cfg *config.Config) {
	if explicitAppName := os.Getenv("APP_NAME"); explicitAppName != "" {
		cfg.AppName = explicitAppName
		pkglog.Infof("APP_NAME from environment: %s", cfg.AppName)
	} else {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		appName := discoverHostInfoAppName(ctx, time.Second, 5*time.Second)
		cancel()
		if appName != "" {
			cfg.AppName = appName
			pkglog.Infof("APP_NAME resolved from hostinfo API: %s", appName)
		} else {
			pkglog.Warnf("hostinfo APP_NAME discovery timed out — using fallback: %s", cfg.AppName)
		}
	}
}

// initRefuseUnsafeSpec ends the start for a spec that is not private or whose
// passwords Patroni's SQL cannot carry.
func initRefuseUnsafeSpec(cfg *config.Config) {
	if err := checkSpecPrivacy(cfg, false); err != nil {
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
func initMembers(cfg *config.Config) {
	pkglog.Section("IP DISCOVERY")
	myIP, err := discoverMyIP(cfg)
	if err != nil {
		pkglog.Fatalf("could not discover MY_IP: %v", err)
	}
	cfg.MyIP = myIP
	pkglog.Infof("MY_IP: %s", myIP)

	pkglog.Section("FLUX API DISCOVERY")
	ips, err := discoverClusterIPs(cfg)
	if err != nil {
		pkglog.Warnf("Flux API lookup failed: %v — falling back to MY_IP only", err)
		ips = []string{myIP}
	}
	if len(ips) == 0 {
		pkglog.Warnf("No cluster IPs from API, using MY_IP only")
		ips = []string{myIP}
	}
	if err := restoreReplacementIdentity(cfg, paths.ReplacementIdentity); err != nil {
		pkglog.Fatalf("replacement identity: %v", err)
	}
	if err := dropReturnedMembers(pgDataDir(), ips); err != nil {
		pkglog.Fatalf("former members: %v", err)
	}
	ips, err = discoveryIPsAt(cfg, pgDataDir(), ips)
	if err != nil {
		pkglog.Fatalf("load durable cluster membership: %v", err)
	}
	if files.Exists(filepath.Join(pgDataDir(), "global", "pg_control")) {
		id, err := expectedSystemID(cfg)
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
	cfg.MyName = nodeNameFromIP(cfg.MyIP)
	buildEtcdConfig(cfg)
	if err := rememberClusterAt(cfg, pgDataDir(), candidateIPs(cfg)); err != nil {
		pkglog.Fatalf("persist cluster identity: %v", err)
	}
	pkglog.Infof("MY_NAME: %s", cfg.MyName)
	pkglog.Infof("ETCD_HOSTS: %s", cfg.EtcdHosts)
	pkglog.Infof("ETCD_INITIAL_CLUSTER: %s", cfg.EtcdInitialCluster)

	if err := defaultPasswordProblem(cfg); err != nil {
		pkglog.Warnf("SECURITY: %v", err)
	}
}

// initCertificates derives the cluster's certificates, the source's while this
// cluster moves or after it moved, and the bundle of CAs its members trust.
func initCertificates(cfg *config.Config) {
	pkglog.Section("SSL CERTIFICATE GENERATION")
	if cfg.SSLPassphrase == "" {
		pkglog.Fatalf("SSL_ENABLED=true but SSL_PASSPHRASE is empty")
	}
	if err := runCertsScript(paths.CertsScript, cfg, cfg.AppName, paths.ClusterCerts); err != nil {
		pkglog.Fatalf("certificate generation failed: %v", err)
	}
	pkglog.Infof("certificate generation complete")
	if src, moving, err := cfg.MoveSource(); err != nil {
		pkglog.Fatalf("move: %v", err)
	} else if moving {
		if err := runCertsScript(paths.CertsScript, cfg, src.App, paths.SourceCerts); err != nil {
			pkglog.Fatalf("certificates of the move's source %s: %v", src.App, err)
		}
		pkglog.Infof("certificates of the move's source %s derived", src.App)
	} else if h, err := readHistory(pgDataDir()); err == nil && h.MovedFrom != "" && h.MovedFrom != cfg.AppName {
		// The app this cluster came from follows it as the way back, and a
		// member not yet restarted without MOVE_FROM still shows its certificate.
		if err := runCertsScript(paths.CertsScript, cfg, h.MovedFrom, paths.SourceCerts); err != nil {
			pkglog.Warnf("certificates of %s, which this cluster moved from: %v", h.MovedFrom, err)
		}
	}
	if err := writePeerCABundle(paths.PeerCABundle, peerCAs(cfg)...); err != nil {
		pkglog.Fatalf("peer CA bundle: %v", err)
	}
}

// initMoveSource finds a move's source members and, for a member without
// data, the PostgreSQL major the source runs.
func initMoveSource(cfg *config.Config) {
	src, moving, _ := cfg.MoveSource()
	if !moving {
		return
	}
	ips, err := discoverAppIPs(cfg, src.App)
	if err != nil || len(ips) == 0 {
		pkglog.Fatalf("the move's source %s has no member the Flux API knows: %v", src.App, err)
	}
	cfg.MoveFromIPs = ips
	pkglog.Infof("moving from %s: %s", src.App, strings.Join(ips, ","))
	if err := recordMoveSourceIPs(ips); err != nil {
		pkglog.Warnf("record the source's members for WAL restores: %v", err)
	}
	if _, found, err := locateDataDir(paths.PostgresMount); err == nil && !found {
		major, err := sourceMajor(cfg, src)
		if err != nil {
			pkglog.Fatalf("the move's source major: %v", err)
		}
		if err := recordMoveSourceMajor(major); err != nil {
			pkglog.Fatalf("record the move's source major: %v", err)
		}
		pkglog.Infof("%s runs PostgreSQL %s: this member runs it to copy and follow it", src.App, major)
	}
}

// initPatroniConfig chooses the PostgreSQL major and renders Patroni's
// configuration.
func initPatroniConfig(cfg *config.Config) {
	pkglog.Section("PATRONI CONFIGURATION GENERATION")
	plan, err := currentPostgresPlan()
	if err != nil {
		pkglog.Fatalf("choose PostgreSQL major: %v", err)
	}
	pgBinDir := filepath.Join(paths.PostgresRoot, plan.Run, "bin")
	dataDir, err := newClusterDataDir()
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
	if err := renderPatroniConfig(paths.PatroniTemplate, paths.PatroniConfig, cfg, pgBinDir, dataDir); err != nil {
		pkglog.Fatalf("render patroni config: %v", err)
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

// discoverMyIP is this member's address: MY_IP when the deployment sets it
// (the test harness gives each member its container address), otherwise the
// public address external echo services report.
func discoverMyIP(cfg *config.Config) (string, error) {
	if ip := strings.TrimSpace(os.Getenv("MY_IP")); ip != "" {
		if net.ParseIP(ip) == nil {
			return "", fmt.Errorf("MY_IP=%q is not an address", ip)
		}
		return ip, nil
	}
	// Production: query external echo services
	for _, url := range []string{"http://ifconfig.me", "http://ipinfo.io/ip"} {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		resp, err := http.DefaultClient.Do(req)
		cancel()
		if err != nil {
			continue
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		ip := strings.TrimSpace(string(body))
		if net.ParseIP(ip) != nil {
			return ip, nil
		}
	}
	// Fall back to first non-loopback
	if ip := pickFirstNonLoopbackIP(); ip != "" {
		return ip, nil
	}
	return "", errors.New("no IP discovered (production mode)")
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

// discoverHostInfoAppName retries the Flux node hostinfo API until it returns
// an app name or the overall startup deadline expires.
var hostInfoAppNameProbe = tryGetHostInfoAppName

func discoverHostInfoAppName(ctx context.Context, initialDelay, maxDelay time.Duration) string {
	if initialDelay <= 0 {
		initialDelay = time.Second
	}
	if maxDelay < initialDelay {
		maxDelay = initialDelay
	}
	delay := initialDelay
	for {
		probeCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		appName := hostInfoAppNameProbe(probeCtx)
		cancel()
		if appName != "" {
			return appName
		}

		pkglog.Infof("Flux hostinfo APP_NAME unavailable; retrying in %s", delay)
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return ""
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

// tryGetHostInfoAppName performs one Flux node hostinfo request.
func tryGetHostInfoAppName(ctx context.Context) string {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://fluxnode.service:16101/hostinfo", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return ""
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	// crude parse: look for "appName":"VAL"
	s := string(body)
	idx := strings.Index(s, `"appName":"`)
	if idx < 0 {
		return ""
	}
	rest := s[idx+len(`"appName":"`):]
	end := strings.Index(rest, `"`)
	if end <= 0 {
		return ""
	}
	return rest[:end]
}

func buildEtcdConfig(cfg *config.Config) {
	ips := make([]string, len(cfg.ClusterIPs))
	copy(ips, cfg.ClusterIPs)
	// Ensure MY_IP is included (mirrors entrypoint.sh)
	have := false
	for _, ip := range ips {
		if ip == cfg.MyIP {
			have = true
			break
		}
	}
	if !have {
		ips = append(ips, cfg.MyIP)
		pkglog.Warnf("MY_IP %s not in Flux API list — added it", cfg.MyIP)
	}
	sort.Strings(ips)
	cfg.ClusterIPs = ips

	cfg.EtcdHosts, cfg.EtcdInitialCluster = buildEtcdTopology(cfg, ips)
	cfg.PatroniEtcdHosts = patroniEtcdHosts(cfg, ips)
}

// patroniOtherEtcds is how many other members' etcds Patroni may use. Patroni
// divides a request's time between its endpoints, so more would leave each too
// little on a long link.
const patroniOtherEtcds = 2

// patroniEtcdHosts are Patroni's etcd endpoints: this member's own over
// loopback, then the next members' in address order. While the link to the
// member leading etcd is cut, this member's etcd has no leader and the
// others' have. Its own public address is left out: a router without hairpin
// NAT refuses it.
func patroniEtcdHosts(cfg *config.Config, ips []string) string {
	var after, before []string
	for _, ip := range ips {
		if ip > cfg.MyIP {
			after = append(after, ip)
		} else if ip < cfg.MyIP {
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

// renderPatroniConfig reads the legacy "__VAR__" placeholder template and
// substitutes it with cfg values. We keep the legacy template format so the
// same file can be used by the shell scripts during the transition.
// localArchiveMode turns archiving off on a member whose data is at the
// volume's root: there is no room for an archive beside it (wal-archive does
// not archive there), and with archive_mode on PostgreSQL would still rename
// each old timeline's last segment to .partial at a promotion, leaving a
// replica nothing to read it from. Elsewhere the cluster's archive_mode applies.
func localArchiveMode(dataDir string) string {
	if filepath.Clean(dataDir) == paths.PostgresMount {
		return "    archive_mode: 'off'\n"
	}
	return ""
}

// moveBootstrap renders, for a cluster that moves from another app, the
// standby_cluster that makes the member winning Patroni's initialize key copy
// the source and follow it, and the flux_move replica method that copies.
// Both are empty for a cluster that moves nothing.
func moveBootstrap(cfg *config.Config) (standby, method string, err error) {
	src, moving, err := cfg.MoveSource()
	if err != nil || !moving {
		return "", "", err
	}
	if len(cfg.MoveFromIPs) == 0 {
		return "", "", fmt.Errorf("the move's source %s has no member address", src.App)
	}
	standby = fmt.Sprintf("    standby_cluster:\n      host: %s\n      port: %d\n      application_name: flux-move-%s\n"+
		"      create_replica_methods:\n      - flux_move\n", strings.Join(cfg.MoveFromIPs, ","), src.PGPort, cfg.AppName)
	method = "  flux_move:\n    command: /app/flux-agent move-clone\n    keep_data: false\n"
	return standby, method, nil
}

// patroniThreadPoolSize is Patroni's pool for a cluster of members: three
// overlapping failsafe rounds and a leader race, each asking every other
// member, beside Patroni's own 5 (patroni.yml.tpl).
func patroniThreadPoolSize(members int) int {
	if members < 1 {
		members = 1
	}
	return 5 + 4*(members-1)
}

func escapeYAMLSingle(s string) string {
	return strings.ReplaceAll(s, "'", "''")
}
