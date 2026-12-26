package etcdboot

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"os"
	"os/user"
	"syscall"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/identity"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
	"github.com/RunOnFlux/flux-pg-cluster/internal/pgdata"
	"github.com/RunOnFlux/flux-pg-cluster/internal/proc"
	"github.com/RunOnFlux/flux-pg-cluster/internal/settings"
	"github.com/RunOnFlux/flux-pg-cluster/internal/upgrade"
)

// postgresHome is the postgres user's home, which Patroni and PostgreSQL get
// as HOME.
const postgresHome = "/var/lib/postgresql"

// adoptClusterEnv gives the environment the cluster environment file's value
// for every setting the environment already has. Patroni and PostgreSQL
// inherit it: what init and the cycle settled on stands over what the
// container was started with, and nothing the container lacks is added.
func adoptClusterEnv(values [][2]string) {
	for _, kv := range values {
		if config.InEnvironment(kv[0]) {
			_ = os.Setenv(kv[0], kv[1])
		}
	}
}

// etcdHealthURL is where this member's etcd answers its health check. By
// address: a name needs /etc/hosts, which a container's other users cannot
// read on every host, and Patroni's start runs as postgres.
func etcdHealthURL(cfg *config.Config) string {
	return fmt.Sprintf("%s://127.0.0.1:%d/health", cfg.EtcdProtocol(), cfg.EtcdClientPort)
}

// etcdAnswersHere reports whether this member's etcd answers its health check
// at all, healthy or not, with a certificate of the cluster's CA.
func etcdAnswersHere(cfg *config.Config) bool {
	var tlsCfg *tls.Config
	if cfg.TLSEnabled {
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
	_, err := member.HTTPStatus(etcdHealthURL(cfg), tlsCfg, 5*time.Second)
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

func RunPatroniStart() {
	cfg, err := member.Load()
	if err != nil {
		pkglog.Fatalf("load cluster environment: %v", err)
	}
	if values, err := config.ClusterEnvValues(); err == nil {
		adoptClusterEnv(values)
	}
	_ = os.Setenv("HOME", postgresHome)
	beforePatroni(cfg, os.Stdout, time.Duration(settings.PromiseSeconds(cfg, pgdata.DataDir(), paths.PatroniTTL))*time.Second,
		func() bool { return etcdAnswersHere(cfg) }, time.Sleep)
	_ = os.Remove(paths.PatroniHeld)
	for {
		if err := config.LoadClusterEnv(cfg); err != nil {
			pkglog.Fatalf("reload cluster environment: %v", err)
		}
		if _, err := identity.ExpectedSystemID(cfg); err != nil {
			pkglog.Errorf("Patroni startup blocked: %v", err)
			_ = os.WriteFile(paths.PatroniHeld, nil, 0o644)
			time.Sleep(10 * time.Second)
			continue
		}
		if why := upgrade.UpgradeHoldsPatroni(cfg); why != "" {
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
	if plan, err := pgdata.CurrentPostgresPlan(); err != nil {
		pkglog.Warnf("advertise image: %v", err)
	} else {
		settings.AdvertiseImage(cfg, ec, plan, nil)
	}
	// PostgreSQL inherits Patroni's stdin. A backend whose synchronous-commit
	// wait ends with the postmaster's death reads its next command from stdin
	// and exits at end of file, as it does under pg_ctl; supervisord's stdin
	// pipe never ends, so the backend would hold the old shared memory and no
	// postmaster could start again.
	if err := proc.StdinFromDevNull(); err != nil {
		pkglog.Fatalf("stdin from /dev/null: %v", err)
	}
	// CPython resolves a bare argv[0] through PATH to locate its venv. Preserve
	// the absolute interpreter name even when a legacy deployment supplies PATH.
	if err := syscall.Exec(paths.PatroniPython, []string{paths.PatroniPython, "-m", "patroni", paths.PatroniConfig}, os.Environ()); err != nil {
		pkglog.Fatalf("start Patroni: %v", err)
	}
}
