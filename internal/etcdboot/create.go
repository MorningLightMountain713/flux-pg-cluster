package etcdboot

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/access"
	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/fluxapi"
	"github.com/RunOnFlux/flux-pg-cluster/internal/identity"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
	"github.com/RunOnFlux/flux-pg-cluster/internal/pg"
	"github.com/RunOnFlux/flux-pg-cluster/internal/pgdata"
)

func RunCreateCluster(args []string) {
	fs := flag.NewFlagSet("create-cluster", flag.ExitOnError)
	confirm := fs.String("confirm-new-cluster", "", "application name; authorizes first creation only")
	token := fs.String("operator-token-file", "", "one-time file containing at least 32 random characters; consumed before initdb")
	_ = fs.Parse(args)
	cfg := config.FromEnv()
	dataDir, err := pgdata.NewClusterDataDir()
	if err != nil {
		pkglog.Fatalf("cluster creation refused: %v", err)
	}
	if err := createCluster(cfg, paths.PostgresMount, dataDir, *confirm, *token); err != nil {
		pkglog.Fatalf("cluster creation refused: %v", err)
	}
	id, err := identity.ReadPGSystemID(dataDir)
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
	if err := identity.CheckSpecPrivacy(cfg, true); err != nil {
		return err
	}
	if err := checkEtcdMount(); err != nil {
		return err
	}
	if !identity.DirectoryIsEmpty(mount) {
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
		} else if problem := identity.ClusterSizeProblem(count); problem != "" {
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
	if err := identity.DefaultPasswordProblem(cfg); err != nil {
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
	if cfg.ExpectedSystemID != "" || !identity.DirectoryIsEmpty(mount) {
		return errors.New("database identity or a nonempty PostgreSQL volume blocks initialization")
	}
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return err
	}
	bin, err := pgdata.DiscoverPostgresBinDir()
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
	cmdArgs := []string{filepath.Join(bin, "initdb"), "-D", dataDir, "--username=postgres", "--encoding=UTF8", "--data-checksums", "--auth-host=" + identity.PasswordEncryption, "--auth-local=peer", "--pwfile=" + pw.Name()}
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
	created := access.LoginRules{TLS: cfg.TLSEnabled, Members: cfg.ClientAccess != access.AccessAny, Certs: cfg.TLSEnabled, Addresses: access.AccessAddresses(cfg)}
	if err := os.WriteFile(filepath.Join(dataDir, "pg_hba.conf"), []byte(strings.Join(created.Lines(), "\n")+"\n"), 0600); err != nil {
		return err
	}
	if err := identity.RememberClusterAt(cfg, dataDir, member.UnionIPs(config.List(cfg.KnownMemberAddresses), member.CandidateIPs(cfg),
		member.OtherIPsFromInitialCluster(cfg.EtcdInitialCluster, ""))); err != nil {
		return err
	}
	if err := identity.UpdateHistory(dataDir, func(h *identity.ClusterHistory) { h.ClientAccess = access.AccessMembers }); err != nil {
		return err
	}
	// Existing-PGDATA startup bypasses Patroni's post_bootstrap callback. Record
	// the one-time application setup so the healthy primary performs it via SQL.
	return os.WriteFile(FirstCreationMarker(dataDir), []byte("pending\n"), 0644)
}

// FirstCreationMarker exists from a database's creation until its first primary
// has set up the application's role and database.
func FirstCreationMarker(dataDir string) string {
	return filepath.Join(dataDir, ".flux-agent", "first-creation")
}

// Patroni has no independent initdb fallback. The bootstrap candidate must
// preinitialize an authorized empty deployment; other nodes clone that seed.
func RunRefuseInitDB() {
	pkglog.Fatalf("Patroni cannot run initdb; use the opt-in all-empty bootstrap policy, flux-agent create-cluster, or restore the pinned cluster")
}
