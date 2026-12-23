package wal

import (
	"context"
	"path/filepath"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/files"
	"github.com/RunOnFlux/flux-pg-cluster/internal/identity"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
	"github.com/RunOnFlux/flux-pg-cluster/internal/pgdata"
)

func RunVerifyPromotion() {
	cfg, err := member.Load()
	if err != nil {
		pkglog.Fatalf("promotion config: %v", err)
	}
	if !files.Exists(filepath.Join(pgdata.DataDir(), "global", "pg_control")) {
		pkglog.Fatalf("promotion requires existing PostgreSQL data")
	}
	ec := member.Etcd(cfg)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := identity.ValidatePeerCluster(ctx, cfg, ec); err != nil {
		pkglog.Fatalf("promotion refused: %v", err)
	}
	systemID, err := identity.ReadPGSystemID(pgdata.DataDir())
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
	tli, err := claimTimeline(etcdTimelines{ec: ec, ctx: claimCtx}, cfg.PatroniScope, systemID, cfg.MemberName,
		filepath.Join(pgdata.DataDir(), "pg_wal"), filepath.Join(walArchiveDir, systemID))
	if err != nil {
		pkglog.Fatalf("promotion refused: %v", err)
	}
	pkglog.Infof("promotion: timeline %d claimed for this member", tli)
}
