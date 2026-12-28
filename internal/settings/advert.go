package settings

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"strings"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	"github.com/RunOnFlux/flux-pg-cluster/internal/keys"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
	"github.com/RunOnFlux/flux-pg-cluster/internal/pgdata"
	"github.com/RunOnFlux/flux-pg-cluster/internal/version"
)

// MemberAdvert is what each member's daemon publishes about its image and data.
type MemberAdvert struct {
	Version   string   `json:"version"`
	Majors    []string `json:"majors"`
	DataMajor string   `json:"data_major"`
	// Target is the major this member's spec asks to upgrade to; empty when
	// it asks for none.
	Target string `json:"target,omitempty"`
	// RESTClientCert: this member presents its certificate to Patroni's REST
	// API, so the others may require one for the write endpoints.
	RESTClientCert bool `json:"rest_client_cert,omitempty"`
	// PGClientCert: this member shows its certificate to the other members'
	// PostgreSQL.
	PGClientCert bool `json:"pg_client_cert,omitempty"`
	// ProxyTunnel: this member's proxy opens and takes tunnels, so none of its
	// clients comes to another member by its address alone.
	ProxyTunnel bool `json:"proxy_tunnel,omitempty"`
	// Gateway is the address of this member's container network (member.Gateway).
	Gateway string `json:"gateway,omitempty"`
	// LayoutConvert: this member converts a root-layout cluster in place
	// (layout_convert.go); RootLayout: its data is still at the root.
	LayoutConvert bool `json:"layout_convert,omitempty"`
	RootLayout    bool `json:"root_layout,omitempty"`
	// Runs is what this member's container runs and since when; an earlier
	// image advertises none.
	Runs *Runs `json:"runs,omitempty"`
	// Links is this member's round trip to each other member, in ms.
	Links map[string]int `json:"links,omitempty"`
	// ClusterSettings is what this member's spec sets for the whole cluster.
	ClusterSettings string `json:"cluster_settings,omitempty"`
}

// Values are base64 JSON: the etcd transactions take no quotes.
func EncodeEtcdJSON(v any) (string, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(b), nil
}

func DecodeEtcdJSON(raw string, v any) error {
	b, err := base64.StdEncoding.DecodeString(strings.TrimSpace(raw))
	if err != nil {
		return err
	}
	return json.Unmarshal(b, v)
}

func AdvertiseImage(cfg *config.Config, ec *etcdmgr.Client, plan pgdata.PostgresMajorPlan, links map[string]int) {
	gateway := ""
	if a := member.Gateway(); a.IsValid() {
		gateway = a.String()
	}
	v, err := EncodeEtcdJSON(MemberAdvert{ProxyTunnel: cfg.TLSEnabled, Gateway: gateway, Version: version.Number, Majors: pgdata.AvailablePostgresMajors(paths.PostgresRoot),
		DataMajor: plan.Run, Target: plan.UpgradeTo, RESTClientCert: cfg.TLSEnabled, PGClientCert: cfg.TLSEnabled,
		LayoutConvert: true, RootLayout: pgdata.RootLayout(), Links: links, Runs: ContainerRuns(),
		ClusterSettings: clusterSettings(cfg)})
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := ec.SetWithTTL(ctx, keys.Image(cfg.PatroniScope, cfg.MemberName), v, advertTTL(cfg)); err != nil {
		pkglog.Warnf("advertise image: %v", err)
	}
}

// advertTTL outlives the member's Patroni key by three agent cycles: a member
// that stops leaves Patroni's member list before its advert expires, so a
// member listed as running without an advert runs an image that writes none.
func advertTTL(cfg *config.Config) int {
	return PromiseSeconds(cfg, pgdata.DataDir(), paths.PatroniTTL) + 3*cfg.ReconcileIntervalSeconds + 10
}
