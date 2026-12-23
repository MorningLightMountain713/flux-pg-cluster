package settings

import (
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
)

func TestAnAdvertOutlivesTheMembersPatroniKey(t *testing.T) {
	for _, c := range []config.Config{{PatroniTTL: 30, ReconcileIntervalSeconds: 5}, {PatroniTTL: 20, ReconcileIntervalSeconds: 30}} {
		cfg := c
		if got := advertTTL(&cfg); got <= cfg.PatroniTTL+cfg.ReconcileIntervalSeconds {
			t.Fatalf("advert TTL %d s does not outlive a Patroni key of %d s and a %d s cycle", got, cfg.PatroniTTL, cfg.ReconcileIntervalSeconds)
		}
	}
}
