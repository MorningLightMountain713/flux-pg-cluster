package settings

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	"github.com/RunOnFlux/flux-pg-cluster/internal/keys"
)

// PatroniTimersValid reports whether ttl, loop_wait and retry_timeout (JSON
// numbers or ints) keep Patroni's rule loop_wait + 2*retry_timeout <= ttl.
func PatroniTimersValid(ttl, loopWait, retryTimeout any) bool {
	num := func(v any) (float64, bool) {
		switch n := v.(type) {
		case int:
			return float64(n), true
		case float64:
			return n, true
		}
		return 0, false
	}
	t, ok1 := num(ttl)
	l, ok2 := num(loopWait)
	r, ok3 := num(retryTimeout)
	return ok1 && ok2 && ok3 && l+2*r <= t
}

// PatroniPaused reports whether Patroni's cluster-wide pause is set in the DCS.
func PatroniPaused(ctx context.Context, cfg *config.Config, ec *etcdmgr.Client) (bool, error) {
	raw, err := ec.Get(ctx, keys.PatroniConfig(cfg.PatroniScope))
	if err != nil {
		return false, fmt.Errorf("read Patroni DCS config: %w", err)
	}
	if strings.TrimSpace(raw) == "" {
		return false, nil
	}
	var root map[string]any
	if err := json.Unmarshal([]byte(raw), &root); err != nil {
		return false, fmt.Errorf("Patroni DCS config unreadable: %w", err)
	}
	return root["pause"] == true, nil
}

// standbyClusterIn reports whether a Patroni config makes its cluster a
// standby of another.
func standbyClusterIn(raw string) (bool, error) {
	if strings.TrimSpace(raw) == "" {
		return false, nil
	}
	var root map[string]any
	if err := json.Unmarshal([]byte(raw), &root); err != nil {
		return false, fmt.Errorf("Patroni DCS config unreadable: %w", err)
	}
	_, ok := root["standby_cluster"].(map[string]any)
	return ok, nil
}

// PatroniStandbyCluster reports whether this cluster follows another: a move's
// target until its cutover, its source after.
func PatroniStandbyCluster(ctx context.Context, cfg *config.Config, ec *etcdmgr.Client) (bool, error) {
	raw, err := ec.Get(ctx, keys.PatroniConfig(cfg.PatroniScope))
	if err != nil {
		return false, fmt.Errorf("read Patroni DCS config: %w", err)
	}
	return standbyClusterIn(raw)
}

// SetPatroniPause sets or clears Patroni's cluster-wide pause: while it is
// set no member's Patroni fails over, starts or stops PostgreSQL.
func SetPatroniPause(cfg *config.Config, ec PatroniConfigStore, pause bool) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := UpdatePatroniConfig(ctx, ec, keys.PatroniConfig(cfg.PatroniScope), func(raw string) (string, bool, error) {
		root := map[string]any{}
		if strings.TrimSpace(raw) != "" {
			if err := json.Unmarshal([]byte(raw), &root); err != nil {
				return "", false, fmt.Errorf("Patroni DCS config unreadable: %w", err)
			}
		}
		if (root["pause"] == true) == pause {
			return "", false, nil
		}
		if pause {
			root["pause"] = true
		} else {
			delete(root, "pause")
		}
		encoded, err := json.Marshal(root)
		return string(encoded), err == nil, err
	})
	return err
}
