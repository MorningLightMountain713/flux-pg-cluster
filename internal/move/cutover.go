package move

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/RunOnFlux/flux-pg-cluster/internal/keys"
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
)

// patroniConfigEdit is one edit of Patroni's config for settings.UpdatePatroniConfig.
func patroniConfigEdit(raw string, edit func(root map[string]any) bool) (string, bool, error) {
	root := map[string]any{}
	if strings.TrimSpace(raw) != "" {
		if err := json.Unmarshal([]byte(raw), &root); err != nil {
			return "", false, fmt.Errorf("Patroni DCS config unreadable: %w", err)
		}
	}
	if !edit(root) {
		return "", false, nil
	}
	b, err := json.Marshal(root)
	return string(b), err == nil, err
}

// withStandbyCluster makes a cluster a standby of the members at hosts:port.
// Patroni demotes a primary to it with a fast shutdown.
func withStandbyCluster(raw string, hosts []string, port int, applicationName string) (string, bool, error) {
	want := map[string]any{"host": strings.Join(hosts, ","), "port": float64(port), "application_name": applicationName}
	return patroniConfigEdit(raw, func(root map[string]any) bool {
		if cur, ok := root["standby_cluster"].(map[string]any); ok && cur["host"] == want["host"] &&
			cur["port"] == want["port"] && cur["application_name"] == want["application_name"] {
			return false
		}
		root["standby_cluster"] = want
		return true
	})
}

// withoutStandbyCluster makes a standby cluster a cluster of its own again:
// Patroni promotes its standby leader.
func withoutStandbyCluster(raw string) (string, bool, error) {
	return patroniConfigEdit(raw, func(root map[string]any) bool {
		if _, ok := root["standby_cluster"]; !ok {
			return false
		}
		delete(root, "standby_cluster")
		return true
	})
}

// withStandbyHost points a standby cluster at one host. With several hosts
// Patroni asks for a read-write server, which none is once the source is
// demoted, and the tail of its WAL could not be read.
func withStandbyHost(raw, host string) (string, bool, error) {
	var missing bool
	out, changed, err := patroniConfigEdit(raw, func(root map[string]any) bool {
		sc, ok := root["standby_cluster"].(map[string]any)
		if !ok {
			missing = true
			return false
		}
		if sc["host"] == host {
			return false
		}
		sc["host"] = host
		return true
	})
	if err == nil && missing {
		return "", false, fmt.Errorf("the cluster is not a standby cluster")
	}
	return out, changed, err
}

// moveRecord is a cutover's progress, kept in the target's etcd; each step is
// recorded once done, so a cutover run again resumes after it.
type moveRecord struct {
	Step          string `json:"step"`
	SourcePrimary string `json:"source_primary,omitempty"`
	CheckpointLSN string `json:"checkpoint_lsn,omitempty"`
	At            string `json:"at"`
}

// The cutover's steps, in order.
const (
	moveStepPinning  = "pinning" // recorded before the pin: no agent changes the host from here on
	moveStepPinned   = "pinned"
	moveStepClaimed  = "claimed"
	moveStepDemoted  = "demoted"
	moveStepCaughtUp = "caught_up"
	moveStepDone     = "done"
	moveStepAborted  = "aborted"
)

var moveStepOrder = []string{"", moveStepPinning, moveStepPinned, moveStepClaimed, moveStepDemoted, moveStepCaughtUp, moveStepDone}

// moveStepReached reports whether the record has passed step.
func moveStepReached(rec moveRecord, step string) bool {
	at, want := -1, -1
	for i, s := range moveStepOrder {
		if s == rec.Step {
			at = i
		}
		if s == step {
			want = i
		}
	}
	return at >= want && want >= 0
}

// sourceScopeFromKeys finds the source's Patroni scope among its etcd keys.
func sourceScopeFromKeys(held map[string]string) (string, error) {
	var scopes []string
	for k := range held {
		rest, ok := strings.CutPrefix(k, keys.PatroniRoot)
		if !ok {
			continue
		}
		if scope, tail, ok := strings.Cut(rest, "/"); ok && tail == "config" {
			scopes = append(scopes, scope)
		}
	}
	if len(scopes) != 1 {
		return "", fmt.Errorf("the source's etcd holds %d Patroni clusters, want 1: %v", len(scopes), scopes)
	}
	return scopes[0], nil
}

// withStandbyHosts points a standby cluster at ips (sorted); a cluster that
// follows nothing, or no member known, is left alone.
func withStandbyHosts(raw string, ips []string) (string, bool, error) {
	if len(ips) == 0 {
		return "", false, nil
	}
	hosts := strings.Join(member.UnionIPs(ips), ",")
	return patroniConfigEdit(raw, func(root map[string]any) bool {
		sc, ok := root["standby_cluster"].(map[string]any)
		if !ok || sc["host"] == hosts {
			return false
		}
		sc["host"] = hosts
		return true
	})
}

// followSourceHosts keeps a following target's standby_cluster.host on the
// source's current members, until a cutover is about to pin it to one.
func followSourceHosts(raw string, sourceIPs []string, rec moveRecord) (string, bool, error) {
	if rec.Step != "" && rec.Step != moveStepAborted {
		return "", false, nil
	}
	return withStandbyHosts(raw, sourceIPs)
}

// MovedTo names the app a source moved to, written into the source's etcd by
// the cutover: after it the source follows that app.
type MovedTo struct {
	App      string `json:"app"`
	PGPort   int    `json:"pg_port"`
	APIPort  int    `json:"api_port"`
	EtcdPort int    `json:"etcd_port"`
	// ProxyPort is absent where an earlier image wrote the record.
	ProxyPort int `json:"proxy_port,omitempty"`
}

func movedToValue(app string, pg, api, etcd, proxy int) string {
	b, _ := json.Marshal(MovedTo{App: app, PGPort: pg, APIPort: api, EtcdPort: etcd, ProxyPort: proxy})
	return string(b)
}

func ParseMovedTo(raw string) (MovedTo, bool, error) {
	if strings.TrimSpace(raw) == "" {
		return MovedTo{}, false, nil
	}
	var to MovedTo
	if err := json.Unmarshal([]byte(raw), &to); err != nil {
		return MovedTo{}, false, fmt.Errorf("moved_to unreadable: %w", err)
	}
	if to.App == "" || to.PGPort <= 0 {
		return MovedTo{}, false, fmt.Errorf("moved_to %q names no app and port", raw)
	}
	return to, true, nil
}
