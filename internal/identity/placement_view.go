package identity

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
	"github.com/RunOnFlux/flux-pg-cluster/internal/pgdata"
)

const (
	placementProtocol      = 1 // Version 1 peers enforce a lease no longer than PlacementLease.
	PlacementLease         = 45 * time.Second
	PlacementPoll          = 3 * time.Second
	placementRecoveryDelay = PlacementLease + 2*PlacementPoll
)

func PlacementArmedFile() string {
	return filepath.Join(pgdata.DataDir(), ".flux-agent", "placement-guard")
}

func PlacementRetiredFile() string {
	return filepath.Join(pgdata.DataDir(), ".flux-agent", "placement-retired")
}

type PlacementView struct {
	IPs      []string      `json:"ips"`
	Since    time.Duration `json:"since"`
	Observed time.Duration `json:"observed"`
	Armed    bool          `json:"armed"`
}

// Linux uptime includes suspend and is shared by processes in the container.
// Elapsed-time decisions must not depend on clocks agreeing between hosts.
func PlacementUptime() (time.Duration, error) {
	data, err := os.ReadFile("/proc/uptime")
	if err != nil {
		return 0, err
	}
	uptime, _, _ := strings.Cut(string(data), " ")
	seconds, err := strconv.ParseFloat(uptime, 64)
	return time.Duration(seconds * float64(time.Second)), err
}

func readPlacementView() (PlacementView, bool) {
	var view PlacementView
	data, err := os.ReadFile(paths.PlacementView)
	if err != nil || json.Unmarshal(data, &view) != nil {
		return view, false
	}
	now, err := PlacementUptime()
	return view, err == nil && view.Since > 0 && view.Observed >= view.Since && view.Observed <= now &&
		now-view.Observed <= 2*PlacementPoll
}

func placementSource(cfg *config.Config) string {
	source := sha256.Sum256([]byte(strings.TrimRight(cfg.FluxAPIURL, "/")))
	return hex.EncodeToString(source[:])
}

func PlacementMarkerExists(path string) bool {
	_, err := os.Stat(path)
	return !errors.Is(err, os.ErrNotExist)
}
