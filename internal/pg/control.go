package pg

import (
	"errors"
	"fmt"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
)

// Control is what pg_controldata prints about a data directory: the fields
// the agent decides by, and every field by the name PostgreSQL gives it.
type Control struct {
	SystemID                string
	State                   string
	CheckpointLSN           string
	CheckpointTimeline      uint64
	MinimumRecoveryLSN      string
	MinimumRecoveryTimeline uint64
	Fields                  map[string]string
}

// The states of a data directory that was stopped cleanly.
const (
	StateShutDown           = "shut down"
	StateShutDownInRecovery = "shut down in recovery"
)

// ParseControl reads pg_controldata's output.
func ParseControl(out string) Control {
	control := Control{Fields: map[string]string{}}
	for _, raw := range strings.Split(out, "\n") {
		key, value, ok := strings.Cut(strings.TrimSpace(raw), ":")
		if !ok {
			continue
		}
		key, value = strings.TrimSpace(key), strings.TrimSpace(value)
		control.Fields[key] = value
		switch key {
		case "Database system identifier":
			control.SystemID = value
		case "Database cluster state":
			control.State = value
		case "Latest checkpoint location":
			control.CheckpointLSN = value
		case "Latest checkpoint's TimeLineID":
			control.CheckpointTimeline, _ = strconv.ParseUint(value, 10, 64)
		case "Minimum recovery ending location":
			control.MinimumRecoveryLSN = value
		case "Min recovery ending loc's timeline":
			control.MinimumRecoveryTimeline, _ = strconv.ParseUint(value, 10, 64)
		}
	}
	return control
}

// ReadControl runs the pg_controldata of binDir on dataDir. It needs no
// running PostgreSQL.
func ReadControl(binDir, dataDir string) (Control, error) {
	out, err := exec.Command(filepath.Join(binDir, "pg_controldata"), dataDir).Output()
	if err != nil {
		return Control{}, fmt.Errorf("pg_controldata %s: %w", dataDir, err)
	}
	return ParseControl(string(out)), nil
}

// Position is a place in a cluster's history: a timeline and an LSN on it.
type Position struct {
	Timeline uint64
	LSN      LSN
}

// After reports whether p is later than q: on a later timeline, or further on
// the same one.
func (p Position) After(q Position) bool {
	return p.Timeline > q.Timeline || (p.Timeline == q.Timeline && p.LSN > q.LSN)
}

// RecoveryPosition is the furthest position the control data records as
// durable: the latest checkpoint or the minimum recovery end, whichever is
// later.
func (c Control) RecoveryPosition() (Position, error) {
	var best Position
	consider := func(timeline uint64, text string) {
		lsn, err := ParseLSN(text)
		if err != nil || timeline == 0 || lsn == 0 {
			return
		}
		if at := (Position{Timeline: timeline, LSN: lsn}); at.After(best) {
			best = at
		}
	}
	consider(c.CheckpointTimeline, c.CheckpointLSN)
	consider(c.MinimumRecoveryTimeline, c.MinimumRecoveryLSN)
	if best.Timeline == 0 || best.LSN == 0 {
		return Position{}, errors.New("no durable PostgreSQL recovery position in pg_controldata")
	}
	return best, nil
}
