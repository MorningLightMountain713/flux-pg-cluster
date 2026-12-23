package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
	"github.com/RunOnFlux/flux-pg-cluster/internal/pg"
)

// A timeline's last segment, when the timeline ended inside it, is never
// restored under its full name.
//
// PostgreSQL archives that segment of a superseded timeline only as
// .partial. A former primary that comes back archives it whole, with WAL it
// wrote past the switch point; recovery that finds no file of the newer
// timeline for the segment reads the old one in full and replays that WAL,
// leaving the member diverged from the timeline it follows. Refused, the
// member reads the segment from the newer timeline's file or streams it.

// supersededEnd reports whether the segment file name belongs to a timeline
// that, by one of the timeline histories given, ended inside that segment.
func supersededEnd(name string, histories []string, segmentSize uint64) bool {
	if len(name) != 24 || segmentSize == 0 || segmentSize > 1<<32 {
		return false
	}
	tli, err1 := strconv.ParseUint(name[:8], 16, 32)
	logID, err2 := strconv.ParseUint(name[8:16], 16, 32)
	seg, err3 := strconv.ParseUint(name[16:], 16, 32)
	if err1 != nil || err2 != nil || err3 != nil {
		return false
	}
	segno := logID*((1<<32)/segmentSize) + seg
	for _, history := range histories {
		for _, line := range strings.Split(history, "\n") {
			fields := strings.Fields(line)
			if len(fields) < 2 || strings.HasPrefix(fields[0], "#") {
				continue
			}
			if t, err := strconv.ParseUint(fields[0], 10, 32); err != nil || t != tli {
				continue
			}
			at, err := pg.ParseLSN(fields[1])
			if end := uint64(at); err == nil && end%segmentSize != 0 && end/segmentSize == segno {
				return true
			}
		}
	}
	return false
}

// localHistories reads every timeline history file newer than the segment
// name's timeline in the pg_wal directory that path is in. PostgreSQL
// restores a timeline's history before it reads that timeline's WAL.
func localHistories(path, name string) ([]string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(filepath.Dir(abs))
	if err != nil {
		return nil, err
	}
	var histories []string
	for _, e := range entries {
		n := e.Name()
		if len(n) != 16 || !strings.HasSuffix(n, ".history") || n[:8] <= name[:8] {
			continue
		}
		b, err := os.ReadFile(filepath.Join(filepath.Dir(abs), n))
		if err != nil {
			return nil, err
		}
		histories = append(histories, string(b))
	}
	return histories, nil
}

// walSegmentSize is the data directory's WAL segment size, from pg_controldata.
func walSegmentSize(path string) (uint64, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return 0, err
	}
	dataDir := filepath.Dir(filepath.Dir(abs))
	major, err := os.ReadFile(filepath.Join(dataDir, "PG_VERSION"))
	if err != nil {
		return 0, err
	}
	control, err := pg.ReadControl(filepath.Join(paths.PostgresRoot, strings.TrimSpace(string(major)), "bin"), dataDir)
	if err != nil {
		return 0, err
	}
	size, err := strconv.ParseUint(control.Fields["Bytes per WAL segment"], 10, 64)
	if err != nil {
		return 0, fmt.Errorf("Bytes per WAL segment %q: %w", control.Fields["Bytes per WAL segment"], err)
	}
	return size, nil
}

// restoreRefused reports why name must not be restored to path, or "".
func restoreRefused(name, path string) string {
	if len(name) != 24 {
		return ""
	}
	histories, err := localHistories(path, name)
	if err != nil || len(histories) == 0 {
		return ""
	}
	size, err := walSegmentSize(path)
	if err != nil {
		return ""
	}
	if supersededEnd(name, histories, size) {
		return fmt.Sprintf("timeline %s ended inside this segment; its whole file may hold WAL past the switch",
			strings.TrimLeft(name[:8], "0"))
	}
	return ""
}
