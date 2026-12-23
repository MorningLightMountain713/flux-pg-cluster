package pgdata

import (
	"os"
	"path/filepath"
	"strings"

	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
)

// RecordMoveSourceMajor writes major for CurrentPostgresPlan.
func RecordMoveSourceMajor(major string) error {
	if err := os.MkdirAll(filepath.Dir(paths.MoveSourceMajor), 0o755); err != nil {
		return err
	}
	return os.WriteFile(paths.MoveSourceMajor, []byte(major+"\n"), 0o644)
}

// dataMajorOrMoveSource is the major of the data this member runs: its own
// data's when it holds any, else, while it moves, the source's.
func dataMajorOrMoveSource(dataMajor string, found bool) string {
	if found {
		return dataMajor
	}
	b, err := os.ReadFile(paths.MoveSourceMajor)
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}
