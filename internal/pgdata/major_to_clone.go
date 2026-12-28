package pgdata

import (
	"os"
	"path/filepath"
	"strings"

	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
)

// RecordMajorToClone writes, for CurrentPostgresPlan, the major of the data a
// member without any will clone: its cluster's, or its move's source's.
func RecordMajorToClone(major string) error {
	if err := os.MkdirAll(filepath.Dir(paths.MajorToClone), 0o755); err != nil {
		return err
	}
	return os.WriteFile(paths.MajorToClone, []byte(major+"\n"), 0o644)
}

// dataMajorOrToClone is the major of the data this member runs: its own
// data's when it holds any, else that of the data it is to clone, once known.
func dataMajorOrToClone(dataMajor string, found bool) string {
	if found {
		return dataMajor
	}
	b, err := os.ReadFile(paths.MajorToClone)
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}
