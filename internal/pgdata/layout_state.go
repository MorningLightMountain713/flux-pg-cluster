package pgdata

import (
	"path/filepath"

	"github.com/RunOnFlux/flux-pg-cluster/internal/files"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
)

// RootLayout reports whether this member's cluster is at the volume's root.
func RootLayout() bool {
	return DataDir() == paths.PostgresMount && files.Exists(filepath.Join(paths.PostgresMount, "PG_VERSION"))
}
