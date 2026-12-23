package main

import (
	"path/filepath"

	"github.com/RunOnFlux/flux-pg-cluster/internal/files"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
)

// rootLayout reports whether this member's cluster is at the volume's root.
func rootLayout() bool {
	return pgDataDir() == paths.PostgresMount && files.Exists(filepath.Join(paths.PostgresMount, "PG_VERSION"))
}
