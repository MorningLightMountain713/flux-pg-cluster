package pgdata

import (
	"fmt"

	"github.com/RunOnFlux/flux-pg-cluster/internal/pg"
)

// ReadLocalPGControlData reads durable PostgreSQL identity and recovery
// progress, and the binaries of its version, without starting PostgreSQL. This remains available while etcd and
// Patroni are down during control-plane recovery.
func ReadLocalPGControlData() (control pg.Control, binDir string, err error) {
	binDir, err = DiscoverPostgresBinDir()
	if err != nil {
		return control, "", err
	}
	control, err = pg.ReadControl(binDir, DataDir())
	if err != nil {
		return control, "", err
	}
	if control.SystemID == "" {
		return control, "", fmt.Errorf("system identifier not found in pg_controldata output")
	}
	return control, binDir, nil
}

// readLocalPGSystemID reads the PostgreSQL system identifier from pg_controldata.
func readLocalPGSystemID() (string, error) {
	control, _, err := ReadLocalPGControlData()
	if err != nil {
		return "", err
	}
	return control.SystemID, nil
}
