package identity

import (
	"errors"
	"fmt"
	"strings"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/pg"
)

// PasswordEncryption is how PostgreSQL stores a password. A role whose password
// is stored as md5 logs in as before until its password is set again.
const PasswordEncryption = "scram-sha-256"

// DefaultPasswordProblem names the passwords the spec leaves at their published
// defaults. PostgreSQL's port is reachable from the internet: no cluster is
// created with one, and one that runs with one is told at each start.
func DefaultPasswordProblem(cfg *config.Config) error {
	var names []string
	if p := cfg.PostgresSuperuserPassword; p == "" || p == config.DefaultSuperuserPassword {
		names = append(names, "POSTGRES_SUPERUSER_PASSWORD")
	}
	if p := cfg.PostgresReplicationPassword; p == "" || p == config.DefaultReplicationPassword {
		names = append(names, "POSTGRES_REPLICATION_PASSWORD")
	}
	if len(names) == 0 {
		return nil
	}
	return errors.New(strings.Join(names, " and ") + " not set: the database would take its published default password from the internet")
}

// PostgresCredentialSQL sets the passwords the spec gives. A role admin that
// still has the password it was created with, stored as md5, gets the same one
// stored as SCRAM; any other password of it is the customer's.
func PostgresCredentialSQL(cfg *config.Config) string {
	superuser, replication := pg.Literal(cfg.PostgresSuperuserPassword), pg.Literal(cfg.PostgresReplicationPassword)
	return fmt.Sprintf(`
SET password_encryption = '%[1]s';
DO $do$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'replicator') THEN
    CREATE ROLE replicator WITH LOGIN REPLICATION;
  END IF;
END
$do$;
ALTER ROLE replicator WITH LOGIN REPLICATION PASSWORD %[2]s;
ALTER ROLE postgres WITH LOGIN SUPERUSER REPLICATION PASSWORD %[3]s;
SELECT format('ALTER ROLE admin WITH PASSWORD %%L', %[3]s) FROM pg_authid
  WHERE rolname = 'admin' AND rolpassword = 'md5' || md5(%[3]s || 'admin') \gexec
`, PasswordEncryption, replication, superuser)
}
