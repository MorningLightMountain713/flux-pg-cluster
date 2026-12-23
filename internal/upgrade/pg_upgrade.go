package upgrade

import (
	"fmt"
	"path/filepath"
	"strings"

	"github.com/RunOnFlux/flux-pg-cluster/internal/pgdata"
)

// clusterLocale is what a new cluster must share with the old one for
// pg_upgrade to accept it: template1's encoding and locale, and whether data
// pages carry checksums. The leader reads it while the old cluster still runs.
type clusterLocale struct {
	Encoding       string `json:"encoding"`
	Collate        string `json:"collate"`
	Ctype          string `json:"ctype"`
	LocaleProvider string `json:"locale_provider"` // c (libc), i (icu), b (builtin)
	ICULocale      string `json:"icu_locale,omitempty"`
	Checksums      bool   `json:"checksums"`
}

// localeQuery reads clusterLocale's database fields from template1.
const localeQuery = `SELECT pg_encoding_to_char(encoding), datcollate, datctype, datlocprovider::text, coalesce(datlocale, '') FROM pg_database WHERE datname = 'template1'`

// localeQueryFor is localeQuery as major's pg_database spells it: 15 and 16
// name the ICU locale daticulocale, and 14 has no locale provider.
func localeQueryFor(major string) string {
	switch n := pgdata.MajorNumber(major); {
	case n >= 17:
		return localeQuery
	case n >= 15:
		return strings.Replace(localeQuery, "coalesce(datlocale, '')", "coalesce(daticulocale, '')", 1)
	default:
		return strings.Replace(strings.Replace(localeQuery, "datlocprovider::text", "'c'", 1), "coalesce(datlocale, '')", "''", 1)
	}
}

// upgradeInitdbArgs initialises the new major's cluster to match the old one.
func upgradeInitdbArgs(newMajor, newBin, newDir string, l clusterLocale) []string {
	args := []string{filepath.Join(newBin, "initdb"), "-D", newDir, "--username=postgres",
		"--encoding=" + l.Encoding, "--lc-collate=" + l.Collate, "--lc-ctype=" + l.Ctype,
		"--auth-host=scram-sha-256", "--auth-local=peer"}
	switch l.LocaleProvider {
	case "i":
		args = append(args, "--locale-provider=icu", "--icu-locale="+l.ICULocale)
	case "b":
		args = append(args, "--locale-provider=builtin", "--builtin-locale="+l.ICULocale)
	}
	// pg_upgrade needs both clusters alike. From PostgreSQL 18 initdb enables
	// checksums unless told not to.
	if l.Checksums {
		args = append(args, "--data-checksums")
	} else if pgdata.MajorNumber(newMajor) >= 18 {
		args = append(args, "--no-data-checksums")
	}
	return args
}

// pgUpgradeArgs runs pg_upgrade in link mode: the new cluster's files are hard
// links to the old one's, so the upgrade copies no data, and the old cluster
// must not be started again once the new one has run.
func pgUpgradeArgs(oldBin, newBin, oldDir, newDir, socketDir string, check bool) []string {
	args := []string{filepath.Join(newBin, "pg_upgrade"),
		"--old-bindir=" + oldBin, "--new-bindir=" + newBin,
		"--old-datadir=" + oldDir, "--new-datadir=" + newDir,
		"--username=postgres", "--link", "--socketdir=" + socketDir,
		// Patroni writes hba_file and ident_file into postgresql.conf as
		// absolute paths, which point elsewhere once a root cluster has moved.
		"--old-options=-c hba_file=" + filepath.Join(oldDir, "pg_hba.conf") + " -c ident_file=" + filepath.Join(oldDir, "pg_ident.conf"),
	}
	if check {
		args = append(args, "--check")
	}
	return args
}

// pgUpgradeLiveCheckArgs checks the running old cluster, through its own
// socket and port, against newDir without stopping it. It runs in copy mode,
// so newDir may sit on another filesystem; whether the data directories can
// be linked is checked again once the leader has shut down.
func pgUpgradeLiveCheckArgs(oldBin, newBin, oldDir, newDir, oldSocketDir string, oldPort int) []string {
	return []string{filepath.Join(newBin, "pg_upgrade"),
		"--old-bindir=" + oldBin, "--new-bindir=" + newBin,
		"--old-datadir=" + oldDir, "--new-datadir=" + newDir,
		"--username=postgres", "--socketdir=" + oldSocketDir,
		fmt.Sprintf("--old-port=%d", oldPort), "--check",
	}
}

// parseLocaleRow reads localeQuery's single row (psql -XAt -F '|').
func parseLocaleRow(row string, checksums bool) (clusterLocale, error) {
	fields := strings.Split(strings.TrimSpace(row), "|")
	if len(fields) != 5 || fields[0] == "" {
		return clusterLocale{}, fmt.Errorf("unexpected template1 locale row %q", row)
	}
	return clusterLocale{Encoding: fields[0], Collate: fields[1], Ctype: fields[2],
		LocaleProvider: fields[3], ICULocale: fields[4], Checksums: checksums}, nil
}
