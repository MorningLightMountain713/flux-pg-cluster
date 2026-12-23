package upgrade

import (
	"slices"
	"strings"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
)

func TestUpgradeInitdbArgsMatchTheOldCluster(t *testing.T) {
	libc := clusterLocale{Encoding: "UTF8", Collate: "C.UTF-8", Ctype: "C.UTF-8", LocaleProvider: "c", Checksums: true}
	args := upgradeInitdbArgs("18", "/usr/lib/postgresql/18/bin", "/data/pg18", libc)
	for _, want := range []string{"--encoding=UTF8", "--lc-collate=C.UTF-8", "--lc-ctype=C.UTF-8", "--data-checksums", "-D"} {
		if !slices.Contains(args, want) {
			t.Errorf("missing %s in %v", want, args)
		}
	}
	noSums := libc
	noSums.Checksums = false
	if !slices.Contains(upgradeInitdbArgs("18", "b", "d", noSums), "--no-data-checksums") {
		t.Error("PostgreSQL 18 initdb enables checksums unless told not to")
	}
	if slices.Contains(upgradeInitdbArgs("17", "b", "d", noSums), "--no-data-checksums") {
		t.Error("initdb before 18 has no --no-data-checksums")
	}
	icu := clusterLocale{Encoding: "UTF8", Collate: "en_US.UTF-8", Ctype: "en_US.UTF-8", LocaleProvider: "i", ICULocale: "und"}
	if a := upgradeInitdbArgs("18", "b", "d", icu); !slices.Contains(a, "--locale-provider=icu") || !slices.Contains(a, "--icu-locale=und") {
		t.Errorf("ICU locale not carried: %v", a)
	}
}

func TestPgUpgradeArgsLinkAndCheck(t *testing.T) {
	args := pgUpgradeArgs("/o/bin", "/n/bin", "/data/pg15", "/data/pg18", "/run/pgu", true)
	if args[0] != "/n/bin/pg_upgrade" || !slices.Contains(args, "--link") || !slices.Contains(args, "--check") {
		t.Fatalf("got %v", args)
	}
	if slices.Contains(pgUpgradeArgs("/o", "/n", "a", "b", "s", false), "--check") {
		t.Fatal("the real run must not be a check")
	}
}

func TestLocaleQueryFollowsTheCatalog(t *testing.T) {
	if q := localeQueryFor("17"); !strings.Contains(q, "datlocale") {
		t.Error(q)
	}
	if q := localeQueryFor("15"); !strings.Contains(q, "daticulocale") || strings.Contains(q, "datlocale,") {
		t.Error(q)
	}
	if q := localeQueryFor("14"); strings.Contains(q, "datlocprovider") || strings.Contains(q, "icu") {
		t.Error(q)
	}
}

func TestParseLocaleRow(t *testing.T) {
	l, err := parseLocaleRow("UTF8|C.UTF-8|C.UTF-8|c|\n", true)
	if err != nil || l.Encoding != "UTF8" || l.LocaleProvider != "c" || !l.Checksums {
		t.Fatalf("%+v %v", l, err)
	}
	if _, err := parseLocaleRow("", false); err == nil {
		t.Fatal("an empty row must be refused")
	}
}

func TestPgUpgradeStartsTheOldServerWithItsOwnAccessFiles(t *testing.T) {
	args := pgUpgradeArgs("/o", "/n", "/data/pg15", "/data/pg18", "/s", true)
	want := "--old-options=-c hba_file=/data/pg15/pg_hba.conf -c ident_file=/data/pg15/pg_ident.conf"
	if !slices.Contains(args, want) {
		t.Fatalf("missing %q in %v", want, args)
	}
}

func TestTheLiveCheckReachesTheRunningServerAndLinksNothing(t *testing.T) {
	args := pgUpgradeLiveCheckArgs("/o/bin", "/n/bin", "/data/pg15", "/tmp/check", paths.PostgresSockets, 5432)
	for _, want := range []string{"--check", "--old-port=5432", "--socketdir=/var/run/postgresql", "--new-datadir=/tmp/check"} {
		if !slices.Contains(args, want) {
			t.Fatalf("missing %s: %v", want, args)
		}
	}
	if slices.Contains(args, "--link") {
		t.Fatalf("a live check across filesystems cannot test linking: %v", args)
	}
}
