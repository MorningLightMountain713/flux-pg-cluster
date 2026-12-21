package main

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// postgresRoot holds one directory per PostgreSQL major the image carries.
const postgresRoot = "/usr/lib/postgresql"

// postgresMajorPlan says which PostgreSQL major runs on this member, and the
// major the cluster is asked to upgrade to, if any.
type postgresMajorPlan struct {
	Run       string
	UpgradeTo string
}

// planPostgresMajor decides which major runs.
//
// Existing data runs on its own major (dataMajor, from PG_VERSION) whatever the
// image's default. An upgrade is planned only when the spec names a higher
// major explicitly (requested); a lower requested major is refused, because a
// downgrade is a dump and restore. Without data, a new cluster is created at
// requested, or at the image's default when the spec names none, and never
// below oldestNew: a major past end of life runs existing data only.
func planPostgresMajor(dataMajor, requested, imageDefault, oldestNew string, available []string) (postgresMajorPlan, error) {
	carried := map[string]bool{}
	for _, major := range available {
		carried[major] = true
	}
	if len(carried) == 0 {
		return postgresMajorPlan{}, fmt.Errorf("no PostgreSQL major under %s", postgresRoot)
	}
	need := func(major, why string) error {
		if !carried[major] {
			return fmt.Errorf("%s PostgreSQL %s, which this image does not carry (it carries %s)", why, major, strings.Join(sortedMajors(available), ", "))
		}
		return nil
	}
	if dataMajor == "" {
		major := requested
		if major == "" {
			major = imageDefault
		}
		if err := need(major, "a new cluster needs"); err != nil {
			return postgresMajorPlan{}, err
		}
		if majorNumber(major) < majorNumber(oldestNew) {
			return postgresMajorPlan{}, fmt.Errorf("a new cluster cannot be created at PostgreSQL %s, which is past end of life; use %s or later", major, oldestNew)
		}
		return postgresMajorPlan{Run: major}, nil
	}
	if err := need(dataMajor, "the data directory holds"); err != nil {
		return postgresMajorPlan{}, err
	}
	if requested == "" || requested == dataMajor {
		return postgresMajorPlan{Run: dataMajor}, nil
	}
	if majorNumber(requested) < majorNumber(dataMajor) {
		return postgresMajorPlan{}, fmt.Errorf("POSTGRES_MAJOR=%s is below the data directory's PostgreSQL %s; a downgrade is a dump and restore into a new cluster", requested, dataMajor)
	}
	if err := need(requested, "POSTGRES_MAJOR asks for"); err != nil {
		return postgresMajorPlan{}, err
	}
	return postgresMajorPlan{Run: dataMajor, UpgradeTo: requested}, nil
}

// availablePostgresMajors lists the majors whose server binary is under root.
func availablePostgresMajors(root string) []string {
	entries, err := os.ReadDir(root)
	if err != nil {
		return nil
	}
	var majors []string
	for _, entry := range entries {
		if majorNumber(entry.Name()) == 0 {
			continue
		}
		if _, err := os.Stat(filepath.Join(root, entry.Name(), "bin", "postgres")); err == nil {
			majors = append(majors, entry.Name())
		}
	}
	return sortedMajors(majors)
}

// dataPostgresMajor reads PG_VERSION from dataDir; empty when there is no data.
func dataPostgresMajor(dataDir string) (string, error) {
	data, err := os.ReadFile(filepath.Join(dataDir, "PG_VERSION"))
	if os.IsNotExist(err) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(data)), nil
}

// currentPostgresPlan plans from this container's PGDATA, the spec's
// POSTGRES_MAJOR and the image's DEFAULT_POSTGRES_MAJOR and
// OLDEST_NEW_CLUSTER_MAJOR.
func currentPostgresPlan() (postgresMajorPlan, error) {
	dataMajor := ""
	dir, found, err := locateDataDir(postgresMount)
	if err != nil {
		return postgresMajorPlan{}, err
	}
	if found {
		if dataMajor, err = dataPostgresMajor(dir); err != nil {
			return postgresMajorPlan{}, fmt.Errorf("read PG_VERSION: %w", err)
		}
	}
	return planPostgresMajor(
		dataMajorOrMoveSource(dataMajor, found),
		strings.TrimSpace(os.Getenv("POSTGRES_MAJOR")),
		strings.TrimSpace(os.Getenv("DEFAULT_POSTGRES_MAJOR")),
		strings.TrimSpace(os.Getenv("OLDEST_NEW_CLUSTER_MAJOR")),
		availablePostgresMajors(postgresRoot),
	)
}

// discoverPostgresBinDir returns the binary directory of the major that runs
// on this member.
func discoverPostgresBinDir() (string, error) {
	plan, err := currentPostgresPlan()
	if err != nil {
		return "", err
	}
	return filepath.Join(postgresRoot, plan.Run, "bin"), nil
}

func majorNumber(major string) int {
	n, err := strconv.Atoi(major)
	if err != nil || n < 10 {
		return 0
	}
	return n
}

func sortedMajors(majors []string) []string {
	out := append([]string(nil), majors...)
	sort.Slice(out, func(i, j int) bool { return majorNumber(out[i]) < majorNumber(out[j]) })
	return out
}
