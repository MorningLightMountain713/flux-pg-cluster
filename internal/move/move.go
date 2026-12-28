package move

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
)

// majorFromVersionNum is the major of a server_version_num (150012 -> "15").
func majorFromVersionNum(num string) (string, error) {
	n, err := strconv.Atoi(strings.TrimSpace(num))
	if err != nil || n < 100000 {
		return "", fmt.Errorf("server_version_num %q", num)
	}
	return strconv.Itoa(n / 10000), nil
}

// SourceDatabase is the database a move copies.
type SourceDatabase struct {
	Major    string
	SystemID string
}

const sourceDatabaseQuery = "SELECT current_setting('server_version_num') || '|' || system_identifier FROM pg_control_system()"

// parseSourceDatabase reads one row of sourceDatabaseQuery.
func parseSourceDatabase(row string) (SourceDatabase, error) {
	num, id, ok := strings.Cut(strings.TrimSpace(row), "|")
	if _, err := strconv.ParseUint(id, 10, 64); !ok || err != nil {
		return SourceDatabase{}, fmt.Errorf("source database %q", row)
	}
	major, err := majorFromVersionNum(num)
	return SourceDatabase{Major: major, SystemID: id}, err
}

// ReadSourceDatabase asks the source's members, in turn, which database they run.
func ReadSourceDatabase(cfg *config.Config, src config.MoveSource) (SourceDatabase, error) {
	var last error
	for _, host := range cfg.MoveFromIPs {
		out, err := member.SourceSQL(cfg, src, host, sourceDatabaseQuery)
		if err == nil {
			return parseSourceDatabase(out)
		}
		last = fmt.Errorf("%s: %w", host, err)
	}
	return SourceDatabase{}, fmt.Errorf("no member of %s answered: %v", src.App, last)
}
