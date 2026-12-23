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

// SourceMajor asks the source's members, in turn, for their PostgreSQL major.
func SourceMajor(cfg *config.Config, src config.MoveSource) (string, error) {
	var last error
	for _, host := range cfg.MoveFromIPs {
		out, err := member.SourceSQL(cfg, src, host, "SHOW server_version_num")
		if err == nil {
			return majorFromVersionNum(out)
		}
		last = fmt.Errorf("%s: %w", host, err)
	}
	return "", fmt.Errorf("no member of %s answered: %v", src.App, last)
}
