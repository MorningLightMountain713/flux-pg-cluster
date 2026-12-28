package patronicfg

import (
	"fmt"
	"os"
	"regexp"
)

var failoverPriorityLine = regexp.MustCompile(`(?m)^  failover_priority: \d+$`)

// SetFailoverPriority writes this member's failover_priority into Patroni's
// configuration at path, and reports whether that changed it.
func SetFailoverPriority(path string, priority int) (changed bool, err error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return false, err
	}
	if !failoverPriorityLine.Match(b) {
		return false, fmt.Errorf("no failover_priority in %s", path)
	}
	out := failoverPriorityLine.ReplaceAll(b, fmt.Appendf(nil, "  failover_priority: %d", priority))
	if string(out) == string(b) {
		return false, nil
	}
	return true, os.WriteFile(path, out, 0o644)
}
