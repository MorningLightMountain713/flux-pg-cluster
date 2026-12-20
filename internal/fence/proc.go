package fence

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// ListProcesses reads the process table under procRoot (/proc), leaving out
// processes that have exited and wait to be reaped.
func ListProcesses(procRoot string) ([]Process, error) {
	entries, err := os.ReadDir(procRoot)
	if err != nil {
		return nil, err
	}
	var out []Process
	for _, e := range entries {
		pid, err := strconv.Atoi(e.Name())
		if err != nil {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(procRoot, e.Name(), "stat"))
		if err != nil {
			continue // exited since the listing
		}
		p, state, ok := parseStat(pid, string(raw))
		if !ok || state == "Z" || state == "X" {
			continue
		}
		out = append(out, p)
	}
	return out, nil
}

// parseStat reads "pid (comm) state ...": comm may hold spaces and
// parentheses, so it ends at the last ')'.
func parseStat(pid int, stat string) (Process, string, bool) {
	open, end := strings.IndexByte(stat, '('), strings.LastIndexByte(stat, ')')
	if open < 0 || end < open {
		return Process{}, "", false
	}
	rest := strings.Fields(stat[end+1:])
	if len(rest) < 1 {
		return Process{}, "", false
	}
	return Process{PID: pid, Comm: stat[open+1 : end]}, rest[0], true
}
