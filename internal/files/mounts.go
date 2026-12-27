package files

import (
	"errors"
	"path"
	"strings"
)

// KeptOutsideContainer reports whether what is written at p outlasts the
// container, by a mount table in the form of /proc/self/mountinfo: the mount p
// is under is neither the container's root nor memory.
func KeptOutsideContainer(mountinfo, p string) (bool, error) {
	point, kind := "", ""
	for _, line := range strings.Split(mountinfo, "\n") {
		before, after, ok := strings.Cut(line, " - ")
		fields, tail := strings.Fields(before), strings.Fields(after)
		if !ok || len(fields) < 5 || len(tail) == 0 {
			continue
		}
		at := fields[4]
		if under(p, at) && len(at) >= len(point) { // the last of several mounts at one point covers the others
			point, kind = at, tail[0]
		}
	}
	if point == "" {
		return false, errors.New("no mount table")
	}
	return point != "/" && kind != "tmpfs" && kind != "ramfs", nil
}

func under(p, dir string) bool {
	return dir == "/" || p == path.Clean(dir) || strings.HasPrefix(p, path.Clean(dir)+"/")
}
