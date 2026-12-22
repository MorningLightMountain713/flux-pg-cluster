//go:build !linux

package fence

import "time"

var started = time.Now()

// Monotonic is a clock of this process only: the fence runs on Linux.
func Monotonic() time.Duration { return time.Since(started) }
