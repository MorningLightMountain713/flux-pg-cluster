package fence

import (
	"syscall"
	"time"
	"unsafe"
)

// Monotonic reads CLOCK_MONOTONIC, the clock Python's time.monotonic reads: one
// clock for every process of the host, so a deadline is the same moment here
// and in Patroni.
func Monotonic() time.Duration {
	const clockMonotonic = 1
	var ts syscall.Timespec
	if _, _, errno := syscall.Syscall(syscall.SYS_CLOCK_GETTIME, clockMonotonic, uintptr(unsafe.Pointer(&ts)), 0); errno != 0 {
		panic("clock_gettime(CLOCK_MONOTONIC): " + errno.Error())
	}
	return time.Duration(ts.Nano())
}
