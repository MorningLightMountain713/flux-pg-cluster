//go:build linux

package proc

import (
	"os"
	"syscall"
)

// StdinFromDevNull makes /dev/null this process's stdin.
func StdinFromDevNull() error {
	f, err := os.Open(os.DevNull)
	if err != nil {
		return err
	}
	defer f.Close()
	return syscall.Dup3(int(f.Fd()), 0, 0)
}
