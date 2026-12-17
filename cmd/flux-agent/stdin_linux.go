//go:build linux

package main

import (
	"os"
	"syscall"
)

// stdinFromDevNull makes /dev/null this process's stdin.
func stdinFromDevNull() error {
	f, err := os.Open(os.DevNull)
	if err != nil {
		return err
	}
	defer f.Close()
	return syscall.Dup3(int(f.Fd()), 0, 0)
}
