// Package files holds the few file operations every part of the agent uses.
package files

import (
	"crypto/rand"
	"encoding/hex"
	"os"
	"path/filepath"
)

// Exists reports whether something is at p, a file or a directory.
func Exists(p string) bool {
	_, err := os.Stat(p)
	return err == nil
}

// DirExists reports whether a directory is at p.
func DirExists(p string) bool {
	st, err := os.Stat(p)
	return err == nil && st.IsDir()
}

// WriteAtomic puts data at path so that a reader finds the old content or the
// new, never a part, and the new content survives a crash once it returns. The
// file and its temporary name are readable by every user: PostgreSQL reads
// what lies in its data directory while pg_basebackup walks it.
func WriteAtomic(path string, data []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return err
	}
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return err
	}
	f, err := os.OpenFile(filepath.Join(filepath.Dir(path), ".cluster-"+hex.EncodeToString(nonce[:])), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if err = os.Rename(f.Name(), path); err != nil {
		return err
	}
	d, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
