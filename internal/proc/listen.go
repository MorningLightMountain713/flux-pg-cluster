package proc

import (
	"errors"
	"net"
	"os"
	"os/user"
	"path/filepath"
	"strconv"
)

// GiveTo makes owner, a user of this container, the owner of path. Only root
// can: for anyone else path is theirs already, and stays so.
func GiveTo(path, owner string) error {
	if os.Geteuid() != 0 {
		return nil
	}
	u, err := user.Lookup(owner)
	if err != nil {
		return err
	}
	uid, _ := strconv.Atoi(u.Uid)
	gid, _ := strconv.Atoi(u.Gid)
	return os.Chown(path, uid, gid)
}

// ListenOwnerOnly listens on a Unix socket at path that only owner can reach:
// its directory and the socket belong to owner with mode 0700 and 0600.
func ListenOwnerOnly(path, owner string) (net.Listener, error) {
	u, err := user.Lookup(owner)
	if err != nil {
		return nil, err
	}
	uid, _ := strconv.Atoi(u.Uid)
	gid, _ := strconv.Atoi(u.Gid)
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		return nil, err
	}
	if err := os.Chown(dir, uid, gid); err != nil {
		return nil, err
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	l, err := net.Listen("unix", path)
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(path, 0o600); err == nil {
		err = os.Chown(path, uid, gid)
	}
	if err != nil {
		l.Close()
		return nil, err
	}
	return l, nil
}
