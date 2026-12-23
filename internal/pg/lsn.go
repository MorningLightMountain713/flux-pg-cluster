package pg

import (
	"fmt"
	"strconv"
	"strings"
)

// LSN is a position in PostgreSQL's WAL.
type LSN uint64

// ParseLSN reads an LSN as PostgreSQL writes it: two hexadecimal halves
// around a slash, 16/B374D848.
func ParseLSN(text string) (LSN, error) {
	high, low, ok := strings.Cut(strings.TrimSpace(text), "/")
	if !ok {
		return 0, fmt.Errorf("invalid PostgreSQL LSN %q", text)
	}
	h, err := strconv.ParseUint(high, 16, 32)
	if err != nil {
		return 0, fmt.Errorf("invalid PostgreSQL LSN %q: %w", text, err)
	}
	l, err := strconv.ParseUint(low, 16, 32)
	if err != nil {
		return 0, fmt.Errorf("invalid PostgreSQL LSN %q: %w", text, err)
	}
	return LSN(h<<32 | l), nil
}

// String is the LSN as PostgreSQL writes it.
func (l LSN) String() string {
	return fmt.Sprintf("%X/%X", uint64(l)>>32, uint64(l)&0xffffffff)
}

// LSNAtLeast reports whether lsn is at or past target, both as PostgreSQL
// writes them.
func LSNAtLeast(lsn, target string) (bool, error) {
	a, err := ParseLSN(lsn)
	if err != nil {
		return false, err
	}
	b, err := ParseLSN(target)
	if err != nil {
		return false, err
	}
	return a >= b, nil
}
