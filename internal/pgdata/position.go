package pgdata

// pg_control says how far a server had come at its last checkpoint, or for a
// replica when it last wrote out a page. What a killed server had confirmed is
// in its WAL.

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"

	"github.com/RunOnFlux/flux-pg-cluster/internal/pg"
)

var walSegmentName = regexp.MustCompile(`^[0-9A-F]{24}$`)

// DurablePosition is how far the data in dataDir reaches without its server:
// the end of its WAL, or pg_control's position where that is further.
func DurablePosition(control pg.Control, binDir, dataDir string) (pg.Position, error) {
	recorded, err := control.RecoveryPosition()
	end, found := walEnd(filepath.Join(dataDir, "pg_wal"), func(segment string) (uint64, bool) {
		return lastRecordEnd(exec.Command(filepath.Join(binDir, "pg_waldump"), segment))
	})
	if found && end.After(recorded) {
		return end, nil
	}
	return recorded, err
}

// walEnd is the end of the last record on the newest timeline in walDir, as
// recordEnd finds it in a segment.
func walEnd(walDir string, recordEnd func(segment string) (uint64, bool)) (pg.Position, bool) {
	entries, err := os.ReadDir(walDir)
	if err != nil {
		return pg.Position{}, false
	}
	slices.Reverse(entries) // by name: the newest timeline first, its last segment first
	for _, e := range entries {
		segment := filepath.Join(walDir, e.Name())
		if !walSegmentName.MatchString(e.Name()) || !holdsItsOwnWAL(segment) {
			continue
		}
		if end, ok := recordEnd(segment); ok {
			timeline, _ := strconv.ParseUint(e.Name()[:8], 16, 32)
			return pg.Position{Timeline: timeline, LSN: pg.LSN(end)}, true
		}
	}
	return pg.Position{}, false
}

// holdsItsOwnWAL reports whether a segment was written since it got its name.
// PostgreSQL renames old segments for later use: until then their first page
// still carries the address it had before.
func holdsItsOwnWAL(segment string) bool {
	f, err := os.Open(segment)
	if err != nil {
		return false
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return false
	}
	var page [16]byte // XLogPageHeaderData: magic, info, timeline, then the page's address
	if _, err := io.ReadFull(f, page[:]); err != nil {
		return false
	}
	name := filepath.Base(segment)
	high, _ := strconv.ParseUint(name[8:16], 16, 32)
	number, _ := strconv.ParseUint(name[16:], 16, 32)
	return binary.NativeEndian.Uint64(page[8:]) == high<<32|number*uint64(info.Size())
}

var walRecord = regexp.MustCompile(`^rmgr: .* len \(rec/tot\): *\d+/ *(\d+), .* lsn: ([0-9A-F]+/[0-9A-F]+), `)

// lastRecordEnd is where the last record that dump prints ends. pg_waldump
// fails at the end of the WAL, after it has printed what there is.
func lastRecordEnd(dump *exec.Cmd) (uint64, bool) {
	out, err := dump.StdoutPipe()
	if err != nil || dump.Start() != nil {
		return 0, false
	}
	defer func() { _ = dump.Wait() }()
	return lastRecordEndIn(out)
}

func lastRecordEndIn(dump io.Reader) (uint64, bool) {
	var last []byte // of the hundreds of thousands a segment can hold
	lines := bufio.NewReaderSize(dump, 1<<16)
	for {
		line, err := lines.ReadSlice('\n')
		if bytes.HasPrefix(line, []byte("rmgr: ")) {
			last = append(last[:0], line...)
		}
		if err != nil && err != bufio.ErrBufferFull {
			break
		}
	}
	m := walRecord.FindSubmatch(last)
	if m == nil {
		return 0, false
	}
	length, _ := strconv.ParseUint(string(m[1]), 10, 32)
	start, err := pg.ParseLSN(string(m[2]))
	return uint64(start) + (length+7)&^7, err == nil // a record starts at a multiple of 8
}
