package main

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
)

// pg_control says how far a server had come at its last checkpoint, or for a
// replica when it last wrote out a page. What a killed server had confirmed is
// in its WAL.

var walSegmentName = regexp.MustCompile(`^[0-9A-F]{24}$`)

// durablePosition is how far the data in dataDir reaches without its server:
// the end of its WAL, or pg_control's position where that is further.
func durablePosition(control postgresControlData, binDir, dataDir string) (postgresRecoveryPosition, error) {
	recorded, err := control.recoveryPosition()
	end, found := walEnd(filepath.Join(dataDir, "pg_wal"), func(segment string) (uint64, bool) {
		return lastRecordEnd(exec.Command(filepath.Join(binDir, "pg_waldump"), segment))
	})
	if found && end.after(recorded) {
		return end, nil
	}
	return recorded, err
}

func (p postgresRecoveryPosition) after(q postgresRecoveryPosition) bool {
	return p.Timeline > q.Timeline || p.Timeline == q.Timeline && p.LSN > q.LSN
}

// walEnd is the end of the last record on the newest timeline in walDir, as
// recordEnd finds it in a segment.
func walEnd(walDir string, recordEnd func(segment string) (uint64, bool)) (postgresRecoveryPosition, bool) {
	entries, err := os.ReadDir(walDir)
	if err != nil {
		return postgresRecoveryPosition{}, false
	}
	slices.Reverse(entries) // by name: the newest timeline first, its last segment first
	for _, e := range entries {
		segment := filepath.Join(walDir, e.Name())
		if !walSegmentName.MatchString(e.Name()) || !holdsItsOwnWAL(segment) {
			continue
		}
		if end, ok := recordEnd(segment); ok {
			timeline, _ := strconv.ParseUint(e.Name()[:8], 16, 32)
			return postgresRecoveryPosition{Timeline: timeline, LSN: end}, true
		}
	}
	return postgresRecoveryPosition{}, false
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
	start, err := parsePostgresLSN(string(m[2]))
	return start + (length+7)&^7, err == nil // a record starts at a multiple of 8
}

// selectNewest is the copy a recovery starts the cluster from: on the highest
// timeline, whose promotion needed a holder of every acknowledged write, the
// primary, which wrote all of it, or else the replica with the furthest WAL.
func selectNewest(copies []peerIdentityResult) (recoveryAuthority, bool, string) {
	refused := func(format string, args ...any) (recoveryAuthority, bool, string) {
		return recoveryAuthority{}, false, fmt.Sprintf(format, args...)
	}
	var best peerIdentityResult
	var at postgresRecoveryPosition
	for _, node := range copies {
		p := node.Identity
		if p.PostgresSystemIdentifier != copies[0].Identity.PostgresSystemIdentifier {
			return refused("PostgreSQL system IDs disagree: nodes %s and %s", copies[0].IP, node.IP)
		}
		if p.PostgresDurableRole != "primary" && p.PostgresDurableRole != "replica" {
			return refused("node %s has PostgreSQL data but durable role %q is ambiguous", node.IP, p.PostgresDurableRole)
		}
		lsn, err := parsePostgresLSN(p.PostgresWALPosition)
		if err != nil || lsn == 0 || p.PostgresTimeline == 0 {
			return refused("node %s has no readable durable WAL position", node.IP)
		}
		pos := postgresRecoveryPosition{Timeline: p.PostgresTimeline, LSN: lsn}
		leads, bestLeads := p.PostgresDurableRole == "primary", best.Identity.PostgresDurableRole == "primary"
		newer := false
		switch {
		case best.IP == "" || pos.Timeline != at.Timeline:
			newer = pos.Timeline > at.Timeline
		case leads && bestLeads:
			// Refused below if this timeline turns out to be the newest.
			best.Err = fmt.Errorf("multiple durable primary candidates on timeline %d: %s and %s", at.Timeline, best.IP, node.IP)
		case leads != bestLeads:
			newer = leads
		default:
			newer = pos.LSN > at.LSN || pos.LSN == at.LSN && p.NodeName < best.Identity.NodeName
		}
		if newer {
			best, at = node, pos
		}
	}
	if best.Err != nil {
		return refused("%v", best.Err)
	}
	return recoveryAuthority{IP: best.IP, NodeName: best.Identity.NodeName, SystemID: best.Identity.PostgresSystemIdentifier}, true,
		fmt.Sprintf("of %d copies %s holds the newest data: %s, timeline %d LSN %s",
			len(copies), best.Identity.NodeName, best.Identity.PostgresDurableRole, at.Timeline, formatPostgresLSN(at.LSN))
}
