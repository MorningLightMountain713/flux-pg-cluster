package pg

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestControlDataGivesTheFurthestDurablePosition(t *testing.T) {
	control := ParseControl(`
Database system identifier:           7673588256370979449
Database cluster state:               shut down in recovery
Latest checkpoint location:           0/500
Latest checkpoint's TimeLineID:       7
Minimum recovery ending location:     0/900
Min recovery ending loc's timeline:   7
`)
	if control.SystemID != "7673588256370979449" || control.State != StateShutDownInRecovery {
		t.Fatalf("control data %#v", control)
	}
	if got := control.Fields["Latest checkpoint location"]; got != "0/500" {
		t.Fatalf("the field by its name: %q", got)
	}
	position, err := control.RecoveryPosition()
	if err != nil {
		t.Fatal(err)
	}
	if position.Timeline != 7 || position.LSN.String() != "0/900" {
		t.Fatalf("recovery position %#v, want timeline 7 at 0/900", position)
	}
	if _, err := ParseControl("Database cluster state: in production\n").RecoveryPosition(); err == nil {
		t.Fatal("control data without a checkpoint gave a position")
	}
}

func TestAPositionIsLaterOnALaterTimelineOrFurtherOnTheSame(t *testing.T) {
	for _, c := range []struct {
		p, q  Position
		after bool
	}{
		{Position{3, 10}, Position{2, 900}, true},
		{Position{2, 900}, Position{3, 10}, false},
		{Position{3, 11}, Position{3, 10}, true},
		{Position{3, 10}, Position{3, 10}, false},
	} {
		if got := c.p.After(c.q); got != c.after {
			t.Errorf("%v after %v: %v", c.p, c.q, got)
		}
	}
}

func TestAnLSNReadsAndWritesAsPostgreSQLDoes(t *testing.T) {
	parsed, err := ParseLSN(" 16/B374D848\n")
	if err != nil {
		t.Fatal(err)
	}
	if parsed != 0x16B374D848 || parsed.String() != "16/B374D848" {
		t.Fatalf("parsed %#x, written %s", uint64(parsed), parsed)
	}
	for _, bad := range []string{"", "x", "0", "1/2/3", "G/0", "0/100000000"} {
		if _, err := ParseLSN(bad); err == nil {
			t.Errorf("%q was read as an LSN", bad)
		}
	}
}

func TestLSNsCompareAcrossTheirHighHalf(t *testing.T) {
	for _, c := range []struct {
		lsn, target string
		want        bool
	}{
		{"0/3000028", "0/3000028", true},
		{"0/30000A0", "0/3000028", true},
		{"0/2FFFFFF", "0/3000028", false},
		{"1/0", "0/FFFFFFFF", true},
		{"0/FFFFFFFF", "1/0", false},
		{"0/A0", "0/1A0", false},
		{"2/10", "10/0", false},
	} {
		if got, err := LSNAtLeast(c.lsn, c.target); err != nil || got != c.want {
			t.Errorf("%s >= %s: %v %v", c.lsn, c.target, got, err)
		}
	}
	if _, err := LSNAtLeast("", "0/1"); err == nil {
		t.Error("an empty LSN compared")
	}
	if _, err := LSNAtLeast("0/1", "x"); err == nil {
		t.Error("a malformed target compared")
	}
}

func TestALiteralDoublesItsQuotes(t *testing.T) {
	if got := Literal("it's"); got != "'it''s'" {
		t.Fatalf("%s", got)
	}
}

// The limit ends the program Command names, not a wrapper around it: the
// program is the direct child, and it is gone when the wait returns.
func TestTheLimitEndsTheProgramItself(t *testing.T) {
	pidFile := filepath.Join(t.TempDir(), "pid")
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	cmd := Command(ctx, "sh", "-c", "echo $$ > "+pidFile+"; exec sleep 30")
	if cmd.Dir != "/tmp" {
		t.Fatalf("runs in %q, want /tmp", cmd.Dir)
	}
	started := time.Now()
	err := cmd.Run()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || !exit.Sys().(syscall.WaitStatus).Signaled() {
		t.Fatalf("the program ended with %v, want ended by the limit's signal", err)
	}
	if took := time.Since(started); took > 5*time.Second {
		t.Fatalf("the limit of 0.3 s took %v", took)
	}
	raw, err := os.ReadFile(pidFile)
	if err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(string(raw)) != strconv.Itoa(cmd.Process.Pid) {
		t.Fatalf("the program ran as pid %s, the agent's child is %d: something stands between them", strings.TrimSpace(string(raw)), cmd.Process.Pid)
	}
}

// A limit ends psql only when psql is the program the agent starts.
func TestTheLocalFormsStartPsqlItself(t *testing.T) {
	cmd := local(context.Background(), 5433, "-At")
	if got := strings.Join(cmd.Args, " "); got != "psql -X -h /var/run/postgresql -p 5433 -d postgres -At" {
		t.Fatalf("the local psql is %q", got)
	}
}
