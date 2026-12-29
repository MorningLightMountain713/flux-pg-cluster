package proc

import (
	"os"
	"regexp"
	"strconv"
	"testing"
)

// The supervisor stops its programs one after another, the highest priority
// first.
func TestPatroniIsStoppedFirstAndEtcdLast(t *testing.T) {
	b, err := os.ReadFile("../../supervisord.conf")
	if err != nil {
		t.Fatal(err)
	}
	priority := map[string]int{}
	for _, m := range regexp.MustCompile(`(?ms)^\[program:([a-z-]+)\].*?^priority=(\d+)$`).FindAllStringSubmatch(string(b), -1) {
		priority[m[1]], _ = strconv.Atoi(m[2])
	}
	if len(priority) != 8 {
		t.Fatalf("read %v", priority)
	}
	for name, p := range priority {
		if name != Patroni && p >= priority[Patroni] {
			t.Errorf("%s (%d) is stopped before Patroni (%d)", name, p, priority[Patroni])
		}
		if name != Etcd && p <= priority[Etcd] {
			t.Errorf("%s (%d) is stopped after etcd (%d)", name, p, priority[Etcd])
		}
	}
	if priority["fence"] >= priority[Patroni] {
		t.Error("the fence ends before the Patroni that renews it")
	}
}

// PATRONI_PRIMARY_STOP_TIMEOUT decides how long PostgreSQL may take to stop, and it can be set.
func TestTheSupervisorDoesNotKillAPatroniThatIsStopping(t *testing.T) {
	b, err := os.ReadFile("../../supervisord.conf")
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`(?ms)^\[program:patroni\][^\[]*?^stopwaitsecs=(\d+)$`).FindStringSubmatch(string(b))
	if m == nil {
		t.Fatal("Patroni has the supervisor's default, 10 seconds")
	}
	if n, _ := strconv.Atoi(m[1]); n < 3600 {
		t.Errorf("Patroni is killed %d seconds after it was told to stop", n)
	}
}
