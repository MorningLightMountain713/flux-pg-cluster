package etcdboot

import (
	"os"
	"strings"
	"testing"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
)

func TestTheClusterEnvironmentStandsOverTheContainersForWhatTheContainerHas(t *testing.T) {
	t.Setenv("PATRONI_SCOPE", "from-the-spec")
	t.Setenv("PATRONI_LOG_LEVEL", "")
	os.Unsetenv("MEMBER_ADDRESS")
	adoptClusterEnv([][2]string{{"PATRONI_SCOPE", "settled"}, {"PATRONI_LOG_LEVEL", "INFO"}, {"MEMBER_ADDRESS", "10.0.0.1"}})
	if got := os.Getenv("PATRONI_SCOPE"); got != "settled" {
		t.Errorf("a setting the container has kept %q", got)
	}
	if got := os.Getenv("PATRONI_LOG_LEVEL"); got != "INFO" {
		t.Errorf("a setting the container has empty kept %q", got)
	}
	if _, has := os.LookupEnv("MEMBER_ADDRESS"); has {
		t.Error("a setting the container lacks was added")
	}
}

func TestPatroniStartsAfterThePromiseAndOnceEtcdAnswers(t *testing.T) {
	var out strings.Builder
	var pauses []time.Duration
	asked := 0
	beforePatroni(&config.Config{EtcdClientPort: 2379, TLSEnabled: true}, &out, 30*time.Second,
		func() bool { asked++; return asked == 3 },
		func(d time.Duration) { pauses = append(pauses, d) })
	if len(pauses) != 3 || pauses[0] != 30*time.Second || pauses[1] != 2*time.Second || pauses[2] != 2*time.Second {
		t.Fatalf("paused %v, want the promise and then 2 s for each look that found no etcd", pauses)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	want := []string{"PATRONI STARTING:", "Config file: /etc/patroni/patroni.yml", "User:", "Waiting for etcd...",
		"Checking etcd health at: https://localhost:2379/health", "Waiting for etcd...", "Waiting for etcd...", "etcd ready, starting Patroni"}
	if len(lines) != len(want) {
		t.Fatalf("lines %q", lines)
	}
	for i := range want {
		if !strings.HasPrefix(lines[i], want[i]) {
			t.Errorf("line %d is %q, want %q", i+1, lines[i], want[i])
		}
	}
}
