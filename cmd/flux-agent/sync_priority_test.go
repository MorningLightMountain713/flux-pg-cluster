package main

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestSyncPriorityPrefersTheNearerReplica(t *testing.T) {
	near := syncPriority(15*time.Millisecond, true)
	far := syncPriority(150*time.Millisecond, true)
	if near <= far {
		t.Fatalf("15 ms gave %d, 150 ms gave %d: the nearer replica must rank higher", near, far)
	}
	if got := syncPriority(0, false); got != 1 || got >= far {
		t.Fatalf("an unmeasured replica ranks lowest, got %d", got)
	}
	if syncPriority(30*time.Second, true) < 2 {
		t.Fatal("a measured replica stays above an unmeasured one")
	}
}

func TestSyncPriorityIgnoresJitter(t *testing.T) {
	base := syncPriority(100*time.Millisecond, true)
	if syncPriorityChanged(base, syncPriority(105*time.Millisecond, true)) {
		t.Fatal("5 ms of jitter must not move the tag")
	}
	if !syncPriorityChanged(base, syncPriority(130*time.Millisecond, true)) {
		t.Fatal("a 30 ms change must move the tag")
	}
}

func TestSetPatroniTagRewritesOnlyTheTag(t *testing.T) {
	path := filepath.Join(t.TempDir(), "patroni.yml")
	yml := "scope: x\npostgresql:\n  sync_priority: 99\ntags:\n  nofailover: false\n  sync_priority: 1\n"
	if err := os.WriteFile(path, []byte(yml), 0o600); err != nil {
		t.Fatal(err)
	}
	if changed, err := setPatroniTag(path, "sync_priority", "985"); err != nil || !changed {
		t.Fatalf("changed=%v err=%v", changed, err)
	}
	got, _ := os.ReadFile(path)
	if !strings.Contains(string(got), "tags:\n  nofailover: false\n  sync_priority: 985\n") ||
		!strings.Contains(string(got), "postgresql:\n  sync_priority: 99\n") {
		t.Fatalf("only tags.sync_priority may change:\n%s", got)
	}
	if v, ok := readPatroniTag(path, "sync_priority"); !ok || v != "985" {
		t.Fatalf("read back %q %v", v, ok)
	}
	if changed, _ := setPatroniTag(path, "sync_priority", "985"); changed {
		t.Fatal("an unchanged value must not rewrite the file")
	}
	if _, err := setPatroniTag(path, "nosuch", "1"); err == nil {
		t.Fatal("a missing tag must be reported")
	}
}

func TestMedianConnectTimeMeasuresAListener(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			c.Close()
		}
	}()
	if d, ok := medianConnectTime(context.Background(), l.Addr().String(), 5); !ok || d <= 0 || d > time.Second {
		t.Fatalf("got %v %v", d, ok)
	}
	closed := l.Addr().String()
	l.Close()
	if _, ok := medianConnectTime(context.Background(), closed, 3); ok {
		t.Fatal("an unreachable primary is not measured")
	}
}
