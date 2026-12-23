package etcdboot

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
)

func TestAPutOnAStaleRevisionIsRefusedByRealEtcd(t *testing.T) {
	etcd, _ := etcdBinaries(t)
	ec := etcdmgr.New(startEtcd(t, etcd, "1h"), nil)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	key := "/patroni/pg/config"
	var err error
	for i := 0; i < 50; i++ { // etcd takes a moment to serve
		if _, err = ec.GetRevisioned(ctx, key); err == nil {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if err != nil {
		t.Fatal(err)
	}

	first := "{\"pause\": true, \"postgresql\": {\"pg_hba\": [\"hostssl all all 0.0.0.0/0 scram-sha-256\"]}}\nend"
	if err := ec.PutIfModRev(ctx, key, first, 0); err != nil {
		t.Fatalf("create on an absent key: %v", err)
	}
	read, err := ec.GetRevisioned(ctx, key)
	if err != nil || read.Value != first || read.ModRev == 0 {
		t.Fatalf("read back %q at %d (%v), want the value written", read.Value, read.ModRev, err)
	}
	if err := ec.PutIfModRev(ctx, key, "again", 0); !errors.Is(err, etcdmgr.ErrChanged) {
		t.Fatalf("create on an existing key answered %v, want ErrChanged", err)
	}

	if err := ec.Set(ctx, key, "written beside"); err != nil {
		t.Fatal(err)
	}
	if err := ec.PutIfModRev(ctx, key, "stale", read.ModRev); !errors.Is(err, etcdmgr.ErrChanged) {
		t.Fatalf("put on a stale revision answered %v, want ErrChanged", err)
	}
	now, err := ec.GetRevisioned(ctx, key)
	if err != nil || now.Value != "written beside" {
		t.Fatalf("value %q after a refused put (%v), want the write beside it kept", now.Value, err)
	}
	if err := ec.PutIfModRev(ctx, key, "current", now.ModRev); err != nil {
		t.Fatalf("put on the current revision: %v", err)
	}
}

func TestADeleteOnAStaleRevisionIsRefusedByRealEtcd(t *testing.T) {
	etcd, _ := etcdBinaries(t)
	ec := etcdmgr.New(startEtcd(t, etcd, "1h"), nil)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	key := "/patroni/pg/initialize"
	var err error
	for i := 0; i < 50; i++ {
		if err = ec.PutIfModRev(ctx, key, "", 0); err == nil {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if err != nil {
		t.Fatal(err)
	}
	read, _ := ec.GetRevisioned(ctx, key)
	if err := ec.Set(ctx, key, "7658016226426195263"); err != nil {
		t.Fatal(err)
	}
	if err := ec.DeleteIfModRev(ctx, key, read.ModRev); !errors.Is(err, etcdmgr.ErrChanged) {
		t.Fatalf("delete on a stale revision answered %v, want ErrChanged", err)
	}
	now, _ := ec.GetRevisioned(ctx, key)
	if now.Value != "7658016226426195263" {
		t.Fatalf("value %q after a refused delete", now.Value)
	}
	if err := ec.DeleteIfModRev(ctx, key, now.ModRev); err != nil {
		t.Fatalf("delete on the current revision: %v", err)
	}
	if gone, _ := ec.GetRevisioned(ctx, key); gone.ModRev != 0 {
		t.Fatalf("the key survived its delete: %+v", gone)
	}
}

func TestAKeysHistoryIsReplayedWithoutWaitingOutTheWatch(t *testing.T) {
	etcd, _ := etcdBinaries(t)
	ec := etcdmgr.New(startEtcd(t, etcd, "1h"), nil)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	key := "/patroni/s/leader"
	var first int64
	for i, holder := range []string{"node1", "node2", "node1", "node3"} {
		if err := ec.Set(ctx, key, holder); err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			r, _ := ec.GetRevisioned(ctx, key)
			first = r.ModRev
		}
	}
	start := time.Now()
	events, err := ec.KeyHistory(ctx, key, first)
	took := time.Since(start)
	if err != nil || len(events) != 4 || events[3].Value != "node3" {
		t.Fatalf("history %+v %v", events, err)
	}
	if took > 1500*time.Millisecond {
		t.Fatalf("the replay took %s: it waited out the watch instead of stopping at the key's last version", took)
	}
	last, _ := ec.GetRevisioned(ctx, key)
	start = time.Now()
	if events, err := ec.KeyHistory(ctx, key, last.ModRev+1); err != nil || len(events) != 0 || time.Since(start) > 1500*time.Millisecond {
		t.Fatalf("no version since the start: %+v %v in %s", events, err, time.Since(start))
	}
}
