package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
)

func bootstrapTestConfig() *config.Config {
	return &config.Config{
		AppName:                     "capsule-postgres-prod",
		PatroniScope:                "postgres-cluster",
		MyName:                      "node-10-0-0-1",
		MyIP:                        "10.0.0.1",
		PostgresReplicationPassword: "test-replication-secret",
		EtcdInitialCluster: "node-10-0-0-1=https://10.0.0.1:12380," +
			"node-10-0-0-2=https://10.0.0.2:12380," +
			"node-10-0-0-3=https://10.0.0.3:12380",
	}
}

const testSystemID = "7658016226426196166"

// writeFakeEtcdctl puts a script named etcdctl into dir and runs it once: macOS
// checks a new executable at its first run, one at a time for the whole machine,
// which under load takes longer than the agent gives a request.
func writeFakeEtcdctl(t *testing.T, dir, script string) {
	t.Helper()
	path := filepath.Join(dir, "etcdctl")
	if err := os.WriteFile(path, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	var exit *exec.ExitError
	if err := exec.Command(path).Run(); err != nil && !errors.As(err, &exit) {
		t.Fatal(err)
	}
}

const upgradedSystemID = "7658016226426199999"

func grepLine(text, needle string) string {
	for _, l := range strings.Split(text, "\n") {
		if strings.Contains(l, needle) {
			return l
		}
	}
	return ""
}

// configStore holds one key with etcd's revision rule; beside runs once,
// between an edit's read and its write, as another writer would.
type configStore struct {
	value  string
	rev    int64
	beside func(s *configStore)
	puts   int
}

func (s *configStore) GetRevisioned(_ context.Context, _ string) (etcdmgr.RevisionedValue, error) {
	v := etcdmgr.RevisionedValue{Value: s.value, ModRev: s.rev}
	if s.beside != nil {
		b := s.beside
		s.beside = nil
		b(s)
	}
	return v, nil
}

func (s *configStore) PutIfModRev(_ context.Context, _ string, value string, modRev int64) error {
	s.puts++
	if modRev != s.rev {
		return etcdmgr.ErrChanged
	}
	s.value, s.rev = value, s.rev+1
	return nil
}

// write is another writer's change to one top-level field.
func (s *configStore) write(t *testing.T, field string, value any) {
	t.Helper()
	root := map[string]any{}
	if err := json.Unmarshal([]byte(s.value), &root); err != nil {
		t.Fatal(err)
	}
	root[field] = value
	b, _ := json.Marshal(root)
	s.value, s.rev = string(b), s.rev+1
}

func storedConfig(t *testing.T, s *configStore) map[string]any {
	t.Helper()
	root := map[string]any{}
	if err := json.Unmarshal([]byte(s.value), &root); err != nil {
		t.Fatal(err)
	}
	return root
}

func recoveryTestConfig() *config.Config {
	return &config.Config{
		AppName:                     "postgres-cluster",
		PatroniScope:                "postgres-cluster",
		MyName:                      "node-192-0-2-11",
		MyIP:                        "192.0.2.11",
		SSLEnabled:                  true,
		HostEtcdClientPort:          12379,
		HostEtcdPeerPort:            12380,
		EtcdClientPort:              2379,
		EtcdInitialCluster:          "node-192-0-2-10=https://192.0.2.10:12380,node-192-0-2-11=https://192.0.2.11:12380,node-192-0-2-12=https://192.0.2.12:12380",
		PatroniTTL:                  30,
		PatroniLoopWait:             10,
		PatroniRetryTimeout:         30,
		PatroniMaxLag:               33554432,
		PostgresSuperuserPassword:   "super'secret",
		PostgresReplicationPassword: "repl'secret",
	}
}

// specAPI serves the app's specification as the Flux API does: an encrypted
// one with its compose withheld, a public one in the clear.
func specAPI(t *testing.T, cfg *config.Config, encrypted bool) {
	t.Helper()
	body := `{"status":"success","data":{"name":"` + cfg.AppName + `","version":8,"instances":3,"compose":[{"name":"postgres"}]}}`
	if encrypted {
		body = `{"status":"success","data":{"name":"` + cfg.AppName + `","version":8,"instances":3,"enterprise":"c2VjcmV0","compose":[]}}`
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(body)) }))
	t.Cleanup(srv.Close)
	cfg.FluxAPIURL = srv.URL
}
