package testkit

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

func BootstrapTestConfig() *config.Config {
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

const TestSystemID = "7658016226426196166"

// WriteFakeEtcdctl puts a script named etcdctl into dir and runs it once: macOS
// checks a new executable at its first run, one at a time for the whole machine,
// which under load takes longer than the agent gives a request.
func WriteFakeEtcdctl(t *testing.T, dir, script string) {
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

const UpgradedSystemID = "7658016226426199999"

func GrepLine(text, needle string) string {
	for _, l := range strings.Split(text, "\n") {
		if strings.Contains(l, needle) {
			return l
		}
	}
	return ""
}

// ConfigStore holds one key with etcd's revision rule; beside runs once,
// between an edit's read and its write, as another writer would.
type ConfigStore struct {
	Value  string
	Rev    int64
	Beside func(s *ConfigStore)
	Puts   int
}

func (s *ConfigStore) GetRevisioned(_ context.Context, _ string) (etcdmgr.RevisionedValue, error) {
	v := etcdmgr.RevisionedValue{Value: s.Value, ModRev: s.Rev}
	if s.Beside != nil {
		b := s.Beside
		s.Beside = nil
		b(s)
	}
	return v, nil
}

func (s *ConfigStore) PutIfModRev(_ context.Context, _ string, value string, modRev int64) error {
	s.Puts++
	if modRev != s.Rev {
		return etcdmgr.ErrChanged
	}
	s.Value, s.Rev = value, s.Rev+1
	return nil
}

// Write is another writer's change to one top-level field.
func (s *ConfigStore) Write(t *testing.T, field string, value any) {
	t.Helper()
	root := map[string]any{}
	if err := json.Unmarshal([]byte(s.Value), &root); err != nil {
		t.Fatal(err)
	}
	root[field] = value
	b, _ := json.Marshal(root)
	s.Value, s.Rev = string(b), s.Rev+1
}

func StoredConfig(t *testing.T, s *ConfigStore) map[string]any {
	t.Helper()
	root := map[string]any{}
	if err := json.Unmarshal([]byte(s.Value), &root); err != nil {
		t.Fatal(err)
	}
	return root
}

func RecoveryTestConfig() *config.Config {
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

// SpecAPI serves the app's specification as the Flux API does: an encrypted
// one with its compose withheld, a public one in the clear.
func SpecAPI(t *testing.T, cfg *config.Config, encrypted bool) {
	t.Helper()
	body := `{"status":"success","data":{"name":"` + cfg.AppName + `","version":8,"instances":3,"compose":[{"name":"postgres"}]}}`
	if encrypted {
		body = `{"status":"success","data":{"name":"` + cfg.AppName + `","version":8,"instances":3,"enterprise":"c2VjcmV0","compose":[]}}`
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(body)) }))
	t.Cleanup(srv.Close)
	cfg.FluxAPIURL = srv.URL
}
