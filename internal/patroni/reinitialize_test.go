package patroni

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
)

func TestReinitializeAsksForAForcedCloneFromTheLeader(t *testing.T) {
	var got map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/reinitialize" {
			http.Error(w, "unexpected "+r.Method+" "+r.URL.Path, http.StatusBadRequest)
			return
		}
		b, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(b, &got)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	host, port, _ := net.SplitHostPort(srv.Listener.Addr().String())
	p, _ := strconv.Atoi(port)
	c := New(false, p)
	defer c.Close()
	if err := c.Reinitialize(context.Background(), host); err != nil {
		t.Fatal(err)
	}
	if got["force"] != true || got["from-leader"] != true {
		t.Fatalf("body %v", got)
	}
}

func TestReinitializeReportsARefusal(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "Access is denied", http.StatusForbidden)
	}))
	defer srv.Close()
	host, port, _ := net.SplitHostPort(srv.Listener.Addr().String())
	p, _ := strconv.Atoi(port)
	c := New(false, p)
	defer c.Close()
	if err := c.Reinitialize(context.Background(), host); err == nil {
		t.Fatal("a refused reinitialize must be an error")
	}
}
