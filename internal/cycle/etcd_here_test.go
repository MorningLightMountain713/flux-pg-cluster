package cycle

import (
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
)

func TestAnEtcdThatServesNoClientIsFoundByItsPeerPort(t *testing.T) {
	port := func(s *httptest.Server) int {
		_, p, _ := net.SplitHostPort(s.Listener.Addr().String())
		n, _ := strconv.Atoi(p)
		return n
	}
	answers := func(path, body string) *httptest.Server {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != path {
				http.NotFound(w, r)
				return
			}
			fmt.Fprint(w, body)
		}))
		t.Cleanup(s.Close)
		return s
	}
	peer, health := answers("/members", `[]`), answers("/health", `{"health":"true"}`)
	silent := httptest.NewServer(http.NotFoundHandler())
	silent.Close()

	for _, c := range []struct {
		what            string
		peer, published *httptest.Server
		want            string
	}{
		{"its peer port answers", peer, silent, "http://127.0.0.1:2379"},
		{"both answer", peer, health, "http://127.0.0.1:2379"},
		{"only the published port answers", silent, health, fmt.Sprintf("http://127.0.0.1:%d", port(health))},
		{"nothing answers", silent, silent, ""},
	} {
		cfg := &config.Config{MemberAddress: "127.0.0.1", EtcdClientPort: 2379, EtcdPeerPort: port(c.peer), HostEtcdClientPort: port(c.published)}
		if got := etcdHere(cfg); got != c.want {
			t.Errorf("%s: %q, want %q", c.what, got, c.want)
		}
	}
}
