package guard

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/fluxapi"
)

func TestPartialPlacementViewPreservesListingsWithoutAuthorizingRecovery(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/apps/location/myapp":
			_, _ = io.WriteString(w, `{"status":"success","data":[{"ip":"10.0.0.1"},{"ip":"10.0.0.2"}]}`)
		case "/apps/appspecifications/myapp":
			_, _ = io.WriteString(w, `{"status":"success","data":{"name":"myapp","instances":3}}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	ips, complete := fetchPlacementView(context.Background(), fluxapi.New(srv.URL), "myapp")
	if complete || !slices.Equal(ips, []string{"10.0.0.1", "10.0.0.2"}) {
		t.Fatalf("partial view = %v, complete = %v", ips, complete)
	}
}
