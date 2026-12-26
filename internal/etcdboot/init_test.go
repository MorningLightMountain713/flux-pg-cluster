package etcdboot

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestDiscoverHostInfoRetriesUntilAvailable(t *testing.T) {
	original := hostInfoProbe
	t.Cleanup(func() { hostInfoProbe = original })

	attempts := 0
	hostInfoProbe = func(context.Context) hostInfo {
		attempts++
		if attempts == 3 {
			return hostInfo{AppName: "n8nstarter1786476319764", IP: "203.0.113.7"}
		}
		return hostInfo{}
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	got := discoverHostInfo(ctx, time.Millisecond, time.Millisecond)
	if got.AppName != "n8nstarter1786476319764" || got.IP != "203.0.113.7" {
		t.Fatalf("hostinfo = %+v", got)
	}
	if attempts != 3 {
		t.Fatalf("attempts = %d, want 3", attempts)
	}
}

// served is a test server that answers every request with body and counts them.
func served(t *testing.T, body string) (url string, asked *int) {
	t.Helper()
	asked = new(int)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		*asked++
		fmt.Fprint(w, body)
	}))
	t.Cleanup(srv.Close)
	return srv.URL, asked
}

func TestAMembersAddressIsTheOneFluxListsItsNodeAt(t *testing.T) {
	const listed, leavesFrom = "25.48.0.211", "212.71.244.159"
	flux := `{"status":"success","data":{"appName":"pglab1","ip":"` + listed + `"}}`
	notYet := `{"status":"error","data":{"message":"Host IP information not available at the moment"}}`
	for name, c := range map[string]struct {
		given    string   // MEMBER_ADDRESS
		known    hostInfo // hostinfo's answer from the app's name
		hostinfo string   // what hostinfo serves when asked for the address
		want     string
		echoes   int // requests the echo service must have had
		asks     bool
	}{
		"the deployment sets it":                      {given: "10.1.2.3", hostinfo: flux, want: "10.1.2.3"},
		"hostinfo named the app":                      {known: hostInfo{AppName: "pglab1", IP: listed}, hostinfo: flux, want: listed},
		"the name was given, hostinfo is asked":       {hostinfo: flux, want: listed, asks: true},
		"hostinfo has no address yet, then no answer": {hostinfo: notYet, want: leavesFrom, echoes: 1, asks: true},
		"hostinfo named the app and gave no address":  {known: hostInfo{AppName: "pglab1"}, hostinfo: flux, want: leavesFrom, echoes: 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("MEMBER_ADDRESS", c.given)
			t.Setenv("MY_IP", "")
			infoURL, infoAsked := served(t, c.hostinfo)
			echoURL, echoAsked := served(t, leavesFrom+"\n")
			oldURL, oldEchoes, oldWait := hostInfoURL, memberAddressEchoes, hostInfoAddressWait
			hostInfoURL, memberAddressEchoes, hostInfoAddressWait = infoURL, []string{echoURL}, 300*time.Millisecond
			t.Cleanup(func() { hostInfoURL, memberAddressEchoes, hostInfoAddressWait = oldURL, oldEchoes, oldWait })

			got, err := discoverMemberAddress(c.known)
			if err != nil || got != c.want {
				t.Fatalf("address %q, %v; want %q", got, err, c.want)
			}
			if *echoAsked != c.echoes {
				t.Errorf("the echo service was asked %d times, want %d", *echoAsked, c.echoes)
			}
			if (*infoAsked > 0) != c.asks {
				t.Errorf("hostinfo was asked %d times, asked wanted: %v", *infoAsked, c.asks)
			}
		})
	}
}
