package proxy

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/patroni"
)

func node(role string, timeline int, id string) *patroni.NodeInfo {
	return &patroni.NodeInfo{Role: role, State: "running", Timeline: timeline, DatabaseSystemIdentifier: id}
}

func TestTheProxyRoutesOnTheLatestAnswers(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	at := func(ago time.Duration, leads bool, info *patroni.NodeInfo) answer {
		return answer{at: now.Add(-ago), info: info, leads: leads}
	}
	stopped := node("primary", 7, "db")
	stopped.State = "stopped"
	for _, c := range []struct {
		name    string
		answers map[string]answer
		want    string
	}{
		{"one primary", map[string]answer{"a": at(0, true, node("primary", 7, "db")), "b": at(0, false, node("replica", 7, "db"))}, "a"},
		{"quiet for a while", map[string]answer{"a": at(9*time.Second, true, node("primary", 7, "db")), "b": at(0, false, node("replica", 7, "db"))}, "a"},
		{"quiet for too long", map[string]answer{"a": at(11*time.Second, true, node("primary", 7, "db")), "b": at(0, false, node("replica", 7, "db")),
			"c": at(0, false, node("replica", 7, "db"))}, ""},
		{"no majority", map[string]answer{"a": at(0, true, node("primary", 7, "db"))}, ""},
		{"a former member is no majority", map[string]answer{"a": at(0, true, node("primary", 7, "db")), "x": at(0, false, node("replica", 7, "db"))}, ""},
		{"the newer of two", map[string]answer{"a": at(0, true, node("primary", 7, "db")), "b": at(0, true, node("primary", 8, "db"))}, "b"},
		{"two on one timeline", map[string]answer{"a": at(0, true, node("primary", 8, "db")), "b": at(0, true, node("primary", 8, "db"))}, ""},
		{"two on one timeline, one older", map[string]answer{"a": at(0, true, node("primary", 8, "db")), "b": at(0, true, node("primary", 8, "db")),
			"c": at(0, true, node("primary", 7, "db"))}, ""},
		{"another database leads too", map[string]answer{"a": at(0, true, node("primary", 7, "db")), "b": at(0, true, node("primary", 9, "other"))}, ""},
		{"runs as primary without the leader key", map[string]answer{"a": at(0, false, node("primary", 7, "db")), "b": at(0, false, node("replica", 7, "db"))}, ""},
		{"not running", map[string]answer{"a": at(0, true, stopped), "b": at(0, false, node("replica", 7, "db"))}, ""},
	} {
		v := proxyView{id: "db", members: []string{"a", "b", "c"}, answers: c.answers, limit: silence}
		if got := v.primary(now); got != c.want {
			t.Errorf("%s: %q, want %q", c.name, got, c.want)
		}
	}
	v := proxyView{members: []string{"a"}, answers: map[string]answer{"a": at(0, true, node("primary", 7, ""))}, limit: silence}
	if got := v.primary(now); got != "" {
		t.Errorf("routes to %q without a pinned database", got)
	}
}

func watching() *proxyWatch {
	var target atomic.Value
	target.Store("")
	return newProxyWatch(&config.Config{ProxyPrimaryLookupInterval: 3}, &target, &proxySessions{connections: map[net.Conn]string{}})
}

func TestWhatAnAnswerChanges(t *testing.T) {
	now := time.Now()
	leads := answer{at: now, info: node("primary", 7, "db"), leads: true}
	ask := func(w *proxyWatch, r memberAnswer) { w.asking[r.ip]++; w.take(r) }

	w := watching()
	ask(w, memberAnswer{"a", leads, nil})
	ask(w, memberAnswer{"a", answer{at: now.Add(time.Second)}, context.DeadlineExceeded})
	if !w.view.answers["a"].leads {
		t.Error("one request without an answer lost the primary")
	}
	ask(w, memberAnswer{"a", answer{at: now.Add(-time.Second), info: node("replica", 7, "db")}, nil})
	if !w.view.answers["a"].leads {
		t.Error("an overtaken answer replaced a newer one")
	}
	ask(w, memberAnswer{"a", answer{at: now.Add(-time.Second)}, syscall.ECONNREFUSED})
	if !w.view.answers["a"].leads {
		t.Error("an overtaken refusal replaced a newer answer")
	}
	ask(w, memberAnswer{"a", answer{at: now.Add(2 * time.Second), info: node("replica", 7, "db")}, nil})
	if w.view.answers["a"].leads {
		t.Error("a member that said it no longer leads is still routed to")
	}
	ask(w, memberAnswer{"a", leads, nil})
	w.view.answers["a"] = leads
	ask(w, memberAnswer{"a", answer{at: now.Add(3 * time.Second)}, &net.OpError{Op: "dial", Err: syscall.ECONNREFUSED}})
	if _, ok := w.view.answers["a"]; ok {
		t.Error("a member that refuses connections still counts")
	}
	if w.asking["a"] != 0 {
		t.Errorf("%d requests counted as under way", w.asking["a"])
	}
}

func TestASlowMemberStillAnswers(t *testing.T) {
	var status atomic.Int32
	status.Store(http.StatusOK)
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/primary" {
			t.Errorf("asked %s", r.URL.Path)
		}
		time.Sleep(2500 * time.Millisecond) // longer than 700 ms links take for TCP, TLS and a request
		w.WriteHeader(int(status.Load()))
		_, _ = w.Write([]byte(`{"state": "running", "role": "primary", "timeline": 7, "database_system_identifier": "db"}`))
	}))
	defer srv.Close()
	host, port, _ := net.SplitHostPort(strings.TrimPrefix(srv.URL, "https://"))
	n, _ := strconv.Atoi(port)
	cfg := &config.Config{TLSEnabled: true, HostPatroniAPIPort: n}
	before := time.Now()
	a, err := askMember(context.Background(), cfg, host)
	if err != nil || !a.leads || a.info.Timeline != 7 || a.info.DatabaseSystemIdentifier != "db" {
		t.Fatalf("%+v, %v", a, err)
	}
	if a.at.After(before.Add(time.Second)) {
		t.Error("the answer counts from its arrival, not from the question")
	}
	status.Store(http.StatusServiceUnavailable)
	if a, err = askMember(context.Background(), cfg, host); err != nil || a.leads || a.info.Role != "primary" {
		t.Fatalf("503: %+v, %v", a, err)
	}
	srv.Close()
	if _, err = askMember(context.Background(), cfg, host); !errors.Is(err, syscall.ECONNREFUSED) {
		t.Fatalf("a closed port: %v, want connection refused", err)
	}
}

func TestReplacedByNeedsANewerPrimaryOfTheSameDatabase(t *testing.T) {
	stopping := node("primary", 7, "db")
	stopping.State = "stopping"
	old, next := node("primary", 7, "db"), node("primary", 8, "db")
	for _, c := range []struct {
		name      string
		me, other *patroni.NodeInfo
		holds     bool // the other member holds the leader key
		want      string
	}{
		{"replaced", old, next, true, "b"},
		{"this is the newer primary", next, old, true, ""},
		{"the same timeline", old, old, true, ""},
		{"the other has no leader key", old, next, false, ""},
		{"another database", old, node("primary", 8, "other"), true, ""},
		{"a replica here", node("replica", 7, "db"), next, true, ""},
		{"stopped here", stopping, next, true, ""},
		{"timeline unknown here", node("primary", 0, "db"), next, true, ""},
		{"no identity here", node("primary", 7, ""), node("primary", 8, ""), true, ""},
		{"this member does not answer", nil, next, true, ""},
	} {
		answers := map[string]answer{"b": {info: c.other, leads: c.holds}}
		if c.me != nil {
			answers["a"] = answer{info: c.me, leads: true}
		}
		if got := replacedBy("a", answers); got != c.want {
			t.Errorf("%s: %q, want %q", c.name, got, c.want)
		}
	}
}
