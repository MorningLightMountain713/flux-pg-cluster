package main

import (
	"net"
	"testing"
	"time"
)

func TestProxyRejectsForeignAndMultiplePrimariesAndClearsSessions(t *testing.T) {
	for _, candidates := range []map[string]string{nil, {"a": "foreign"}, {"a": testSystemID, "b": testSystemID}, {"a": testSystemID, "b": "foreign"}} {
		if got := selectPinnedPrimary(testSystemID, candidates); got != "" {
			t.Fatalf("unsafe primary %s", got)
		}
	}
	if got := selectPinnedPrimary(testSystemID, map[string]string{"a": testSystemID}); got != "a" {
		t.Fatal(got)
	}
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	sessions := &proxySessions{connections: map[net.Conn]string{}}
	sessions.apply("a")
	if !sessions.add(server, "a") {
		t.Fatal("verified route rejected")
	}
	sessions.apply("")
	_ = client.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := client.Read(make([]byte, 1)); err == nil {
		t.Fatal("invalid route left established connection open")
	}
	if sessions.add(server, "a") {
		t.Fatal("stale acceptance raced route invalidation")
	}
}
