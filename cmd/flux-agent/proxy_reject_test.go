package main

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"io"
	"net"
	"testing"
)

func pgPacket(code uint32, payload []byte) []byte {
	b := make([]byte, 8, 8+len(payload))
	binary.BigEndian.PutUint32(b[:4], uint32(8+len(payload)))
	binary.BigEndian.PutUint32(b[4:], code)
	return append(b, payload...)
}

// A libpq client with sslmode=prefer sends an SSLRequest, then its startup
// message; the proxy must decline SSL and answer FATAL 57P03 so libpq tries
// its next host.
func TestRejectWithoutPrimarySpeaksPostgres(t *testing.T) {
	server, client := net.Pipe()
	defer client.Close()
	done := make(chan error, 1)
	go func() {
		defer server.Close()
		done <- rejectWithoutPrimary(server, bufio.NewReader(server))
	}()

	if _, err := client.Write(pgPacket(pgSSLRequestCode, nil)); err != nil {
		t.Fatal(err)
	}
	answer := make([]byte, 1)
	if _, err := io.ReadFull(client, answer); err != nil || answer[0] != 'N' {
		t.Fatalf("SSLRequest answered %q, %v; want N", answer, err)
	}
	startup := pgPacket(196608, []byte("user\x00postgres\x00database\x00postgres\x00\x00"))
	if _, err := client.Write(startup); err != nil {
		t.Fatal(err)
	}
	reply, err := io.ReadAll(client)
	if err != nil {
		t.Fatal(err)
	}
	if len(reply) < 5 || reply[0] != 'E' || int(binary.BigEndian.Uint32(reply[1:5])) != len(reply)-1 {
		t.Fatalf("not an ErrorResponse: %q", reply)
	}
	if !bytes.Contains(reply, []byte("SFATAL\x00")) || !bytes.Contains(reply, []byte("C57P03\x00")) {
		t.Fatalf("want FATAL 57P03, got %q", reply)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestRejectWithoutPrimaryRefusesNonPostgres(t *testing.T) {
	server, client := net.Pipe()
	defer client.Close()
	done := make(chan error, 1)
	go func() {
		defer server.Close()
		done <- rejectWithoutPrimary(server, bufio.NewReader(server))
	}()
	go func() { _, _ = client.Write([]byte{0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0}) }()
	if err := <-done; err == nil {
		t.Fatal("a packet longer than any startup message must be refused")
	}
}
