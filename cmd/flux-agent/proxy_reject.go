package main

import (
	"bufio"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"time"
)

const (
	pgSSLRequestCode    = 80877103
	pgGSSENCRequestCode = 80877104
	pgCancelRequestCode = 80877102
	pgMaxStartupLength  = 10000
)

// rejectWithoutPrimary answers a PostgreSQL client that reached this proxy while
// it knows no primary. It declines SSL and GSS encryption and answers the
// startup message with FATAL 57P03 (cannot_connect_now), which libpq treats as
// this host being unavailable, so a client given several hosts tries the next
// one. Closing the connection instead ends the client's whole attempt.
func rejectWithoutPrimary(conn net.Conn, reader *bufio.Reader) error {
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	for range 3 {
		var header [8]byte
		if _, err := io.ReadFull(reader, header[:]); err != nil {
			return err
		}
		length := binary.BigEndian.Uint32(header[:4])
		code := binary.BigEndian.Uint32(header[4:])
		if length < 8 || length > pgMaxStartupLength {
			return errors.New("not a PostgreSQL startup packet")
		}
		if _, err := reader.Discard(int(length) - 8); err != nil {
			return err
		}
		switch code {
		case pgSSLRequestCode, pgGSSENCRequestCode:
			if _, err := conn.Write([]byte{'N'}); err != nil {
				return err
			}
		case pgCancelRequestCode:
			return nil
		default:
			_, err := conn.Write(pgFatal("57P03", "no primary is reachable from this member; try another"))
			return err
		}
	}
	return errors.New("too many negotiation requests")
}

// pgFatal is a PostgreSQL ErrorResponse message with severity FATAL.
func pgFatal(code, message string) []byte {
	var body []byte
	for _, field := range []struct {
		tag   byte
		value string
	}{{'S', "FATAL"}, {'V', "FATAL"}, {'C', code}, {'M', message}} {
		body = append(body, field.tag)
		body = append(body, field.value...)
		body = append(body, 0)
	}
	body = append(body, 0)
	msg := []byte{'E', 0, 0, 0, 0}
	binary.BigEndian.PutUint32(msg[1:], uint32(len(body)+4))
	return append(msg, body...)
}
