package proxy

import (
	"bufio"
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"time"
)

const (
	// pgFirstMessageWait is how long PostgreSQL waits for a login by default.
	pgFirstMessageWait = time.Minute
	upstreamTLSWait    = 15 * time.Second
	// tlsHandshakeRecord is the first byte of a client that starts TLS without
	// asking (sslnegotiation=direct).
	tlsHandshakeRecord = 0x16
)

// clientStartsTLS reads up to the message that says how the client will talk
// and reports whether it starts TLS itself. The message is left in reader. A
// request for GSS encryption is declined, after which the client goes on.
func clientStartsTLS(client net.Conn, reader *bufio.Reader) (bool, error) {
	_ = client.SetReadDeadline(time.Now().Add(pgFirstMessageWait))
	defer client.SetReadDeadline(time.Time{})
	for {
		first, err := reader.Peek(1)
		if err != nil {
			return false, err
		}
		if first[0] == tlsHandshakeRecord {
			return true, nil
		}
		head, err := reader.Peek(8)
		if err != nil {
			return false, err
		}
		switch length, code := binary.BigEndian.Uint32(head), binary.BigEndian.Uint32(head[4:]); {
		case length < 8 || length > pgMaxStartupLength:
			return false, fmt.Errorf("not a PostgreSQL client: a first message of %d bytes", length)
		case code == pgSSLRequestCode:
			return true, nil
		case code == pgGSSENCRequestCode:
			_, _ = reader.Discard(8)
			if _, err := client.Write([]byte{'N'}); err != nil {
				return false, err
			}
		default:
			return false, nil
		}
	}
}

// startUpstreamTLS asks the PostgreSQL at the other end of conn for TLS and
// accepts only a certificate of one of the CAs in caFile. The name is not
// checked, as with sslmode=verify-ca: a member's address changes. There is no
// falling back to a connection without TLS. The proxy shows this member's
// certificate, by which the primary tells it from a login from elsewhere.
func startUpstreamTLS(conn net.Conn, caFile, certFile, keyFile string) (net.Conn, error) {
	return startTLSBy(conn, pgSSLRequestCode, caFile, certFile, keyFile)
}

// errNotOffered is the other end's answer that it does not do what was asked.
var errNotOffered = errors.New("the primary does not offer TLS")

// startTLSBy asks for TLS with the request code and goes on as startUpstreamTLS
// describes.
func startTLSBy(conn net.Conn, code uint32, caFile, certFile, keyFile string) (net.Conn, error) {
	pem, err := os.ReadFile(caFile)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("no certificate in %s", caFile)
	}
	_ = conn.SetDeadline(time.Now().Add(upstreamTLSWait))
	defer conn.SetDeadline(time.Time{})
	request := binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint32(nil, 8), code)
	if _, err := conn.Write(request); err != nil {
		return nil, err
	}
	answer := make([]byte, 1)
	if _, err := io.ReadFull(conn, answer); err != nil {
		return nil, err
	}
	if answer[0] != 'S' {
		return nil, errNotOffered
	}
	shown, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, err
	}
	secured := tls.Client(conn, &tls.Config{
		MinVersion:         tls.VersionTLS12,
		Certificates:       []tls.Certificate{shown},
		InsecureSkipVerify: true, // the chain is verified below, the name is not
		VerifyConnection: func(state tls.ConnectionState) error {
			intermediates := x509.NewCertPool()
			for _, c := range state.PeerCertificates[1:] {
				intermediates.AddCert(c)
			}
			_, err := state.PeerCertificates[0].Verify(x509.VerifyOptions{Roots: roots, Intermediates: intermediates})
			return err
		},
	})
	if err := secured.Handshake(); err != nil {
		return nil, err
	}
	return secured, nil
}

const scramPlus = "SCRAM-SHA-256-PLUS"

// relayAuthenticationOffer passes on what the server says up to its first
// authentication request, without SCRAM-SHA-256-PLUS. That one binds a login to
// the TLS connection it runs over; libpq refuses a server that offers it on a
// connection without TLS, which is what the client has.
func relayAuthenticationOffer(client io.Writer, upstream io.Reader) error {
	for {
		head := make([]byte, 5)
		if _, err := io.ReadFull(upstream, head); err != nil {
			return err
		}
		length := binary.BigEndian.Uint32(head[1:])
		if length < 4 || length > 1<<20 {
			return fmt.Errorf("a message of %d bytes from the primary before the login", length)
		}
		body := make([]byte, length-4)
		if _, err := io.ReadFull(upstream, body); err != nil {
			return err
		}
		authentication := head[0] == 'R'
		if authentication {
			body = withoutScramPlus(body)
			binary.BigEndian.PutUint32(head[1:], uint32(len(body)+4))
		}
		if _, err := client.Write(append(head, body...)); err != nil {
			return err
		}
		if authentication {
			return nil
		}
	}
}

// withoutScramPlus drops SCRAM-SHA-256-PLUS from an AuthenticationSASL body
// (Int32 10, then names, each ended by a zero byte, and one more at the end).
func withoutScramPlus(body []byte) []byte {
	const authenticationSASL = 10
	if len(body) < 4 || binary.BigEndian.Uint32(body) != authenticationSASL {
		return body
	}
	out := append([]byte(nil), body[:4]...)
	for _, name := range bytes.Split(bytes.TrimRight(body[4:], "\x00"), []byte{0}) {
		if string(name) != scramPlus {
			out = append(append(out, name...), 0)
		}
	}
	return append(out, 0)
}
