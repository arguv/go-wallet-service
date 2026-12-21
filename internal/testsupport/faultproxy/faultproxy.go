// Package faultproxy is a PostgreSQL-protocol-aware TCP proxy for COMMIT and
// connection fault injection (architecture §16.4). Test-only.
//
// The proxy forwards the startup packet verbatim, then parses frontend
// messages (type byte + int32 length). A rule matches simple-protocol 'Q'
// queries (pgx sends "commit" that way) and applies an Action:
//
//   - DropBeforeForward: close both sides; the COMMIT never reaches the
//     server, so the transaction is rolled back. The client sees an error
//     after having sent COMMIT ⇒ outcome unknown from its point of view.
//   - ForwardThenDrop: forward the COMMIT, swallow the server's answer until
//     ReadyForQuery, then close both sides ⇒ committed, client got no answer.
package faultproxy

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

// Action applied when a rule matches.
type Action int

// Actions.
const (
	DropBeforeForward Action = iota + 1
	ForwardThenDrop
)

type rule struct {
	match  func(sql string) bool
	action Action
	once   bool
	used   atomic.Bool
}

// Proxy listens on 127.0.0.1:0 and forwards to a PostgreSQL server.
type Proxy struct {
	ln     net.Listener
	target string
	mu     sync.Mutex
	rules  []*rule
	hits   atomic.Int64
	wg     sync.WaitGroup
}

// Start runs a proxy to target (host:port); it is closed on test cleanup.
func Start(t testing.TB, target string) *Proxy {
	t.Helper()
	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &Proxy{ln: ln, target: target}
	p.wg.Add(1)
	go p.accept()
	t.Cleanup(func() { _ = ln.Close(); p.wg.Wait() })
	return p
}

// Addr is the proxy's host:port.
func (p *Proxy) Addr() string { return p.ln.Addr().String() }

// Hits counts how many times a rule fired.
func (p *Proxy) Hits() int64 { return p.hits.Load() }

// OnQuery adds a rule; once=true fires only for the first match.
func (p *Proxy) OnQuery(match func(sql string) bool, action Action, once bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.rules = append(p.rules, &rule{match: match, action: action, once: once})
}

// IsCommit matches the simple-protocol COMMIT pgx sends.
func IsCommit(sql string) bool { return strings.EqualFold(strings.TrimSpace(sql), "commit") }

// Clear removes every rule.
func (p *Proxy) Clear() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.rules = nil
}

func (p *Proxy) find(sql string) Action {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, r := range p.rules {
		if r.once && r.used.Load() {
			continue
		}
		if r.match(sql) {
			if r.once {
				r.used.Store(true)
			}
			p.hits.Add(1)
			return r.action
		}
	}
	return 0
}

func (p *Proxy) accept() {
	defer p.wg.Done()
	for {
		c, err := p.ln.Accept()
		if err != nil {
			return
		}
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			p.serve(c)
		}()
	}
}

type session struct {
	client, server net.Conn
	swallow        atomic.Bool
	closeOnce      sync.Once
}

func (s *session) close() {
	s.closeOnce.Do(func() { _ = s.client.Close(); _ = s.server.Close() })
}

func (p *Proxy) serve(client net.Conn) {
	server, err := (&net.Dialer{}).DialContext(context.Background(), "tcp", p.target)
	if err != nil {
		_ = client.Close()
		return
	}
	s := &session{client: client, server: server}
	defer s.close()
	// startup: untyped messages (SSLRequest / GSSENCRequest are answered with one byte)
	for {
		msg, code, err := readUntyped(client)
		if err != nil {
			return
		}
		if _, err := server.Write(msg); err != nil {
			return
		}
		if code == 80877103 || code == 80877104 { // SSL / GSSENC request: one-byte answer
			b := make([]byte, 1)
			if _, err := io.ReadFull(server, b); err != nil {
				return
			}
			if _, err := client.Write(b); err != nil {
				return
			}
			continue
		}
		break
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.backendLoop()
	}()
	s.frontendLoop(p)
	s.close()
	<-done
}

func readUntyped(r io.Reader) ([]byte, uint32, error) {
	var hdr [8]byte
	if _, err := io.ReadFull(r, hdr[:4]); err != nil {
		return nil, 0, err
	}
	n := binary.BigEndian.Uint32(hdr[:4])
	if n < 8 || n > 1<<20 {
		return nil, 0, errors.New("faultproxy: bad startup length")
	}
	buf := make([]byte, n)
	copy(buf, hdr[:4])
	if _, err := io.ReadFull(r, buf[4:]); err != nil {
		return nil, 0, err
	}
	return buf, binary.BigEndian.Uint32(buf[4:8]), nil
}

func readTyped(r io.Reader) ([]byte, error) {
	var hdr [5]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(hdr[1:5])
	if n < 4 || n > 64<<20 {
		return nil, errors.New("faultproxy: bad message length")
	}
	buf := make([]byte, 1+n)
	copy(buf, hdr[:])
	if _, err := io.ReadFull(r, buf[5:]); err != nil {
		return nil, err
	}
	return buf, nil
}

func (s *session) frontendLoop(p *Proxy) {
	for {
		msg, err := readTyped(s.client)
		if err != nil {
			return
		}
		if msg[0] == 'Q' {
			sql := strings.TrimRight(string(msg[5:]), "\x00")
			switch p.find(sql) {
			case DropBeforeForward:
				return
			case ForwardThenDrop:
				s.swallow.Store(true)
			}
		}
		if _, err := s.server.Write(msg); err != nil {
			return
		}
	}
}

func (s *session) backendLoop() {
	for {
		msg, err := readTyped(s.server)
		if err != nil {
			s.close()
			return
		}
		if s.swallow.Load() {
			if msg[0] == 'Z' { // ReadyForQuery: the COMMIT was processed; drop the client unanswered
				s.close()
				return
			}
			continue
		}
		if _, err := s.client.Write(msg); err != nil {
			s.close()
			return
		}
	}
}
