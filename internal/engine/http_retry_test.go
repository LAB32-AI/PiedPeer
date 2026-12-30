package engine

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// What a staleServer does with one request.
const (
	staleAnswer  = iota // a whole answer; the connection is kept
	staleClose          // the connection is closed, no byte is sent
	stalePartial        // the first bytes of an answer, then the connection is closed
	staleHold           // nothing is sent until the test ends
)

// staleServer is an engine's HTTP server that does to a connection what
// llama-server does: it closes one that was kept, and the client learns
// of it only when it has sent its next request there. Measured on
// llama-server build 12359: a kept connection is closed after 5.0 s
// without a request ("Keep-Alive: timeout=5, max=100"), and after its
// 100th answer, which does not say "Connection: close".
//
// act says what is done with a request: onConn is its number on its
// connection and total its number among all requests, both from 1.
type staleServer struct {
	ln    net.Listener
	act   func(onConn, total int) int
	total atomic.Int64
	held  chan struct{} // closed when a request is being held
	once  sync.Once
	done  chan struct{}
}

func newStaleServer(t *testing.T, act func(onConn, total int) int) *staleServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &staleServer{ln: ln, act: act, held: make(chan struct{}), done: make(chan struct{})}
	t.Cleanup(func() { close(s.done); ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go s.serve(c)
		}
	}()
	return s
}

func (s *staleServer) serve(c net.Conn) {
	defer c.Close()
	br := bufio.NewReader(c)
	for onConn := 1; ; onConn++ {
		req, err := http.ReadRequest(br)
		if err != nil {
			return
		}
		_, _ = io.Copy(io.Discard, req.Body)
		total := int(s.total.Add(1))
		switch s.act(onConn, total) {
		case staleAnswer:
			body := fmt.Sprintf(`{"n":%d}`, total)
			fmt.Fprintf(c, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%s", len(body), body)
		case staleClose:
			return
		case stalePartial:
			fmt.Fprint(c, "HTTP/1.1 200 OK\r\nContent-Type: applic")
			return
		case staleHold:
			s.once.Do(func() { close(s.held) })
			<-s.done
			return
		}
	}
}

func (s *staleServer) engine() *HTTP {
	return &HTTP{BaseURL: "http://" + s.ln.Addr().String() + "/v1"}
}

// ask sends one request and reads its whole answer, so that the
// connection goes back to the kept ones.
func askEngine(ctx context.Context, h *HTTP) (string, error) {
	resp, err := h.Do(ctx, ChatCompletions, []byte(`{"messages":[]}`))
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	return string(b), err
}

// The finding of the 2-hour run (1 request of 1,166): the engine had
// closed a kept connection, the node sent the next request there and
// answered "engine is not ready: Post ...: EOF". Such a request is sent
// once more, on a new connection.
func TestHTTPKeptConnectionClosedByEngine(t *testing.T) {
	// Every connection gives one answer and is closed when its second
	// request arrives.
	s := newStaleServer(t, func(onConn, total int) int {
		if onConn == 1 {
			return staleAnswer
		}
		return staleClose
	})
	h := s.engine()
	ctx := context.Background()
	for i := 1; i <= 3; i++ {
		got, err := askEngine(ctx, h)
		if err != nil {
			t.Fatalf("request %d: %v", i, err)
		}
		// Request 1 is the server's 1st; request 2 is its 2nd (closed)
		// and 3rd; request 3 its 4th (closed) and 5th.
		if want := fmt.Sprintf(`{"n":%d}`, 2*i-1); got != want {
			t.Fatalf("request %d: answer %s, want %s", i, got, want)
		}
	}
}

// One more time only: a request whose second sending fails too is an
// error, and the engine saw it twice, not more.
func TestHTTPRetriesOnce(t *testing.T) {
	s := newStaleServer(t, func(onConn, total int) int {
		if total == 1 {
			return staleAnswer
		}
		return staleClose
	})
	h := s.engine()
	if _, err := askEngine(context.Background(), h); err != nil {
		t.Fatal(err)
	}
	_, err := askEngine(context.Background(), h)
	if !errors.Is(err, ErrNotReady) {
		t.Fatalf("err = %v, want ErrNotReady", err)
	}
	if got := s.total.Load(); got != 3 {
		t.Fatalf("the engine got %d requests, want 3 (one answered, one sent twice)", got)
	}
}

// A request on a new connection is not sent again: nothing says that the
// engine did not begin to work on it.
func TestHTTPNoRetryOnNewConnection(t *testing.T) {
	s := newStaleServer(t, func(onConn, total int) int { return staleClose })
	_, err := askEngine(context.Background(), s.engine())
	if !errors.Is(err, ErrNotReady) {
		t.Fatalf("err = %v, want ErrNotReady", err)
	}
	if got := s.total.Load(); got != 1 {
		t.Fatalf("the engine got %d requests, want 1", got)
	}
}

// Once a byte of the answer has arrived the engine has worked on the
// request: it is not sent again.
func TestHTTPNoRetryAfterFirstByte(t *testing.T) {
	s := newStaleServer(t, func(onConn, total int) int {
		if total == 1 {
			return staleAnswer
		}
		return stalePartial
	})
	h := s.engine()
	if _, err := askEngine(context.Background(), h); err != nil {
		t.Fatal(err)
	}
	_, err := askEngine(context.Background(), h)
	if !errors.Is(err, ErrNotReady) {
		t.Fatalf("err = %v, want ErrNotReady", err)
	}
	if got := s.total.Load(); got != 2 {
		t.Fatalf("the engine got %d requests, want 2: a request was sent again after bytes of its answer", got)
	}
}

// A request its caller gave up is not sent again.
func TestHTTPNoRetryWhenCancelled(t *testing.T) {
	s := newStaleServer(t, func(onConn, total int) int {
		if total == 1 {
			return staleAnswer
		}
		return staleHold
	})
	h := s.engine()
	if _, err := askEngine(context.Background(), h); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		<-s.held
		cancel()
	}()
	_, err := askEngine(ctx, h)
	if !errors.Is(err, ErrNotReady) || ctx.Err() == nil {
		t.Fatalf("err = %v, want ErrNotReady after the cancel", err)
	}
	time.Sleep(100 * time.Millisecond) // a request sent again would arrive now
	if got := s.total.Load(); got != 2 {
		t.Fatalf("the engine got %d requests, want 2: a cancelled request was sent again", got)
	}
}

// The kept connections are given up before llama-server closes them
// (5.0 s, measured), so that the case above is rare to begin with.
func TestHTTPIdleConnectionsAreGivenUpBeforeTheEngineDoes(t *testing.T) {
	tr, ok := (&HTTP{}).httpClient().Transport.(*http.Transport)
	if !ok {
		t.Fatal("not an http.Transport")
	}
	if tr.IdleConnTimeout <= 0 || tr.IdleConnTimeout >= 5*time.Second {
		t.Fatalf("IdleConnTimeout = %v, want above 0 and below llama-server's 5 s", tr.IdleConnTimeout)
	}
}
