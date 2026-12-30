package api

import (
	"bufio"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// fixLocalShortBodyLimits shortens the time limits for a request body for
// one test. The tests of this package do not run in parallel.
func fixLocalShortBodyLimits(t *testing.T, total, stall time.Duration) {
	t.Helper()
	oldTotal, oldStall := bodyTotal, bodyStall
	bodyTotal, bodyStall = total, stall
	t.Cleanup(func() { bodyTotal, bodyStall = oldTotal, oldStall })
}

func fixLocalShortWriteStall(t *testing.T, d time.Duration) {
	t.Helper()
	old := writeStall
	writeStall = d
	t.Cleanup(func() { writeStall = old })
}

func TestServerTimeLimits(t *testing.T) {
	s, _, _ := startNode(t, nil)
	if s.http.IdleTimeout != 60*time.Second {
		t.Errorf("IdleTimeout = %s, want 60s", s.http.IdleTimeout)
	}
	if s.http.WriteTimeout != 0 {
		t.Errorf("WriteTimeout = %s: a streamed answer would be cut", s.http.WriteTimeout)
	}
	if s.http.ReadHeaderTimeout != 10*time.Second {
		t.Errorf("ReadHeaderTimeout = %s, want 10s: headers that never end", s.http.ReadHeaderTimeout)
	}
	if writeStall != 30*time.Second {
		t.Errorf("writeStall = %s, want 30s", writeStall)
	}
	if bodyTotal != 30*time.Second || bodyStall != 10*time.Second {
		t.Errorf("body limits %s and %s, want 30s and 10s", bodyTotal, bodyStall)
	}
}

// The limit for the body is a read deadline of the connection. It must be
// gone when the body has been read: the answer streams for longer, and the
// server must still notice that the client left. The limit for a write
// starts again with every write: the pause between two tokens here is
// longer than it.
func TestBodyDeadlineDoesNotCutAStreamedAnswer(t *testing.T) {
	fixLocalShortBodyLimits(t, 300*time.Millisecond, 200*time.Millisecond)
	fixLocalShortWriteStall(t, 150*time.Millisecond)
	s, _, fake := startNode(t, nil)
	fake.TokenDelay = 250 * time.Millisecond
	req, _ := http.NewRequest("POST", "http://"+s.Addr()+"/v1/chat/completions",
		strings.NewReader(`{"model":"tiny","stream":true,"max_tokens":5000,"messages":[]}`))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	r := bufio.NewReader(resp.Body)
	start := time.Now()
	for time.Since(start) < 1500*time.Millisecond { // five times the limit for the body
		line, err := r.ReadString('\n')
		if err != nil {
			t.Fatalf("the stream ended after %s: %v", time.Since(start), err)
		}
		if strings.Contains(line, "stream_interrupted") || strings.Contains(line, "[DONE]") {
			t.Fatalf("the stream ended after %s: %q", time.Since(start), line)
		}
	}
	if fake.Active.Load() != 1 {
		t.Fatalf("active = %d: the generation was stopped", fake.Active.Load())
	}
	resp.Body.Close()
	deadline := time.Now().Add(3 * time.Second)
	for fake.Active.Load() != 0 {
		if time.Now().After(deadline) {
			t.Fatal("generation kept running after the client disconnected")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// A request that waits (the long poll for messages) is not cut either, and
// the connection is used again afterwards.
func TestBodyDeadlineDoesNotCutAWaitingRequest(t *testing.T) {
	fixLocalShortBodyLimits(t, 300*time.Millisecond, 200*time.Millisecond)
	s, n, _ := startNode(t, nil)
	hdr := map[string]string{"Authorization": "Bearer " + s.adminToken}
	// A request with a body first, on the connection the wait then uses.
	if resp, body := do(t, s, "POST", "/admin/pause", `{"paused":false}`, hdr); resp.StatusCode != 200 {
		t.Fatalf("pause: %d %s", resp.StatusCode, body)
	}
	rev := n.NotesWait(t.Context(), -1)
	type result struct {
		status int
		took   time.Duration
	}
	got := make(chan result, 1)
	go func() {
		start := time.Now()
		req, _ := http.NewRequest("GET", "http://"+s.Addr()+"/admin/notes/wait?rev="+strconv.FormatInt(rev, 10), nil)
		req.Header.Set("Authorization", "Bearer "+s.adminToken)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			got <- result{0, time.Since(start)}
			return
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		got <- result{resp.StatusCode, time.Since(start)}
	}()
	select {
	case r := <-got:
		t.Fatalf("the wait ended after %s with status %d; nothing had changed", r.took, r.status)
	case <-time.After(1500 * time.Millisecond):
	}
	// The node still answers other requests meanwhile.
	if resp, body := do(t, s, "POST", "/admin/pause", `{"paused":false}`, hdr); resp.StatusCode != 200 {
		t.Fatalf("pause after the wait began: %d %s", resp.StatusCode, body)
	}
}

// A body that stops arriving ends the request, on /v1 and on /admin, and
// the connection is closed.
func TestStalledBodyIsCut(t *testing.T) {
	fixLocalShortBodyLimits(t, 2*time.Second, 300*time.Millisecond)
	s, _, _ := startNode(t, nil)
	// The third is a body no handler reads: net/http reads it before the
	// answer is sent. The fourth is a complete JSON value in a body that
	// is announced longer.
	for _, head := range []string{
		"POST /v1/chat/completions HTTP/1.1\r\nContent-Type: application/json\r\nContent-Length: 1000\r\n\r\n{",
		"POST /admin/pause HTTP/1.1\r\nContent-Type: application/json\r\nContent-Length: 1000\r\n\r\n{",
		"GET /health HTTP/1.1\r\nContent-Length: 1000\r\n\r\n{",
		"POST /admin/pause HTTP/1.1\r\nContent-Type: application/json\r\nContent-Length: 1000\r\n\r\n{\"paused\":false}",
		"POST /v1/chat/completions HTTP/1.1\r\nContent-Type: text/plain\r\nContent-Length: 1000\r\n\r\n{",
	} {
		name := head[:strings.Index(head, "\r\n\r\n")]
		c, err := net.Dial("tcp", s.Addr())
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.WriteString(c, strings.Replace(head, "\r\n", "\r\nHost: "+s.Addr()+"\r\nAuthorization: Bearer "+s.adminToken+"\r\n", 1))
		_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
		all, err := io.ReadAll(c) // until the server closes the connection
		c.Close()
		if err != nil {
			t.Errorf("%q: the connection was still open after 5s: %v", name, err)
			continue
		}
		if !strings.HasPrefix(string(all), "HTTP/1.1 ") {
			t.Errorf("%q: answer %q", name, all)
		}
	}
}

// A body that arrives slowly, but never stalls, is cut at the limit for
// the whole body.
func TestSlowBodyIsCutAtTheTotal(t *testing.T) {
	fixLocalShortBodyLimits(t, 600*time.Millisecond, 400*time.Millisecond)
	s, _, _ := startNode(t, nil)
	c, err := net.Dial("tcp", s.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_, _ = io.WriteString(c, "POST /v1/chat/completions HTTP/1.1\r\nHost: "+s.Addr()+
		"\r\nContent-Type: application/json\r\nContent-Length: 1000\r\n\r\n{")
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(100 * time.Millisecond):
				if _, err := io.WriteString(c, " "); err != nil {
					return
				}
			}
		}
	}()
	start := time.Now()
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	buf := make([]byte, 1)
	if _, err := c.Read(buf); err != nil {
		t.Fatalf("no answer for a body that never ends: %v", err)
	}
	if d := time.Since(start); d < 500*time.Millisecond || d > 3*time.Second {
		t.Errorf("answered after %s, want about 600ms", d)
	}
}

// fixLocalAddr is a net.Addr with a chosen text.
type fixLocalAddr string

func (a fixLocalAddr) Network() string { return "tcp" }
func (a fixLocalAddr) String() string  { return string(a) }

// fixLocalConn is one end of a pipe that says it comes from addr.
type fixLocalConn struct {
	net.Conn
	addr fixLocalAddr
}

func (c fixLocalConn) RemoteAddr() net.Addr { return c.addr }

// fixLocalListener hands out connections with chosen remote addresses. A
// connection from another machine cannot be made in a test that stays on
// loopback, so the listener under test is given these instead.
type fixLocalListener struct{ in chan net.Conn }

func (l *fixLocalListener) Accept() (net.Conn, error) {
	c, ok := <-l.in
	if !ok {
		return nil, net.ErrClosed
	}
	return c, nil
}
func (l *fixLocalListener) Close() error   { return nil }
func (l *fixLocalListener) Addr() net.Addr { return fixLocalAddr("127.0.0.1:1") }

// dial gives the listener a connection from addr and returns the client's end.
func (l *fixLocalListener) dial(addr string) net.Conn {
	client, server := net.Pipe()
	l.in <- fixLocalConn{Conn: server, addr: fixLocalAddr(addr)}
	return client
}

// fixLocalClosed reports whether the other end of a pipe was closed.
func fixLocalClosed(c net.Conn) bool {
	_ = c.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	_, err := c.Read(make([]byte, 1))
	return err == io.EOF
}

func TestConnBudget(t *testing.T) {
	const lan = "192.168.1.5:8742"
	for _, c := range []struct {
		remote, here string
		local        bool
		key          string
	}{
		{"127.0.0.1:5000", "127.0.0.1:8742", true, ""},
		{"127.9.9.9:5000", lan, true, ""},
		{"[::1]:5000", "[::1]:8742", true, ""},
		{"[::ffff:127.0.0.1]:5000", lan, true, ""},
		{"192.168.1.20:5000", lan, false, "192.168.1.20"},
		{"[::ffff:192.168.1.20]:5000", lan, false, "192.168.1.20"},
		{"[fe80::1%en0]:5000", lan, false, "fe80::"},
		{"[2001:db8:1:2:3:4:5:6]:5000", lan, false, "2001:db8:1:2::"},
		{"[2001:db8:1:2:ffff::1]:5000", lan, false, "2001:db8:1:2::"},
		{"[2001:db8:1:3::1]:5000", lan, false, "2001:db8:1:3::"},
		// The API bound to a LAN address: this computer's own programs
		// connect from that address.
		{"192.168.1.5:5000", lan, true, ""},
		{"192.168.1.5:5000", "[::ffff:192.168.1.5]:8742", true, ""},
		{"[::ffff:192.168.1.5]:5000", lan, true, ""},
		{"[2001:db8::5]:5000", "[2001:db8::5]:8742", true, ""},
		{"[fe80::5%en0]:5000", "[fe80::5%en0]:8742", true, ""},
		// Another address of the same network is another machine.
		{"192.168.1.6:5000", lan, false, "192.168.1.6"},
		{"[2001:db8::6]:5000", "[2001:db8::5]:8742", false, "2001:db8::"},
		// An address that cannot be read is another machine.
		{"no address", lan, false, ""},
		{"host.example:80", lan, false, ""},
		{"no address", "no address", false, ""},
		{"192.168.1.5:5000", "no address", false, "192.168.1.5"},
	} {
		local, key := connBudget(fixLocalAddr(c.remote), fixLocalAddr(c.here))
		if local != c.local || key != c.key {
			t.Errorf("%s at %s: local %v key %q, want %v %q", c.remote, c.here, local, key, c.local, c.key)
		}
	}
	if local, key := connBudget(nil, nil); local || key != "" {
		t.Errorf("no addresses: local %v key %q", local, key)
	}
	if local, _ := connBudget(nil, fixLocalAddr(lan)); local {
		t.Error("no remote address counts as this computer")
	}
	if local, key := connBudget(fixLocalAddr("192.168.1.5:5000"), nil); local || key != "192.168.1.5" {
		t.Errorf("no local address: local %v key %q", local, key)
	}
}

// Connections from other machines, however many and from however many
// addresses, never take the places of programs on this computer; one
// address cannot take all the places of the other machines; and a place
// is free again when its connection closes.
func TestConnectionsFromOtherMachinesDoNotLockOutThisComputer(t *testing.T) {
	inner := &fixLocalListener{in: make(chan net.Conn)}
	l := &limitListener{Listener: inner, perAddr: map[string]int{}}
	accepted := make(chan net.Conn, 1024)
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			accepted <- c
		}
	}()
	defer close(inner.in)
	settle := func() { // every connection handed over so far was judged
		t.Helper()
		c := inner.dial("no address") // refused or accepted, after the earlier ones
		defer c.Close()
		time.Sleep(50 * time.Millisecond)
	}
	// 300 connections from one address: 32 are served.
	var clients []net.Conn
	for i := 0; i < 300; i++ {
		clients = append(clients, inner.dial("192.168.1.20:"+strconv.Itoa(1000+i)))
	}
	settle()
	l.mu.Lock()
	one := l.perAddr["192.168.1.20"]
	l.mu.Unlock()
	if one != maxConnsPerAddr {
		t.Fatalf("one address holds %d places, want %d", one, maxConnsPerAddr)
	}
	// Which of the address's connections is closed changed with the rule
	// for an address at its budget (take): before, the newcomer was
	// refused, and this line looked at clients[299]. Now the newcomer
	// takes the place of a connection of its own address that has shown
	// no credential, the oldest of them here, so the first one is closed
	// and the last one is served. The address holds 32 either way.
	if !fixLocalClosed(clients[0]) {
		t.Error("a connection over the budget of its address was not closed")
	}
	if fixLocalClosed(clients[299]) {
		t.Error("the newest connection of an address at its budget was closed, not an older one of that address without a credential")
	}
	// 300 more from 300 addresses: the places for other machines fill.
	for i := 0; i < 300; i++ {
		clients = append(clients, inner.dial("10.0."+strconv.Itoa(i/250)+"."+strconv.Itoa(1+i%250)+":2000"))
	}
	settle()
	l.mu.Lock()
	remote, local := l.remote, l.local
	l.mu.Unlock()
	if remote != maxRemoteConns || local != 0 {
		t.Fatalf("%d places of other machines and %d of this computer are taken, want %d and 0", remote, local, maxRemoteConns)
	}
	for len(accepted) > 0 {
		<-accepted
	}
	// A program on this computer is still served.
	mine := inner.dial("127.0.0.1:3000")
	defer mine.Close()
	select {
	case c := <-accepted:
		if c.RemoteAddr().String() != "127.0.0.1:3000" {
			t.Fatalf("accepted %s", c.RemoteAddr())
		}
		// Closing twice frees one place.
		c.Close()
		c.Close()
	case <-time.After(2 * time.Second):
		t.Fatal("a connection from this computer was not accepted while other machines hold every place of theirs")
	}
	l.mu.Lock()
	local = l.local
	l.mu.Unlock()
	if local != 0 {
		t.Errorf("%d places of this computer taken after the connection closed, want 0", local)
	}
	// This computer has its own bound too.
	for i := 0; i < maxLocalConns+5; i++ {
		clients = append(clients, inner.dial("127.0.0.1:"+strconv.Itoa(4000+i)))
	}
	settle()
	l.mu.Lock()
	local = l.local
	l.mu.Unlock()
	if local != maxLocalConns {
		t.Errorf("%d places of this computer taken, want %d", local, maxLocalConns)
	}
	for _, c := range clients {
		c.Close()
	}
}

// With the real listener: a place is free again when the server closes
// the connection, so many connections one after another are all served.
func TestPlacesAreFreedByTheServer(t *testing.T) {
	s, _, _ := startNode(t, nil)
	for i := 0; i < maxLocalConns+20; i++ {
		c, err := net.Dial("tcp", s.Addr())
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.WriteString(c, "GET /health HTTP/1.1\r\nHost: "+s.Addr()+"\r\nConnection: close\r\n\r\n")
		_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
		all, err := io.ReadAll(c)
		c.Close()
		if err != nil || !strings.HasPrefix(string(all), "HTTP/1.1 200") {
			t.Fatalf("connection %d: %q, %v", i+1, all, err)
		}
	}
}

// A client that asks for a stream and then stops reading is dropped, and
// the generation is stopped: an answer has no time limit as a whole, but
// each write of it has one.
func TestClientThatStopsReadingIsDropped(t *testing.T) {
	fixLocalShortWriteStall(t, 500*time.Millisecond)
	s, _, fake := startNode(t, nil)
	fake.TokenDelay = 0
	c, err := net.Dial("tcp", s.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	body := `{"model":"tiny","stream":true,"max_tokens":50000000,"messages":[]}`
	_, _ = io.WriteString(c, "POST /v1/chat/completions HTTP/1.1\r\nHost: "+s.Addr()+
		"\r\nContent-Type: application/json\r\nContent-Length: "+strconv.Itoa(len(body))+"\r\n\r\n"+body)
	deadline := time.Now().Add(5 * time.Second)
	for fake.Active.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the generation never started")
		}
		time.Sleep(5 * time.Millisecond)
	}
	// The client reads nothing. The buffers between the two fill, a write
	// waits, and its deadline ends the request.
	deadline = time.Now().Add(20 * time.Second)
	for fake.Active.Load() != 0 {
		if time.Now().After(deadline) {
			t.Fatal("the generation still runs 20s after the client stopped reading")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if fake.Cancelled.Load() != 1 {
		t.Errorf("cancelled = %d: the answer ended before the test could stop reading it", fake.Cancelled.Load())
	}
}

// The admin token is written at every start. A file left with a wider mode
// (copied, or restored from a backup) must not keep that mode.
func TestAdminTokenFileIsClosedToOthers(t *testing.T) {
	_, n, _ := startNode(t, nil)
	p := filepath.Join(n.Cfg.DataDir, adminTokenFile)
	if err := os.Chmod(p, 0o644); err != nil {
		t.Fatal(err)
	}
	s2, err := New(n)
	if err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(p)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode().Perm() != 0o600 {
		t.Errorf("admin.token has mode %o after a start, want 600", fi.Mode().Perm())
	}
	if tok, err := AdminToken(n.Cfg.DataDir); err != nil || tok != s2.adminToken {
		t.Errorf("the file does not hold the new token: %v", err)
	}
}
