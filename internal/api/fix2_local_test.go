package api

import (
	"bufio"
	"github.com/LAB32-AI/PiedPeer/internal/config"
	"io"
	"net"
	"net/http"
	"runtime"
	"strconv"
	"testing"
	"time"
)

// fix2LocalGet sends one GET on c and reads the whole answer. token may be
// empty.
func fix2LocalGet(c net.Conn, br *bufio.Reader, s *Server, path, token string) (int, error) {
	auth := ""
	if token != "" {
		auth = "Authorization: Bearer " + token + "\r\n"
	}
	if _, err := io.WriteString(c, "GET "+path+" HTTP/1.1\r\nHost: "+s.Addr()+"\r\n"+auth+"\r\n"); err != nil {
		return 0, err
	}
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	resp, err := http.ReadResponse(br, nil)
	if err != nil {
		return 0, err
	}
	_, err = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode, err
}

// fix2LocalOpen reports whether the server still holds the connection: a
// read ends with a timeout, not with the end of the connection.
func fix2LocalOpen(c net.Conn, br *bufio.Reader) bool {
	_ = c.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
	_, err := br.Peek(1)
	ne, ok := err.(net.Error)
	return ok && ne.Timeout()
}

// fix2LocalKnown counts the connections that have shown a credential.
func fix2LocalKnown(l *limitListener) (n int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for c := range l.conns {
		if c.known {
			n++
		}
	}
	return n
}

// R2-LOCAL-1, the other side: connections that have shown the admin token
// keep their places, whether they wait in the long poll or are idle,
// however many connections without a credential arrive. With every place
// held by such connections a new one is refused, as before.
func TestKnownConnectionsAreNotClosedForNewOnes(t *testing.T) {
	s, _, _ := startNode(t, nil)
	rev := strconv.FormatInt(s.N.NotesWait(t.Context(), -1), 10)
	type held struct {
		c  net.Conn
		br *bufio.Reader
	}
	var polls, idle []held
	for i := 0; i < maxLocalConns; i++ {
		c, err := net.Dial("tcp", s.Addr())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		h := held{c, bufio.NewReader(c)}
		if i%2 == 0 { // the page's long poll: answered after 25 s
			_, _ = io.WriteString(c, "GET /admin/notes/wait?rev="+rev+" HTTP/1.1\r\nHost: "+s.Addr()+"\r\nAuthorization: Bearer "+s.adminToken+"\r\n\r\n")
			polls = append(polls, h)
			continue
		}
		if code, err := fix2LocalGet(c, h.br, s, "/admin/status", s.adminToken); err != nil || code != 200 {
			t.Fatalf("connection %d: %d %v", i+1, code, err)
		}
		idle = append(idle, h)
	}
	// Every request above has reached the server.
	for start := time.Now(); fix2LocalKnown(s.limit) < maxLocalConns; time.Sleep(20 * time.Millisecond) {
		if time.Since(start) > 10*time.Second {
			t.Fatalf("%d connections have shown the token, want %d", fix2LocalKnown(s.limit), maxLocalConns)
		}
	}
	for i := 0; i < 40; i++ {
		c, err := net.Dial("tcp", s.Addr())
		if err != nil {
			t.Fatal(err)
		}
		if code, err := fix2LocalGet(c, bufio.NewReader(c), s, "/health", ""); err == nil {
			t.Fatalf("newcomer %d without a credential was served (%d) while every place is held with the admin token", i+1, code)
		}
		c.Close()
	}
	for i, h := range polls {
		if !fix2LocalOpen(h.c, h.br) {
			t.Fatalf("long poll %d with the admin token was closed for a connection without a credential", i+1)
		}
	}
	for i, h := range idle {
		if code, err := fix2LocalGet(h.c, h.br, s, "/health", ""); err != nil || code != 200 {
			t.Fatalf("idle connection %d that had shown the admin token was closed: %d %v", i+1, code, err)
		}
	}
}

// A connection that has not shown a credential is closed after the short
// idle time; one that has shown the admin token keeps the long one.
func TestIdleTimeWithoutACredentialIsShorter(t *testing.T) {
	if unknownIdle != 10*time.Second {
		t.Errorf("unknownIdle = %s, want 10s", unknownIdle)
	}
	old := unknownIdle
	unknownIdle = 300 * time.Millisecond
	t.Cleanup(func() { unknownIdle = old })
	s, _, _ := startNode(t, nil)
	dial := func(path, token string) (net.Conn, *bufio.Reader) {
		c, err := net.Dial("tcp", s.Addr())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		br := bufio.NewReader(c)
		if code, err := fix2LocalGet(c, br, s, path, token); err != nil || code != 200 {
			t.Fatalf("%s: %d %v", path, code, err)
		}
		return c, br
	}
	unknown, ubr := dial("/health", "")
	wrong, wbr := dial("/health", "not-the-token")
	known, kbr := dial("/admin/status", s.adminToken)
	time.Sleep(1500 * time.Millisecond)
	if fix2LocalOpen(unknown, ubr) {
		t.Error("an idle connection without a credential is still open after 5 times the short idle time")
	}
	if fix2LocalOpen(wrong, wbr) {
		t.Error("an idle connection that sent a wrong token is still open after 5 times the short idle time")
	}
	if code, err := fix2LocalGet(known, kbr, s, "/health", ""); err != nil || code != 200 {
		t.Errorf("an idle connection that had shown the admin token was closed early: %d %v", code, err)
	}
}

// While there is room nothing is closed for a new connection: a browser
// that loads the control page opens connections before it sends a token.
func TestNoConnectionIsClosedWhileThereIsRoom(t *testing.T) {
	s, _, _ := startNode(t, nil)
	first := rev2LocalHold(t, s, 6)
	rev2LocalHold(t, s, maxLocalConns-6)
	for i, c := range first {
		if code, err := fix2LocalGet(c, bufio.NewReader(c), s, "/ui/", ""); err != nil || code != 200 {
			t.Fatalf("connection %d was closed while places were free: %d %v", i+1, code, err)
		}
	}
}

// The rule for the connection that loses its place, with connections
// from other machines: never one that has shown a credential; an idle
// one before one with a request in progress, and that before a new one;
// an address that holds many places loses one of its own before another
// address does; then the oldest.
func TestWhichConnectionGivesItsPlace(t *testing.T) {
	inner := &fixLocalListener{in: make(chan net.Conn)}
	l := &limitListener{Listener: inner, perAddr: map[string]int{}}
	defer close(inner.in)
	accept := func(addr string) (client net.Conn, c *limitConn) {
		t.Helper()
		got := make(chan net.Conn, 1)
		go func() {
			c, _ := l.Accept()
			got <- c
		}()
		client = inner.dial(addr)
		t.Cleanup(func() { client.Close() })
		return client, (<-got).(*limitConn)
	}
	// One address with 10 connections, then one connection each from
	// other addresses until every place is taken.
	var many []net.Conn
	var manyConns []*limitConn
	for i := 0; i < 10; i++ {
		cl, c := accept("192.168.1.20:" + strconv.Itoa(1000+i))
		many, manyConns = append(many, cl), append(manyConns, c)
	}
	var single []net.Conn
	for i := 0; i < maxRemoteConns-10; i++ {
		cl, _ := accept("10.0.0." + strconv.Itoa(1+i) + ":2000")
		single = append(single, cl)
	}
	// None of them is new any more.
	l.mu.Lock()
	for c := range l.conns {
		c.since = c.since.Add(-2 * freshTime)
	}
	l.mu.Unlock()
	manyConns[0].begin()    // a request without a credential in progress
	manyConns[1].setKnown() // has shown a credential
	// A new address: of the address with the most places, the oldest
	// connection that neither serves a request nor is known gives its place.
	fresh, freshConn := accept("10.9.9.1:3000")
	if !fixLocalClosed(many[2]) {
		t.Error("the oldest connection without a credential of the address with the most places was not closed")
	}
	for _, i := range []int{0, 1, 3} {
		if fixLocalClosed(many[i]) {
			t.Errorf("connection %d of the address was closed", i)
		}
	}
	if fixLocalClosed(single[0]) {
		t.Error("a connection of an address with one place was closed while another address held 9")
	}
	l.mu.Lock()
	remote, addr := l.remote, l.perAddr["192.168.1.20"]
	l.mu.Unlock()
	if remote != maxRemoteConns || addr != 9 {
		t.Errorf("%d places taken, %d by the address; want %d and 9", remote, addr, maxRemoteConns)
	}
	// Every connection but three has shown a credential: one with a
	// request in progress, one that is new, and one idle. The idle one
	// goes first, then the one with the request, the new one last.
	l.mu.Lock()
	for c := range l.conns {
		c.known = c != manyConns[0] && c != manyConns[3] && c != freshConn
	}
	freshConn.since = time.Now().Add(time.Minute) // stays new while the test looks at the others
	l.mu.Unlock()
	for i, want := range []net.Conn{many[3], many[0], fresh} {
		for _, c := range []net.Conn{many[3], many[0], fresh}[i:] {
			if fixLocalClosed(c) {
				t.Fatalf("step %d: a connection was closed before its turn", i+1)
			}
		}
		_, c := accept("10.9.8." + strconv.Itoa(1+i) + ":3000")
		c.setKnown()
		if !fixLocalClosed(want) {
			t.Fatalf("step %d: the wrong connection gave its place", i+1)
		}
	}
	// With every place held by a connection that has shown a credential,
	// a new one is refused.
	go func() { // the listener closes it and waits for the next
		if c, err := l.Accept(); err == nil {
			c.Close()
		}
	}()
	late := inner.dial("10.9.9.2:3000")
	defer late.Close()
	if !fixLocalClosed(late) {
		t.Error("a new connection was not closed while every place is held by connections that have shown a credential")
	}
}

// One address is not one user (a NAT, a reverse proxy). 32 connections of
// an address that have shown no credential do not keep the next user of
// that address out: the new connection takes the place of one of them. A
// connection that has shown a credential is never closed for it, and no
// other address loses a place.
func TestAddressAtItsBudgetDoesNotLockOutItsOtherUsers(t *testing.T) {
	inner := &fixLocalListener{in: make(chan net.Conn)}
	l := &limitListener{Listener: inner, perAddr: map[string]int{}}
	defer close(inner.in)
	// accept hands one connection to the listener and returns it as the
	// listener sees it, or nil when the listener closed it.
	accept := func(addr string) (client net.Conn, c *limitConn) {
		t.Helper()
		got := make(chan net.Conn, 1)
		go func() {
			c, _ := l.Accept()
			got <- c
		}()
		client = inner.dial(addr)
		t.Cleanup(func() { client.Close() })
		select {
		case c := <-got:
			lc, _ := c.(*limitConn)
			return client, lc
		case <-time.After(300 * time.Millisecond):
			// Refused: the listener waits for the next one. It is given
			// one from this computer, which always has a place here.
			spare := inner.dial("127.0.0.1:9")
			t.Cleanup(func() { spare.Close() })
			(<-got).Close()
			return client, nil
		}
	}
	const nat = "192.168.1.20"
	other, otherConn := accept("10.0.0.1:2000")
	var idle []net.Conn
	var idleConns []*limitConn
	for i := 0; i < maxConnsPerAddr; i++ {
		cl, c := accept(nat + ":" + strconv.Itoa(1000+i))
		if c == nil {
			t.Fatalf("connection %d of the address was refused", i+1)
		}
		idle, idleConns = append(idle, cl), append(idleConns, c)
	}
	// None of them is new any more, and one has a request without a
	// credential in progress.
	l.mu.Lock()
	for c := range l.conns {
		c.since = c.since.Add(-2 * freshTime)
	}
	l.mu.Unlock()
	idleConns[0].begin()
	// Another user behind the same address.
	user, userConn := accept(nat + ":5000")
	if userConn == nil {
		t.Fatal("a new connection of an address whose 32 connections have shown no credential was refused")
	}
	if !fixLocalClosed(idle[1]) {
		t.Error("the oldest idle connection of the address did not give its place")
	}
	if fixLocalClosed(idle[0]) {
		t.Error("the connection with a request in progress was closed before the idle ones")
	}
	userConn.setKnown() // its request carried the API key
	// The address goes on opening connections without a credential: they
	// take each other's places, never the user's, never another address's.
	for i := 0; i < 3*maxConnsPerAddr; i++ {
		if _, c := accept(nat + ":" + strconv.Itoa(6000+i)); c == nil {
			t.Fatalf("connection %d after the user's was refused", i+1)
		}
		l.mu.Lock()
		_, userIn := l.conns[userConn]
		_, otherIn := l.conns[otherConn]
		held, remote := l.perAddr[nat], l.remote
		l.mu.Unlock()
		if !userIn {
			t.Fatalf("the connection that showed a credential lost its place to connection %d of its address", i+1)
		}
		if !otherIn {
			t.Fatalf("a connection of another address lost its place to connection %d", i+1)
		}
		if held != maxConnsPerAddr || remote != maxConnsPerAddr+1 {
			t.Fatalf("after connection %d the address holds %d places and other machines %d in all, want %d and %d", i+1, held, remote, maxConnsPerAddr, maxConnsPerAddr+1)
		}
	}
	if fixLocalClosed(user) {
		t.Error("the connection that showed a credential was closed")
	}
	if fixLocalClosed(other) {
		t.Error("the connection of another address was closed")
	}
	// When all 32 have shown a credential, the next one is closed at once.
	l.mu.Lock()
	for c := range l.conns {
		c.known = true
	}
	l.mu.Unlock()
	late, lateConn := accept(nat + ":7000")
	if lateConn != nil || !fixLocalClosed(late) {
		t.Error("a new connection was served while 32 connections of its address have shown a credential")
	}
	l.mu.Lock()
	held := l.perAddr[nat]
	l.mu.Unlock()
	if held != maxConnsPerAddr {
		t.Errorf("the address holds %d places, want %d", held, maxConnsPerAddr)
	}
}

// fix2LocalOwnerIsServed asks for the node's status with the admin token
// on a new connection, and for the control page.
func fix2LocalOwnerIsServed(t *testing.T, s *Server, what string) {
	t.Helper()
	cl := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	for _, path := range []string{"/admin/status", "/ui/"} {
		req, _ := http.NewRequest("GET", "http://"+s.Addr()+path, nil)
		req.Header.Set("Authorization", "Bearer "+s.adminToken)
		resp, err := cl.Do(req)
		if err != nil {
			t.Fatalf("the owner, with the admin token, is not served %s while %s: %v", path, what, err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != 200 {
			t.Fatalf("%s while %s: status %d", path, what, resp.StatusCode)
		}
	}
}

// fix2LocalSend opens n connections and writes text on each. Nothing is
// read from them.
func fix2LocalSend(t *testing.T, s *Server, n int, text string) []net.Conn {
	t.Helper()
	var out []net.Conn
	for i := 0; i < n; i++ {
		c, err := net.Dial("tcp", s.Addr())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		if _, err := io.WriteString(c, text); err != nil {
			t.Fatalf("connection %d: %v", i+1, err)
		}
		out = append(out, c)
	}
	return out
}

// fix2LocalBusy waits until n connections without a credential have a
// request in progress.
func fix2LocalBusy(t *testing.T, l *limitListener, n int) {
	t.Helper()
	count := func() (busy int) {
		l.mu.Lock()
		defer l.mu.Unlock()
		for c := range l.conns {
			if c.busy && !c.known {
				busy++
			}
		}
		return busy
	}
	for start := time.Now(); count() < n; time.Sleep(20 * time.Millisecond) {
		if time.Since(start) > 10*time.Second {
			t.Fatalf("%d requests without a credential in progress, want %d", count(), n)
		}
	}
}

// R2-LOCAL-1, one step further: a request that has not carried a
// credential does not protect its connection. Headers that announce a
// body that never comes, on every place of this computer, do not close
// out the owner.
func TestRequestsWithoutACredentialDoNotHoldEveryPlace(t *testing.T) {
	s, _, _ := startNode(t, nil)
	fix2LocalSend(t, s, maxLocalConns, "POST /v1/chat/completions HTTP/1.1\r\nHost: "+s.Addr()+
		"\r\nContent-Type: application/json\r\nContent-Length: 1000\r\n\r\n{")
	fix2LocalBusy(t, s.limit, maxLocalConns)
	time.Sleep(freshTime + 200*time.Millisecond)
	fix2LocalOwnerIsServed(t, s, "every place is held by a request whose body does not come")
}

// The same with programs that ask for /health and never read the answer.
func TestClientsThatDoNotReadDoNotHoldEveryPlace(t *testing.T) {
	s, _, _ := startNode(t, nil)
	fix2LocalSend(t, s, maxLocalConns, "GET /health HTTP/1.1\r\nHost: "+s.Addr()+"\r\n\r\n")
	time.Sleep(freshTime + 200*time.Millisecond)
	fix2LocalOwnerIsServed(t, s, "every place is held by a client that does not read its answer")
}

// With no API key, /v1 is open to the programs of this computer. Their
// requests carry no credential, so when they hold every place the oldest
// is cut for a new connection: the owner's CLI and page get in.
func TestOpenInferenceRequestsDoNotCloseOutTheOwner(t *testing.T) {
	s, _, fake := startNode(t, nil)
	fake.TokenDelay = 2 * time.Second // a request stays in the engine, the others wait or are answered
	body := `{"model":"tiny","stream":true,"max_tokens":50,"messages":[{"role":"user","content":"hi"}]}`
	conns := fix2LocalSend(t, s, maxLocalConns, "POST /v1/chat/completions HTTP/1.1\r\nHost: "+s.Addr()+
		"\r\nContent-Type: application/json\r\nContent-Length: "+strconv.Itoa(len(body))+"\r\n\r\n"+body)
	fix2LocalBusy(t, s.limit, 1)
	time.Sleep(freshTime + 200*time.Millisecond)
	fix2LocalOwnerIsServed(t, s, "every place is held by a request to /v1 without a credential")
	// Two places were needed twice (keep-alive is off): at most four of
	// the requests were cut for them.
	cut := 0
	for _, c := range conns {
		_ = c.SetReadDeadline(time.Now().Add(20 * time.Millisecond))
		if _, err := io.Copy(io.Discard, c); err == nil { // read to the end: closed by the server
			cut++
		}
	}
	if cut > 4 {
		t.Errorf("%d connections were closed for 4 new ones", cut)
	}
}

// A body that does not follow a request that guard refuses keeps the
// connection for refusedBody only: then the refusal is sent and the
// connection is closed. (net/http waits for the body before it answers.)
func TestRefusedRequestWithoutItsBodyIsClosedSoon(t *testing.T) {
	if refusedBody != time.Second {
		t.Errorf("refusedBody = %s, want 1s", refusedBody)
	}
	s, _, _ := startNode(t, nil)
	c := fix2LocalSend(t, s, 1, "POST /admin/pause HTTP/1.1\r\nHost: "+s.Addr()+
		"\r\nContent-Type: application/json\r\nContent-Length: 1000\r\n\r\n{")[0]
	start := time.Now()
	_ = c.SetReadDeadline(start.Add(5 * time.Second))
	br := bufio.NewReader(c)
	resp, err := http.ReadResponse(br, nil)
	if err != nil || resp.StatusCode != 401 {
		t.Fatalf("refused request: %v %v", resp, err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	if _, err := br.Peek(1); err != io.EOF {
		t.Fatalf("the connection was not closed: %v", err)
	}
	if d := time.Since(start); d < 800*time.Millisecond || d > 3*time.Second {
		t.Errorf("the connection was closed after %s, want about 1s", d)
	}
}

// A connection that loses its place takes its request with it: the
// handler returns and the engine stops working for it. A program that
// opens a connection, starts a request and is closed for the next one, a
// thousand times, leaves no more requests running than there are places.
func TestClosedConnectionsLeaveNoRequestRunning(t *testing.T) {
	body := `{"model":"tiny","max_tokens":5,"messages":[{"role":"user","content":"hi"}]}`
	head := func(s *Server, n int) string {
		return "POST /v1/chat/completions HTTP/1.1\r\nHost: " + s.Addr() +
			"\r\nContent-Type: application/json\r\nContent-Length: " + strconv.Itoa(n) + "\r\n\r\n"
	}
	for _, c := range []struct {
		name string
		text func(s *Server) string
	}{
		{"waiting for the engine", func(s *Server) string { return head(s, len(body)) + body }},
		{"body still being read", func(s *Server) string { return head(s, 1000) + "{" }},
	} {
		t.Run(c.name, func(t *testing.T) {
			// Changed in the setup only (third round): callers without a
			// credential may now have the engine's slots plus
			// limits.queue_length requests on the engine, 10 by default,
			// and the others are answered 429 at once. This test needs
			// all 128 places held by requests that wait for the engine,
			// so it sets the queue length to its largest value.
			s, _, fake := startNode(t, func(cfg *config.Config) { cfg.Limits.QueueLength = 256 })
			fake.TokenDelay = time.Hour // the engine never answers
			conns := fix2LocalSend(t, s, maxLocalConns, c.text(s))
			fix2LocalBusy(t, s.limit, maxLocalConns)
			before := runtime.NumGoroutine()
			most, mostActive := int64(0), int64(0)
			for i := 0; i < 1000; i++ {
				conns = append(conns, fix2LocalSend(t, s, 1, c.text(s))...)
				conns[i].Close() // the client's end of the one that was closed for it
				if h := s.handlers.Load(); h > most {
					most = h
				}
				if a := fake.Active.Load(); a > mostActive {
					mostActive = a
				}
				// Changed in the third round. The loop used to go on at
				// once, and the bound below was "places + 32" for the
				// handlers of closed connections that had not returned
				// yet: how many those are is a matter of scheduling (129
				// to 166 were seen under the race detector, with the
				// bound at 160). Now the loop waits until the server has
				// settled before it opens the next connection: every
				// connection it holds has its request in progress, and no
				// more handlers run than it holds connections. Then the
				// count follows from what is set up: at most 128
				// connections with one handler each, and the 1 handler of
				// the connection opened next, while those of the
				// connections closed for it have not returned.
				settled := func() bool {
					s.limit.mu.Lock()
					defer s.limit.mu.Unlock()
					for c := range s.limit.conns {
						if !c.started {
							return false
						}
					}
					return s.handlers.Load() <= int64(len(s.limit.conns))
				}
				for start := time.Now(); !settled(); time.Sleep(time.Millisecond) {
					if time.Since(start) > 5*time.Second {
						t.Fatalf("connection %d: %d handlers still run 5 s after one connection was closed for another, with %d places", i, s.handlers.Load(), maxLocalConns)
					}
				}
			}
			time.Sleep(500 * time.Millisecond)
			after := runtime.NumGoroutine()
			t.Logf("most handlers at a time %d, now %d; most engine requests %d, now %d; goroutines %d before, %d after",
				most, s.handlers.Load(), mostActive, fake.Active.Load(), before, after)
			// A handler ends a moment after its connection was closed, so
			// one more than the places may run at a time (see the loop).
			if most > maxLocalConns+1 || s.handlers.Load() > maxLocalConns {
				t.Errorf("%d handlers ran at a time and %d run now, with %d places", most, s.handlers.Load(), maxLocalConns)
			}
			if mostActive > maxLocalConns+1 || fake.Active.Load() > maxLocalConns {
				t.Errorf("%d engine requests ran at a time and %d run now, with %d places", mostActive, fake.Active.Load(), maxLocalConns)
			}
			if after > before+50 {
				t.Errorf("goroutines grew from %d to %d over 1000 connections", before, after)
			}
		})
	}
}
