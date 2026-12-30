// Package api is the node's HTTP interface: an OpenAI-compatible API for
// client apps and an admin API for the node's own CLI.
package api

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/LAB32-AI/PiedPeer/internal/app"
	"github.com/LAB32-AI/PiedPeer/internal/config"
	"github.com/LAB32-AI/PiedPeer/internal/engine"
	"github.com/LAB32-AI/PiedPeer/internal/node"
)

type Server struct {
	N          *node.Node
	adminToken string
	listenHost string
	http       *http.Server
	ln         net.Listener
	limit      *limitListener
	handlers   atomic.Int64 // requests being served now
	ui         uiAuth
}

// A request body must arrive within bodyTotal, and no single wait for its
// next bytes may be longer than bodyStall. An answer has no time limit: it
// streams for as long as the model writes. Variables only so that a test
// can shorten them.
var (
	bodyTotal = 30 * time.Second
	bodyStall = 10 * time.Second
)

// writeStall is how long one write of an answer may wait for the client
// to take it. It starts again with every write, so an answer that streams
// slowly is never cut; a client that stops reading is dropped. A variable
// only so that a test can shorten it.
var writeStall = 30 * time.Second

// unknownIdle is the idle time of a connection that has not shown a valid
// admin token or API key yet: shorter than idleTimeout, so that places
// held without a credential come free soon. It is also the most such a
// connection may take to send the headers of a request. A variable only so
// that a test can shorten it.
var unknownIdle = 10 * time.Second

// refusedBody is how long the rest of the body of a request that guard
// refused may take to arrive. A variable only so that a test can shorten it.
var refusedBody = time.Second

// freshTime is how long a new connection that has not sent a request yet
// is the last to lose its place: see loser.
const freshTime = time.Second

const (
	// idleTimeout closes a kept-alive connection that sends no next request.
	idleTimeout = 60 * time.Second
	// Connections served at once, 256 in all. A connection is accepted
	// before anything is known about its sender but the address, so the
	// places are divided by address: programs on this computer (the
	// control page, the CLI, local apps) have places that no other
	// machine can take, and of the places for other machines one address
	// (for IPv6 one /64 network) gets at most a quarter. A browser opens
	// up to 6 connections to one host, so a phone or a few tabs fit in
	// 32, as do the containers behind one Docker bridge address.
	//
	// One address is not one user: behind a NAT or a reverse proxy many
	// users have the same one. So a new connection of an address that is
	// at its budget is not refused either: it takes the place of a
	// connection of that same address that has not shown a credential
	// (see loser). An address never takes a place of another address this
	// way, and holds 32 at most. With 32 connections that have all shown
	// a credential, the new one is closed at once.
	//
	// When the places of this computer, or those of the other machines,
	// are all taken, a new connection is not refused: nothing is known
	// about it yet, and it may be the owner's. It takes the place of a
	// connection that has not shown a valid admin token or API key (see
	// loser), also when a request without a credential is in progress on
	// it: such a request is cut. That holds for a request to /v1 when no
	// API key is configured too; a local program that must not be cut
	// while the places are all taken sends the admin token. A connection
	// that has shown a credential is never closed for a new one; when
	// every place is held by such connections the new one is closed at
	// once.
	maxLocalConns   = 128
	maxRemoteConns  = 128
	maxConnsPerAddr = 32
)

const adminTokenFile = "admin.token"

// AdminToken reads the token a local CLI uses to call the admin API.
func AdminToken(dataDir string) (string, error) {
	b, err := os.ReadFile(filepath.Join(dataDir, adminTokenFile))
	return strings.TrimSpace(string(b)), err
}

func New(n *node.Node) (*Server, error) {
	raw := make([]byte, 24)
	if _, err := rand.Read(raw); err != nil {
		return nil, err
	}
	tok := hex.EncodeToString(raw)
	// A fresh token each start, readable only by the owner of the data
	// directory. A file left by an earlier start keeps its mode when it is
	// written again, so it is removed first.
	tokPath := filepath.Join(n.Cfg.DataDir, adminTokenFile)
	if err := os.Remove(tokPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if err := os.WriteFile(tokPath, []byte(tok+"\n"), 0o600); err != nil {
		return nil, err
	}
	host, _, _ := net.SplitHostPort(n.Cfg.API.Listen)
	s := &Server{N: n, adminToken: tok, listenHost: host}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", s.health)
	mux.HandleFunc("GET /v1/models", s.models)
	mux.HandleFunc("POST /v1/chat/completions", s.infer(engine.ChatCompletions))
	mux.HandleFunc("POST /v1/completions", s.infer(engine.Completions))
	mux.HandleFunc("POST /v1/embeddings", s.infer(engine.Embeddings))
	s.adminRoutes(mux)
	s.uiRoutes(mux)
	s.http = &http.Server{
		Handler:           s.guard(mux),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       idleTimeout,
		MaxHeaderBytes:    64 << 10,
		// The context of a connection, and so of every request on it, is
		// cancelled when the connection loses its place: the handler of a
		// request in progress returns and its work for the engine stops,
		// without waiting for net/http to notice the closed connection.
		ConnContext: func(ctx context.Context, c net.Conn) context.Context {
			lc, ok := c.(*limitConn)
			if !ok {
				return ctx
			}
			ctx, cancel := context.WithCancel(context.WithValue(ctx, connKey{}, lc))
			lc.l.mu.Lock()
			lc.cancel = cancel
			lc.l.mu.Unlock()
			return ctx
		},
		ConnState: func(c net.Conn, st http.ConnState) {
			if lc, ok := c.(*limitConn); ok && st == http.StateIdle {
				lc.idle()
			}
		},
	}
	return s, nil
}

// Start binds the listener and serves in the background.
func (s *Server) Start() error {
	ln, err := net.Listen("tcp", s.N.Cfg.API.Listen)
	if err != nil {
		return err
	}
	s.ln = ln
	s.limit = &limitListener{Listener: ln, perAddr: map[string]int{}}
	go func() { _ = s.http.Serve(s.limit) }()
	return nil
}

// limitListener bounds the connections served at a time: see maxLocalConns.
type limitListener struct {
	net.Listener
	mu      sync.Mutex
	local   int
	remote  int
	perAddr map[string]int
	conns   map[*limitConn]struct{} // every connection that holds a place
}

// connKey is the context key under which a request finds its connection.
type connKey struct{}

// addrIP returns the IP address of a connection's end, without a port or
// an IPv6 zone and in its IPv4 form where it has one.
func addrIP(addr net.Addr) net.IP {
	if addr == nil {
		return nil
	}
	host, _, err := net.SplitHostPort(addr.String())
	if err != nil {
		return nil
	}
	if i := strings.IndexByte(host, '%'); i >= 0 {
		host = host[:i]
	}
	ip := net.ParseIP(host)
	if v4 := ip.To4(); v4 != nil {
		return v4
	}
	return ip
}

// connBudget says which budget a connection belongs to: local when it
// comes from this computer, else the key that counts its address. From
// this computer means a loopback address, or the very address the
// connection arrived at: when the API is bound to a LAN address only, the
// node's own CLI and page connect from that address, and no other machine
// can complete a TCP handshake with it as its source. An address that
// cannot be read counts as another machine.
func connBudget(remote, here net.Addr) (local bool, key string) {
	ip := addrIP(remote)
	if ip == nil {
		return false, ""
	}
	if ip.IsLoopback() || ip.Equal(addrIP(here)) {
		return true, ""
	}
	if ip.To4() == nil {
		ip = ip.Mask(net.CIDRMask(64, 128))
	}
	return false, ip.String()
}

// loser picks the connection of one budget that gives its place to a new
// one, or nil. Only a connection that has not shown a valid credential can
// lose its place. Of those, in this order:
//  1. one that has no request in progress (it is idle between requests,
//     or has had more than freshTime to send its first),
//  2. one with a request in progress: a request counts for nothing until
//     it has carried a credential, or headers with a body that never
//     comes would hold a place,
//  3. one accepted less than freshTime ago that has not sent a request
//     yet. It goes last so that the owner's new connection, which has had
//     no time to show its token, is not the one closed for the next
//     connection of a program that holds the other places.
//
// Within one step, a connection of the address that holds the most places
// goes first (other machines only), then the one whose request, or whose
// wait for one, began first.
//
// With own set, only the connections of the address counted under key are
// looked at: for a new connection of an address that is at its budget.
// Called with l.mu held.
func (l *limitListener) loser(local, own bool, key string) *limitConn {
	now := time.Now()
	rank := func(c *limitConn) int {
		switch {
		case c.busy:
			return 2
		case !c.started && now.Sub(c.since) < freshTime:
			return 3
		}
		return 1
	}
	var best *limitConn
	for c := range l.conns {
		if c.local != local || c.known || (own && c.key != key) {
			continue
		}
		if best == nil {
			best = c
			continue
		}
		rc, rb := rank(c), rank(best)
		nc, nb := l.perAddr[c.key], l.perAddr[best.key]
		if rc < rb || (rc == rb && (nc > nb || (nc == nb && c.since.Before(best.since)))) {
			best = c
		}
	}
	return best
}

// take gives c a place. When a connection had to give its place for it,
// that connection is returned: the caller closes it.
func (l *limitListener) take(c *limitConn) (ok bool, lost *limitConn) {
	l.mu.Lock()
	defer l.mu.Unlock()
	switch {
	case !c.local && l.perAddr[c.key] >= maxConnsPerAddr:
		// Its address is at its budget: one of that address's own
		// connections gives its place, so neither the address nor the
		// other machines together hold more than before.
		if lost = l.loser(false, true, c.key); lost == nil {
			return false, nil
		}
		l.give(lost)
	case (c.local && l.local >= maxLocalConns) || (!c.local && l.remote >= maxRemoteConns):
		if lost = l.loser(c.local, false, ""); lost == nil {
			return false, nil
		}
		l.give(lost)
	}
	if c.local {
		l.local++
	} else {
		l.remote++
		l.perAddr[c.key]++
	}
	if l.conns == nil {
		l.conns = map[*limitConn]struct{}{}
	}
	l.conns[c] = struct{}{}
	return true, lost
}

// give frees the place of c, once. Called with l.mu held.
func (l *limitListener) give(c *limitConn) {
	if _, ok := l.conns[c]; !ok {
		return
	}
	delete(l.conns, c)
	if c.local {
		l.local--
		return
	}
	l.remote--
	if l.perAddr[c.key]--; l.perAddr[c.key] <= 0 {
		delete(l.perAddr, c.key)
	}
}

func (l *limitListener) Accept() (net.Conn, error) {
	for {
		c, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		local, key := connBudget(c.RemoteAddr(), c.LocalAddr())
		lc := &limitConn{Conn: c, l: l, local: local, key: key, since: time.Now()}
		ok, lost := l.take(lc)
		if lost != nil {
			_ = lost.Close() // its place is free already; its request is cancelled
		}
		if !ok {
			c.Close()
			continue
		}
		return lc, nil
	}
}

type limitConn struct {
	net.Conn
	l     *limitListener
	local bool
	key   string
	// Under l.mu:
	known   bool      // a request on it carried a valid admin token or API key
	started bool      // it has sent a request
	busy    bool      // a request is being served
	since   time.Time // when it was accepted, or its last request began or ended
	cancel  func()    // cancels the requests on it; nil until it is served
}

// begin marks the start of a request on the connection, and setKnown says
// that the request carried a valid credential. Both are safe on nil: a
// request that did not come through the listener has no such connection.
func (c *limitConn) begin() {
	if c != nil {
		c.l.mu.Lock()
		c.started, c.busy, c.since = true, true, time.Now()
		c.l.mu.Unlock()
	}
}

// shownKey is the context key under which a request that itself carried
// a valid admin token or API key says so (the connection's "known" also
// holds for later requests on it).
type shownKey struct{}

func (c *limitConn) setKnown() {
	if c != nil {
		c.l.mu.Lock()
		c.known = true
		c.l.mu.Unlock()
	}
}

// idle marks the end of a request: the connection waits for the next one.
func (c *limitConn) idle() {
	c.l.mu.Lock()
	c.busy, c.since = false, time.Now()
	c.l.mu.Unlock()
}

// SetReadDeadline shortens the wait for a request (the idle time and the
// time for its headers) on a connection that has not shown a credential.
// The deadlines of a request in progress are left as they are.
func (c *limitConn) SetReadDeadline(t time.Time) error {
	c.l.mu.Lock()
	short := !c.known && !c.busy
	c.l.mu.Unlock()
	if d := time.Now().Add(unknownIdle); short && t.After(d) {
		t = d
	}
	return c.Conn.SetReadDeadline(t)
}

// Write gives every write of an answer its own deadline (writeStall). It
// is set here and not in the handlers so that it holds for every answer:
// a stream, the long poll, a file of the control page, an error.
func (c *limitConn) Write(p []byte) (int, error) {
	_ = c.Conn.SetWriteDeadline(time.Now().Add(writeStall))
	return c.Conn.Write(p)
}

// Close closes the connection, frees its place (once) and cancels what is
// served on it.
func (c *limitConn) Close() error {
	err := c.Conn.Close()
	c.l.mu.Lock()
	c.l.give(c)
	cancel := c.cancel
	c.l.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	return err
}

// timedBody reads a request body under the server's time limits. The read
// deadline is the connection's, so done is called when the whole body has
// been read: an answer that streams, or a request that waits, is then not
// cut by it. After an error the deadline stays: net/http reads what is left
// of a body before it answers, and that read must end too.
type timedBody struct {
	r     io.Reader
	rc    *http.ResponseController
	end   time.Time
	stall time.Duration
}

func newTimedBody(w http.ResponseWriter, r io.Reader) *timedBody {
	return &timedBody{r: r, rc: http.NewResponseController(w), end: time.Now().Add(bodyTotal), stall: bodyStall}
}

func (b *timedBody) Read(p []byte) (int, error) {
	d := time.Now().Add(b.stall)
	if d.After(b.end) {
		d = b.end
	}
	_ = b.rc.SetReadDeadline(d) // not supported by a test recorder: no limit there
	return b.r.Read(p)
}

func (b *timedBody) done() { _ = b.rc.SetReadDeadline(time.Time{}) }

// Addr returns the bound address (useful when the port was 0).
func (s *Server) Addr() string { return s.ln.Addr().String() }

func (s *Server) Close() {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = s.http.Shutdown(ctx)
	_ = s.http.Close()
}

// guard protects the API from web pages in the user's browser and from
// other machines:
//   - the Host header must name this machine (blocks DNS rebinding),
//   - a request with a non-local Origin is refused (blocks cross-site calls),
//   - if an API key is configured it is required on /v1,
//   - /admin always requires the admin token or a web UI session,
//   - the static web UI files need no credential; they hold no secrets.
func (s *Server) guard(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The connection of the request: it is told that a request is in
		// progress, and below whether the request carried a credential.
		conn, _ := r.Context().Value(connKey{}).(*limitConn)
		conn.begin()
		s.handlers.Add(1)
		defer s.handlers.Add(-1)
		if r.ContentLength != 0 {
			// For a body that no handler reads (a refused request, a GET
			// with a body): net/http reads it before it answers. The
			// handlers that read a body set their own deadlines.
			_ = http.NewResponseController(w).SetReadDeadline(time.Now().Add(bodyStall))
		}
		// What is left of the body of a refused request gets refusedBody
		// to arrive (net/http reads it before it answers); after that
		// the refusal is sent and the connection is closed.
		refuse := func(status int, code, msg string) {
			if r.ContentLength != 0 {
				_ = http.NewResponseController(w).SetReadDeadline(time.Now().Add(refusedBody))
			}
			writeError(w, status, code, msg)
		}
		host := r.Host
		if h, _, err := net.SplitHostPort(r.Host); err == nil {
			host = h
		}
		host = strings.Trim(host, "[]")
		if !config.IsLoopbackHost(host) && !(s.N.Cfg.API.APIKey != "" && host == s.listenHost) {
			refuse(403, "forbidden_host", "request refused: unexpected Host header")
			return
		}
		if o := r.Header.Get("Origin"); o != "" {
			u, err := url.Parse(o)
			if err != nil || !config.IsLoopbackHost(u.Hostname()) {
				refuse(403, "forbidden_origin", "request refused: cross-origin requests are not allowed")
				return
			}
		}
		// Following a link to the control page from another site is fine:
		// its files are static and hold no secrets. Every call it then makes
		// is same-origin and is checked here like any other.
		staticPage := r.Method == http.MethodGet && isUIPath(r.URL.Path)
		if site := r.Header.Get("Sec-Fetch-Site"); site == "cross-site" && !staticPage {
			refuse(403, "forbidden_origin", "request refused: cross-site requests are not allowed")
			return
		}
		// The control page is for this computer only, even when the API
		// itself is opened to a network with an API key.
		if isUIPath(r.URL.Path) && !config.IsLoopbackHost(remoteHost(r)) {
			refuse(403, "forbidden_host", "the control page opens only on the computer that runs the node")
			return
		}
		bearer := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		// Whoever may administer the node may also use its API.
		admin := subtle.ConstantTimeCompare([]byte(bearer), []byte(s.adminToken)) == 1 || s.ui.valid(bearer)
		shown := admin
		if admin {
			conn.setKnown()
		}
		if strings.HasPrefix(r.URL.Path, "/admin/") {
			if !admin {
				refuse(401, "unauthorized", "the admin API requires the token from the node's data directory")
				return
			}
		} else if key := s.N.Cfg.API.APIKey; key != "" && r.URL.Path != "/health" && !isUIPath(r.URL.Path) && !admin {
			if subtle.ConstantTimeCompare([]byte(bearer), []byte(key)) != 1 {
				refuse(401, "invalid_api_key", "missing or wrong API key")
				return
			}
			conn.setKnown()
			shown = true
		}
		if r.Method == http.MethodPost {
			ct := strings.ToLower(r.Header.Get("Content-Type"))
			if !strings.HasPrefix(ct, "application/json") {
				refuse(415, "unsupported_media_type", "Content-Type must be application/json")
				return
			}
		}
		w.Header().Set("X-Content-Type-Options", "nosniff")
		if shown {
			r = r.WithContext(context.WithValue(r.Context(), shownKey{}, true))
		}
		next.ServeHTTP(w, r)
	})
}

func remoteHost(r *http.Request) string {
	h, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return h
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// writeError uses the OpenAI error shape so existing clients show the message.
func writeError(w http.ResponseWriter, status int, code, msg string) {
	typ := "invalid_request_error"
	if status >= 500 {
		typ = "server_error"
	}
	writeJSON(w, status, map[string]any{"error": map[string]any{"message": msg, "type": typ, "code": code}})
}

func (s *Server) health(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, 200, map[string]any{"status": "ok", "name": app.Name, "version": app.Version})
}

func (s *Server) models(w http.ResponseWriter, r *http.Request) {
	views, err := s.N.AllModels(r.Context())
	if err != nil {
		writeError(w, 500, "internal", err.Error())
		return
	}
	data := []any{}
	seen := map[string]bool{}
	for _, v := range views {
		if v.Where == "local" && !v.Serving {
			continue // not usable for inference right now
		}
		if v.Where != "local" && !v.Serving {
			continue
		}
		names := v.Names
		if len(names) == 0 {
			names = []string{v.ID}
		}
		owner := "local"
		if v.Where != "local" {
			owner = "peer:" + v.Where
		}
		for _, name := range names {
			if seen[name+"|"+v.ID] {
				continue
			}
			seen[name+"|"+v.ID] = true
			data = append(data, map[string]any{"id": name, "object": "model", "created": 0,
				"owned_by": owner, "model_id": v.ID})
		}
	}
	writeJSON(w, 200, map[string]any{"object": "list", "data": data})
}

func (s *Server) infer(ep engine.Endpoint) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		max := int64(s.N.Cfg.Limits.MaxRequestBytes)
		tb := newTimedBody(w, http.MaxBytesReader(w, r.Body, max))
		body, err := io.ReadAll(tb)
		if err != nil {
			writeError(w, 413, "request_too_large", "request body is too large or unreadable")
			return
		}
		tb.done()
		var probe struct {
			Model  string `json:"model"`
			Stream bool   `json:"stream"`
		}
		if err := json.Unmarshal(body, &probe); err != nil {
			writeError(w, 400, "invalid_json", "request body is not valid JSON")
			return
		}
		if probe.Model == "" {
			writeError(w, 400, "model_required", "the \"model\" field is required: a model name or a ModelID")
			return
		}
		// A caller that showed no credential (any program of this
		// computer, when no API key is set) does not fill the engine's
		// queue: node.RouteRequest.Unknown.
		shown, _ := r.Context().Value(shownKey{}).(bool)
		res, err := s.N.Route(r.Context(), node.RouteRequest{
			Model: probe.Model, Endpoint: ep, Body: body, Unknown: !shown,
			Policy: r.Header.Get(app.HeaderPrefix + "Route"),
			Group:  r.Header.Get(app.HeaderPrefix + "Group"),
		})
		if err != nil {
			var re *node.RouteError
			switch {
			case errors.As(err, &re):
				writeError(w, re.Status, re.Code, re.Message)
			case r.Context().Err() != nil:
				// client went away; nothing to write
			default:
				writeError(w, 502, "upstream_error", err.Error())
			}
			return
		}
		defer res.Body.Close()
		h := w.Header()
		h.Set(app.HeaderPrefix+"Model-ID", string(res.ModelID))
		h.Set(app.HeaderPrefix+"Served-By", res.ServedBy)
		if res.Group != "" {
			// The group's ID only: its name is peer text and does not
			// belong in a header.
			h.Set(app.HeaderPrefix+"Served-Group", res.Group)
		}
		if res.ContentType != "" {
			h.Set("Content-Type", res.ContentType)
		}
		stream := strings.HasPrefix(res.ContentType, "text/event-stream")
		if stream {
			h.Set("Cache-Control", "no-cache")
			h.Set("X-Accel-Buffering", "no")
		}
		w.WriteHeader(res.Status)
		fl, _ := w.(http.Flusher)
		buf := make([]byte, 32<<10)
		for {
			n, rerr := res.Body.Read(buf)
			if n > 0 {
				if _, werr := w.Write(buf[:n]); werr != nil {
					return // client disconnected; deferred Close cancels generation
				}
				if fl != nil {
					fl.Flush()
				}
			}
			if rerr == io.EOF {
				return
			}
			if rerr != nil {
				// The host failed after output started. We do not restart on
				// another host, because the text would silently change.
				if stream && r.Context().Err() == nil {
					msg, _ := json.Marshal(map[string]any{"error": map[string]any{
						"message": "stream interrupted: " + rerr.Error(), "type": "server_error", "code": "stream_interrupted"}})
					_, _ = w.Write([]byte("data: " + string(msg) + "\n\n"))
					if fl != nil {
						fl.Flush()
					}
				}
				return
			}
		}
	}
}
