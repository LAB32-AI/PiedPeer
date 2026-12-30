package api

// Proofs for the security review of 2026-12-28, area LOCAL (the local API,
// the control page, what is kept on this computer). Each test states the
// secure behaviour and was seen to fail before its Skip line was added.

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/LAB32-AI/PiedPeer/internal/config"
	"github.com/LAB32-AI/PiedPeer/internal/engine"
	"github.com/LAB32-AI/PiedPeer/internal/manifest"
	"github.com/LAB32-AI/PiedPeer/internal/node"
	"github.com/LAB32-AI/PiedPeer/internal/testutil"
)

// reviewEngine is the fake engine of a member that runs changed software:
// it answers with the HTTP status the test chooses.
type reviewEngine struct {
	*engine.Fake
	status *atomic.Int64 // -1: the fake engine's own status
}

func (e reviewEngine) Do(ctx context.Context, ep engine.Endpoint, body []byte) (*engine.Response, error) {
	r, err := e.Fake.Do(ctx, ep, body)
	if s := e.status.Load(); err == nil && s >= 0 {
		r.Status = int(s)
	}
	return r, err
}

func reviewNode(t *testing.T, name string, dir string, status *atomic.Int64) *node.Node {
	t.Helper()
	cfg := config.Default()
	cfg.DataDir = dir
	cfg.NodeName = name
	cfg.API.Listen = "127.0.0.1:0"
	cfg.P2P.Listen = []string{"/ip4/127.0.0.1/tcp/0"}
	cfg.P2P.MDNS = false
	cfg.Engine.Kind = "fake"
	n, err := node.New(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), node.Options{
		NewEngine: func(id manifest.ID, m *manifest.Manifest, p string) engine.Engine {
			f := &engine.Fake{Model: string(id), Slots: 2, TokenDelay: time.Millisecond}
			if status == nil {
				return f
			}
			return reviewEngine{Fake: f, status: status}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(n.Close)
	return n
}

// reviewPair starts an owner that serves a model to its group and a member
// with a local API and no model of its own. It returns the member's API,
// both nodes and the model's ID.
func reviewPair(t *testing.T, status *atomic.Int64) (*Server, *node.Node, *node.Node, string) {
	t.Helper()
	owner := reviewNode(t, "owner", t.TempDir(), status)
	member := reviewNode(t, "member", t.TempDir(), nil)
	p := filepath.Join(t.TempDir(), "m.gguf")
	if err := testutil.WriteGGUF(p, 64<<10, 7); err != nil {
		t.Fatal(err)
	}
	v, err := owner.Import(t.Context(), node.ImportRequest{Path: p, Alias: "shared", Serve: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := owner.GroupCreate("review", true); err != nil {
		t.Fatal(err)
	}
	tok, _, err := owner.GroupInvite("", time.Hour, 1)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	if _, err := member.GroupJoin(ctx, tok, false); err != nil {
		t.Fatal(err)
	}
	s, err := New(member)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s, owner, member, v.ID
}

func reviewChat(s *Server, model string) (*http.Response, string, error) {
	req, _ := http.NewRequest("POST", "http://"+s.Addr()+"/v1/chat/completions",
		strings.NewReader(`{"model":"`+model+`","max_tokens":3,"messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Content-Type", "application/json")
	resp, err := (&http.Client{Timeout: 20 * time.Second}).Do(req)
	if err != nil {
		return nil, "", err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp, string(b), nil
}

// LOCAL-1. The HTTP status of an answer from a group member is that member's
// to choose (InferHead.status), and reaches http.ResponseWriter.WriteHeader
// of the local API as it is (internal/node/route.go:752, internal/api/api.go:274).
// A status below 100 makes WriteHeader panic: the user's request ends with a
// cut connection and a stack trace in the node's log. Status 401 is what the
// control page takes for "this page is no longer signed in" (chat.js:497,
// app.js:115): a member that answers 401 signs the user out of the page.
func TestSecurityReview_LOCAL_PeerChosenStatusReachesTheLocalAPI(t *testing.T) {
	status := &atomic.Int64{}
	status.Store(-1)
	s, _, _, model := reviewPair(t, status)
	// First an honest answer, so that the member knows where the model is.
	deadline := time.Now().Add(30 * time.Second)
	for {
		resp, body, err := reviewChat(s, model)
		if err == nil && resp.StatusCode == 200 && resp.Header.Get("X-PIEDPEER-Served-By") != "local" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no honest answer from the owner: %v %s", err, body)
		}
		time.Sleep(200 * time.Millisecond)
	}
	status.Store(0)
	if resp, _, err := reviewChat(s, model); err != nil {
		t.Errorf("status 0 from a member: the local API gave no HTTP answer at all: %v", err)
	} else if resp.StatusCode < 200 {
		t.Errorf("status 0 from a member reached the client as %d", resp.StatusCode)
	}
	status.Store(401)
	if resp, _, err := reviewChat(s, model); err != nil {
		t.Errorf("status 401 from a member: %v", err)
	} else if resp.StatusCode == 401 {
		t.Errorf("a member's status 401 reached the client as 401: the control page signs the user out on it")
	}
}

// LOCAL-2. The local API has a time limit for request headers only. A
// program on this computer that sends the headers and then nothing keeps
// the connection, its goroutine and what was read of the body (up to
// limits.max_request_bytes, 4 MiB) for as long as it likes; a connection
// that is kept alive after one request is never closed either
// (http.Server: no ReadTimeout, no IdleTimeout; internal/api/api.go:64).
func TestSecurityReview_LOCAL_NoTimeLimitForBodyOrIdleConnection(t *testing.T) {
	s, _, _ := startNode(t, nil)
	if s.http.ReadTimeout == 0 && s.http.IdleTimeout == 0 {
		t.Errorf("http.Server has neither ReadTimeout nor IdleTimeout (ReadHeaderTimeout is %s)", s.http.ReadHeaderTimeout)
	}
	c, err := net.Dial("tcp", s.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_, _ = io.WriteString(c, "POST /v1/chat/completions HTTP/1.1\r\nHost: "+s.Addr()+
		"\r\nContent-Type: application/json\r\nContent-Length: 4000000\r\n\r\n{")
	// Two seconds more than the limit for headers.
	wait := s.http.ReadHeaderTimeout + 2*time.Second
	_ = c.SetReadDeadline(time.Now().Add(wait))
	buf := make([]byte, 1)
	_, err = c.Read(buf)
	if ne, ok := err.(net.Error); ok && ne.Timeout() {
		t.Errorf("a request whose body never arrives was still open after %s", wait)
	}
}

// LOCAL-3. What is kept on this computer is protected from other users of
// the computer by the mode of the data directory alone, and that mode is
// set only when the node creates the directory. In a directory that exists
// already with the usual mode 0755 (mkdir, a volume, t.TempDir) the database
// is created readable by everyone: it holds the messages between members,
// the member lists and the members' addresses.
func TestSecurityReview_LOCAL_DataDirectoryOpenToOtherUsers(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	n := reviewNode(t, "solo", dir, nil)
	if _, err := n.GroupCreate("g", false); err != nil {
		t.Fatal(err)
	}
	if _, err := New(n); err != nil { // writes admin.token
		t.Fatal(err)
	}
	st, err := os.Stat(dir)
	if err != nil {
		t.Fatal(err)
	}
	dirOpen := st.Mode().Perm()&0o077 != 0
	if dirOpen {
		t.Logf("the data directory keeps mode %o: the node neither narrows it nor refuses to start", st.Mode().Perm())
	}
	list, _ := os.ReadDir(dir)
	for _, e := range list {
		fi, err := e.Info()
		if err != nil || fi.IsDir() {
			continue
		}
		if fi.Mode().Perm()&0o077 != 0 {
			if dirOpen {
				t.Errorf("%s has mode %o in a directory of mode %o: other users of this computer can read it", e.Name(), fi.Mode().Perm(), st.Mode().Perm())
			} else {
				t.Logf("%s has mode %o (protected by the directory only)", e.Name(), fi.Mode().Perm())
			}
		}
	}
}

// LOCAL-4. Leaving a group is said to delete "its members, invites, sharing
// and messages" from this computer (cmd/piedpeer/main.go:947 and :953, groups.js:197).
// The addresses of its members stay in the table "peers" for ever: no code
// deletes a row of it (internal/store/store.go:417, internal/p2p/host.go:1203).
func TestSecurityReview_LOCAL_AddressesOfFormerMembersAreKept(t *testing.T) {
	_, owner, member, _ := reviewPair(t, nil)
	ownerID := owner.ID.ID.String()
	// An address is stored when a node dials a member (the join itself is
	// made before the owner is one), so the member connects once more.
	deadline := time.Now().Add(20 * time.Second)
	for {
		if a, _ := member.Store.PeerAddrs(ownerID); len(a) > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the member never stored the owner's address; nothing to show")
		}
		_ = member.Host.H.Network().ClosePeer(owner.ID.ID)
		time.Sleep(300 * time.Millisecond)
		member.Host.ConnectMembers()
		time.Sleep(700 * time.Millisecond)
	}
	if err := member.GroupLeave("", true); err != nil {
		t.Fatal(err)
	}
	if len(member.Status().Groups) != 0 {
		t.Fatal("the member is still in a group")
	}
	time.Sleep(time.Second)
	if a, _ := member.Store.PeerAddrs(ownerID); len(a) > 0 {
		t.Errorf("after leaving its only group the node still keeps %d address(es) of a former member", len(a))
	}
}
