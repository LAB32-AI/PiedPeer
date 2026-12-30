package api

import (
	"bufio"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"

	"testing"
	"time"
)

// rev2LocalHold opens n connections from this computer, sends one request
// without any credential on each and keeps them open.
func rev2LocalHold(t *testing.T, s *Server, n int) []net.Conn {
	t.Helper()
	var out []net.Conn
	for i := 0; i < n; i++ {
		c, err := net.Dial("tcp", s.Addr())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		_, _ = io.WriteString(c, "GET /health HTTP/1.1\r\nHost: "+s.Addr()+"\r\n\r\n")
		_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
		resp, err := http.ReadResponse(bufio.NewReader(c), nil)
		if err != nil || resp.StatusCode != 200 {
			t.Fatalf("holder %d: %v", i+1, err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		out = append(out, c)
	}
	return out
}

// R2-LOCAL-1. The fix of S21 gives the programs of this computer 128
// places and closes the 129th connection at once. Any program of any user
// of the computer can take all 128 without a credential (GET /health needs
// none) and keep each for the idle time of 60 s, then again: the owner's
// CLI and control page, which hold the admin token, are then closed out.
// Before the fix a local program needed as many connections as the node
// has file descriptors to do the same.
func TestSecurityReview2_LOCAL_AnyLocalProgramTakesEveryLocalPlace(t *testing.T) {
	s, _, _ := startNode(t, nil)
	rev2LocalHold(t, s, maxLocalConns)
	time.Sleep(3 * time.Second) // the places are kept, not only taken for a moment
	req, _ := http.NewRequest("GET", "http://"+s.Addr()+"/admin/status", nil)
	req.Header.Set("Authorization", "Bearer "+s.adminToken)
	cl := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	resp, err := cl.Do(req)
	if err != nil {
		t.Fatalf("the owner, with the admin token, is not served while %d connections without any credential are open: %v", maxLocalConns, err)
	}
	resp.Body.Close()
}

// Sound: the read deadline that guard sets for a request with a body is not
// left on the connection for the next request of a kept-alive connection:
// a long poll that follows a POST on the same connection is not cut after
// bodyStall.
func TestSecurityReview2_LOCAL_DeadlineOfABodyIsNotLeftForTheNextRequest(t *testing.T) {
	if testing.Short() {
		t.Skip("waits the 25 s of the long poll")
	}
	old := bodyStall
	bodyStall = 300 * time.Millisecond
	t.Cleanup(func() { bodyStall = old })
	s, _, _ := startNode(t, nil)
	c, err := net.Dial("tcp", s.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	br := bufio.NewReader(c)
	auth := "Authorization: Bearer " + s.adminToken + "\r\n"
	// 1. a POST with a body that no handler reads (refused: no token).
	body := `{"x":1}`
	_, _ = io.WriteString(c, "POST /admin/pause HTTP/1.1\r\nHost: "+s.Addr()+"\r\nContent-Type: application/json\r\nContent-Length: "+strconv.Itoa(len(body))+"\r\n\r\n"+body)
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	resp, err := http.ReadResponse(br, nil)
	if err != nil || resp.StatusCode != 401 {
		t.Fatalf("refused POST: %v %v", resp, err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	// 2. the long poll on the same connection, with a body nobody reads.
	rev := strconv.FormatInt(s.N.NotesWait(t.Context(), -1), 10)
	_, _ = io.WriteString(c, "GET /admin/notes/wait?rev="+rev+" HTTP/1.1\r\nHost: "+s.Addr()+"\r\n"+auth+"Content-Length: 2\r\n\r\n{}")
	start := time.Now()
	_ = c.SetReadDeadline(time.Now().Add(40 * time.Second))
	resp, err = http.ReadResponse(br, nil)
	if err != nil {
		t.Fatalf("long poll after a POST on the same connection: %v after %s", err, time.Since(start))
	}
	b, _ := io.ReadAll(resp.Body)
	t.Logf("long poll: %d after %s: %.80s", resp.StatusCode, time.Since(start), b)
	if resp.StatusCode != 200 || time.Since(start) < 20*time.Second {
		t.Errorf("status %d after %s, want 200 after the 25 s of the long poll", resp.StatusCode, time.Since(start))
	}
	// 3. and the connection is still usable.
	_, _ = io.WriteString(c, "GET /health HTTP/1.1\r\nHost: "+s.Addr()+"\r\n\r\n")
	if resp, err = http.ReadResponse(br, nil); err != nil || resp.StatusCode != 200 {
		t.Fatalf("third request on the connection: %v", err)
	}
}

// Sound: a file planted as a symbolic link where admin.token goes is not
// followed: the link is removed and the token is a new file.
func TestSecurityReview2_LOCAL_AdminTokenDoesNotFollowALink(t *testing.T) {
	s, n, _ := startNode(t, nil)
	s.Close()
	victim := filepath.Join(t.TempDir(), "victim")
	if err := os.WriteFile(victim, []byte("keep"), 0o644); err != nil {
		t.Fatal(err)
	}
	tok := filepath.Join(n.Cfg.DataDir, adminTokenFile)
	os.Remove(tok)
	if err := os.Symlink(victim, tok); err != nil {
		t.Skip("no symbolic links here")
	}
	if _, err := New(n); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(victim); string(b) != "keep" {
		t.Errorf("the token was written through the link: the other file now holds %d bytes", len(b))
	}
	if st, err := os.Lstat(tok); err != nil || st.Mode()&os.ModeSymlink != 0 || st.Mode().Perm() != 0o600 {
		t.Errorf("admin.token: %v %v", st.Mode(), err)
	}
}
