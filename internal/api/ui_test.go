package api

import (
	"encoding/json"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/LAB32-AI/PiedPeer/internal/config"
)

func uiCode(t *testing.T, s *Server) string {
	t.Helper()
	_, body := do(t, s, "POST", "/admin/ui/code", "{}", map[string]string{"Authorization": "Bearer " + s.adminToken})
	var out struct{ Code string }
	if err := json.Unmarshal([]byte(body), &out); err != nil || len(out.Code) != 32 {
		t.Fatalf("no sign-in code: %s", body)
	}
	return out.Code
}

func uiLogin(t *testing.T, s *Server, code string) (int, string) {
	t.Helper()
	b, _ := json.Marshal(map[string]string{"code": code})
	resp, body := do(t, s, "POST", "/ui/login", string(b), nil)
	var out struct{ Token string }
	_ = json.Unmarshal([]byte(body), &out)
	return resp.StatusCode, out.Token
}

func TestUIPagesAreServedWithStrictHeaders(t *testing.T) {
	// An API key protects /v1; the page itself holds no secrets and must load without it.
	s, _, _ := startNode(t, func(c *config.Config) { c.API.APIKey = "k-123" })
	for name, ct := range uiFiles {
		path := "/ui/" + name
		if name == "index.html" {
			path = "/ui/"
		}
		resp, body := do(t, s, "GET", path, "", nil)
		if resp.StatusCode != 200 || resp.Header.Get("Content-Type") != ct || len(body) == 0 {
			t.Fatalf("%s: status %d type %q", path, resp.StatusCode, resp.Header.Get("Content-Type"))
		}
		csp := resp.Header.Get("Content-Security-Policy")
		for _, want := range []string{"default-src 'none'", "script-src 'self'", "frame-ancestors 'none'", "connect-src 'self'", "font-src 'self'"} {
			if !strings.Contains(csp, want) {
				t.Fatalf("%s: CSP %q lacks %q", path, csp, want)
			}
		}
		if strings.Contains(csp, "unsafe") {
			t.Fatalf("CSP allows unsafe sources: %q", csp)
		}
		if resp.Header.Get("X-Content-Type-Options") != "nosniff" || resp.Header.Get("X-Frame-Options") != "DENY" {
			t.Fatalf("%s: missing nosniff or frame header", path)
		}
	}
	if resp, _ := do(t, s, "GET", "/ui/../api.go", "", nil); resp.StatusCode == 200 {
		t.Fatal("a path outside the UI folder was served")
	}
	if resp, _ := do(t, s, "GET", "/ui/nope.js", "", nil); resp.StatusCode != 404 {
		t.Fatalf("unknown file: status %d", resp.StatusCode)
	}
	resp, body := do(t, s, "GET", "/ui/config.json", "", nil)
	if resp.StatusCode != 200 || strings.Contains(body, s.adminToken) || strings.Contains(body, "k-123") {
		t.Fatalf("config.json: status %d body %s", resp.StatusCode, body)
	}
	// The API key still guards the API.
	if resp, _ := do(t, s, "GET", "/v1/models", "", nil); resp.StatusCode != 401 {
		t.Fatalf("/v1/models without key: status %d", resp.StatusCode)
	}
}

func TestUISignInCodeWorksOnce(t *testing.T) {
	s, _, _ := startNode(t, func(c *config.Config) { c.API.APIKey = "k-123" })
	if resp, _ := do(t, s, "POST", "/admin/ui/code", "{}", nil); resp.StatusCode != 401 {
		t.Fatalf("code without admin token: status %d", resp.StatusCode)
	}
	code := uiCode(t, s)
	if st, _ := uiLogin(t, s, "00000000000000000000000000000000"); st != 401 {
		t.Fatalf("wrong code: status %d", st)
	}
	if st, _ := uiLogin(t, s, ""); st != 401 {
		t.Fatalf("empty code: status %d", st)
	}
	st, tok := uiLogin(t, s, code)
	if st != 200 || len(tok) != 48 || tok == s.adminToken {
		t.Fatalf("sign-in: status %d token length %d", st, len(tok))
	}
	if st, _ := uiLogin(t, s, code); st != 401 {
		t.Fatalf("a used code signed in again: status %d", st)
	}
	auth := map[string]string{"Authorization": "Bearer " + tok}
	if resp, _ := do(t, s, "GET", "/admin/status", "", auth); resp.StatusCode != 200 {
		t.Fatalf("session on /admin/status: status %d", resp.StatusCode)
	}
	// The page's chat uses the API with its session, also when an API key is set.
	if resp, body := do(t, s, "POST", "/v1/chat/completions", chatReq, auth); resp.StatusCode != 200 {
		t.Fatalf("session on /v1: status %d %s", resp.StatusCode, body)
	}
	if resp, _ := do(t, s, "POST", "/admin/ui/logout", "{}", auth); resp.StatusCode != 200 {
		t.Fatalf("logout: status %d", resp.StatusCode)
	}
	if resp, _ := do(t, s, "GET", "/admin/status", "", auth); resp.StatusCode != 401 {
		t.Fatalf("session after logout: status %d", resp.StatusCode)
	}
	if resp, _ := do(t, s, "GET", "/admin/status", "", map[string]string{"Authorization": "Bearer "}); resp.StatusCode != 401 {
		t.Fatalf("empty bearer: status %d", resp.StatusCode)
	}
}

func TestUISignInCodeExpiresAndSessionsAreCapped(t *testing.T) {
	s, _, _ := startNode(t, nil)
	code := uiCode(t, s)
	s.ui.mu.Lock()
	s.ui.codes[code] = time.Now().Add(-time.Second)
	s.ui.mu.Unlock()
	if st, _ := uiLogin(t, s, code); st != 401 {
		t.Fatalf("an expired code signed in: status %d", st)
	}
	_, old := uiLogin(t, s, uiCode(t, s))
	s.ui.mu.Lock()
	s.ui.sessions[old] = time.Now().Add(-uiSessionTTL - time.Minute)
	s.ui.mu.Unlock()
	if s.ui.valid(old) {
		t.Fatal("a session older than a day still works")
	}
	var first string
	for i := 0; i < uiMaxSessions+3; i++ {
		st, tok := uiLogin(t, s, uiCode(t, s))
		if st != 200 {
			t.Fatalf("sign-in %d: status %d", i, st)
		}
		if i == 0 {
			first = tok
		}
	}
	s.ui.mu.Lock()
	n := len(s.ui.sessions)
	s.ui.mu.Unlock()
	if n != uiMaxSessions {
		t.Fatalf("%d sessions kept, want %d", n, uiMaxSessions)
	}
	if s.ui.valid(first) {
		t.Fatal("the oldest session was not dropped")
	}
}

func TestUISignInRefusesOtherSites(t *testing.T) {
	s, _, _ := startNode(t, nil)
	code := uiCode(t, s)
	body := `{"code":"` + code + `"}`
	for name, hdr := range map[string]map[string]string{
		"origin":     {"Origin": "https://evil.example"},
		"cross-site": {"Sec-Fetch-Site": "cross-site"},
		"host":       {"Host": "evil.example"},
	} {
		if resp, _ := do(t, s, "POST", "/ui/login", body, hdr); resp.StatusCode != 403 {
			t.Fatalf("%s: status %d", name, resp.StatusCode)
		}
	}
	// A link from another site may open the page itself, but nothing else.
	if resp, _ := do(t, s, "GET", "/ui/", "", map[string]string{"Sec-Fetch-Site": "cross-site"}); resp.StatusCode != 200 {
		t.Fatalf("link to the page from another site: status %d", resp.StatusCode)
	}
	if resp, _ := do(t, s, "GET", "/admin/status", "", map[string]string{"Sec-Fetch-Site": "cross-site", "Authorization": "Bearer " + s.adminToken}); resp.StatusCode != 403 {
		t.Fatalf("cross-site admin call: status %d", resp.StatusCode)
	}
	// A form post (the only cross-site POST without preflight) has the wrong type.
	req, _ := http.NewRequest("POST", "http://"+s.Addr()+"/ui/login", strings.NewReader(body))
	req.Header.Set("Content-Type", "text/plain")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 415 {
		t.Fatalf("text/plain sign-in: status %d", resp.StatusCode)
	}
	// None of that used the code up.
	if st, _ := uiLogin(t, s, code); st != 200 {
		t.Fatalf("the real page could not sign in afterwards: status %d", st)
	}
}

func TestFilePickerShowsOnlyFoldersAndGGUF(t *testing.T) {
	s, _, _ := startNode(t, nil)
	dir := t.TempDir()
	for _, f := range []string{"a.gguf", "B.GGUF", "notes.txt", ".hidden.gguf", "key.pem"} {
		if err := os.WriteFile(filepath.Join(dir, f), []byte("12345"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Mkdir(filepath.Join(dir, "sub"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, ".secret"), 0o700); err != nil {
		t.Fatal(err)
	}
	q := "/admin/files?dir=" + url.QueryEscape(dir)
	if resp, _ := do(t, s, "GET", q, "", nil); resp.StatusCode != 401 {
		t.Fatalf("file list without token: status %d", resp.StatusCode)
	}
	auth := map[string]string{"Authorization": "Bearer " + s.adminToken}
	resp, body := do(t, s, "GET", q, "", auth)
	if resp.StatusCode != 200 {
		t.Fatalf("status %d %s", resp.StatusCode, body)
	}
	var out struct {
		Dir, Parent string
		Entries     []fileEntry
	}
	if err := json.Unmarshal([]byte(body), &out); err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range out.Entries {
		names = append(names, e.Name)
	}
	if got := strings.Join(names, ","); got != "sub,a.gguf,B.GGUF" {
		t.Fatalf("entries %q", got)
	}
	if out.Entries[1].Size != 5 || !out.Entries[0].Dir || out.Parent != filepath.Dir(dir) {
		t.Fatalf("wrong details: %+v parent %q", out.Entries, out.Parent)
	}
	for _, bad := range []string{"relative/path", filepath.Join(dir, "missing"), filepath.Join(dir, "a.gguf")} {
		if resp, _ := do(t, s, "GET", "/admin/files?dir="+url.QueryEscape(bad), "", auth); resp.StatusCode != 400 {
			t.Fatalf("%q: status %d", bad, resp.StatusCode)
		}
	}
}

// The page must work offline, must not build HTML from text, and must keep
// to the project's wording rules.
func TestUIFilesAreSelfContained(t *testing.T) {
	for name := range uiFiles {
		b, err := uiFS.ReadFile("ui/" + name)
		if err != nil {
			t.Fatal(err)
		}
		text := strings.ReplaceAll(string(b), "http://www.w3.org/2000/svg", "")
		low := strings.ToLower(text)
		for _, bad := range []string{"https://", "//fonts.", "innerhtml", "outerhtml", "insertadjacenthtml", "document.write", "eval(", "anonymous", "untraceable",
			// Stronger than the code: while an invite is open a stranger's
			// connection is kept for a while, and a relay connects too.
			"nobody outside it can connect"} {
			if strings.Contains(low, bad) {
				t.Errorf("%s contains %q", name, bad)
			}
		}
		if name != "app.js" && strings.Contains(low, "http://") {
			t.Errorf("%s contains an http:// link", name)
		}
	}
	js, _ := uiFS.ReadFile("ui/app.js")
	// The only http:// strings the script builds are links to this node.
	for _, part := range strings.Split(strings.ReplaceAll(string(js), "http://www.w3.org/2000/svg", ""), "http://")[1:] {
		if !strings.HasPrefix(part, "' + s.api") {
			t.Errorf("app.js builds an unexpected link: http://%.30s", part)
		}
	}
	html, _ := uiFS.ReadFile("ui/index.html")
	if strings.Contains(string(html), "<style") || strings.Contains(string(html), "style=") || strings.Contains(string(html), "onclick") {
		t.Error("index.html has inline style or script, which the page's policy blocks")
	}
}
