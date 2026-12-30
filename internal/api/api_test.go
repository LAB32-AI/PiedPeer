package api

import (
	"bufio"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/LAB32-AI/PiedPeer/internal/config"
	"github.com/LAB32-AI/PiedPeer/internal/engine"
	"github.com/LAB32-AI/PiedPeer/internal/manifest"
	"github.com/LAB32-AI/PiedPeer/internal/node"
	"github.com/LAB32-AI/PiedPeer/internal/testutil"
)

func startNode(t *testing.T, mut func(*config.Config)) (*Server, *node.Node, *engine.Fake) {
	t.Helper()
	cfg := config.Default()
	cfg.DataDir = t.TempDir()
	cfg.API.Listen = "127.0.0.1:0"
	cfg.P2P.Listen = []string{"/ip4/127.0.0.1/tcp/0"}
	cfg.P2P.MDNS = false
	cfg.Engine.Kind = "fake"
	if mut != nil {
		mut(&cfg)
	}
	fake := &engine.Fake{Slots: 2, TokenDelay: 10 * time.Millisecond}
	n, err := node.New(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), node.Options{
		NewEngine: func(id manifest.ID, m *manifest.Manifest, p string) engine.Engine {
			fake.Model = string(id)
			return fake
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(n.Close)
	p := filepath.Join(t.TempDir(), "m.gguf")
	if err := testutil.WriteGGUF(p, 64<<10, 3); err != nil {
		t.Fatal(err)
	}
	if _, err := n.Import(t.Context(), node.ImportRequest{Path: p, Alias: "tiny", Serve: true}); err != nil {
		t.Fatal(err)
	}
	s, err := New(n)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s, n, fake
}

func do(t *testing.T, s *Server, method, path, body string, hdr map[string]string) (*http.Response, string) {
	t.Helper()
	var rd io.Reader
	if body != "" {
		rd = strings.NewReader(body)
	}
	req, err := http.NewRequest(method, "http://"+s.Addr()+path, rd)
	if err != nil {
		t.Fatal(err)
	}
	if method == "POST" {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range hdr {
		if k == "Host" {
			req.Host = v
		} else {
			req.Header.Set(k, v)
		}
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp, string(b)
}

const chatReq = `{"model":"tiny","max_tokens":3,"messages":[{"role":"user","content":"hi"}]}`

func TestChatAndHeaders(t *testing.T) {
	s, _, _ := startNode(t, nil)
	resp, body := do(t, s, "POST", "/v1/chat/completions", chatReq, nil)
	if resp.StatusCode != 200 || !strings.Contains(body, "tok0 tok1 tok2") {
		t.Fatalf("%d %s", resp.StatusCode, body)
	}
	if resp.Header.Get("X-PIEDPEER-Served-By") != "local" || !manifest.ValidID(resp.Header.Get("X-PIEDPEER-Model-ID")) {
		t.Fatalf("headers: %v", resp.Header)
	}
	resp, body = do(t, s, "GET", "/v1/models", "", nil)
	if resp.StatusCode != 200 || !strings.Contains(body, `"id":"tiny"`) {
		t.Fatalf("models: %s", body)
	}
	resp, body = do(t, s, "POST", "/v1/chat/completions", `{"model":"nope","messages":[]}`, nil)
	var e struct {
		Error struct{ Message, Code string }
	}
	_ = json.Unmarshal([]byte(body), &e)
	if resp.StatusCode != 404 || e.Error.Code != "model_not_found" || e.Error.Message == "" {
		t.Fatalf("unknown model: %d %s", resp.StatusCode, body)
	}
	resp, _ = do(t, s, "POST", "/v1/embeddings", `{"model":"tiny","input":"x"}`, nil)
	if resp.StatusCode != 200 {
		t.Fatalf("embeddings: %d", resp.StatusCode)
	}
}

// A web page open in the user's browser must not be able to use the node.
func TestBrowserAttacksAreRefused(t *testing.T) {
	s, _, fake := startNode(t, nil)
	cases := []struct {
		name string
		hdr  map[string]string
		ct   string
	}{
		{"cross-site Origin", map[string]string{"Origin": "https://evil.example"}, ""},
		{"null Origin (sandboxed frame)", map[string]string{"Origin": "null"}, ""},
		{"Sec-Fetch-Site", map[string]string{"Sec-Fetch-Site": "cross-site"}, ""},
		{"DNS rebinding Host", map[string]string{"Host": "evil.example:8742"}, ""},
		{"form post without preflight", nil, "text/plain"},
		{"form-encoded", nil, "application/x-www-form-urlencoded"},
	}
	for _, c := range cases {
		req, _ := http.NewRequest("POST", "http://"+s.Addr()+"/v1/chat/completions", strings.NewReader(chatReq))
		req.Header.Set("Content-Type", "application/json")
		if c.ct != "" {
			req.Header.Set("Content-Type", c.ct)
		}
		for k, v := range c.hdr {
			if k == "Host" {
				req.Host = v
			} else {
				req.Header.Set(k, v)
			}
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != 403 && resp.StatusCode != 415 {
			t.Errorf("%s: got HTTP %d, want it refused", c.name, resp.StatusCode)
		}
		if resp.Header.Get("Access-Control-Allow-Origin") != "" {
			t.Errorf("%s: CORS header present", c.name)
		}
	}
	if fake.Completed.Load() != 0 {
		t.Fatalf("a refused request still reached the engine (%d completions)", fake.Completed.Load())
	}
	// A page served from localhost itself (a local web UI) is allowed.
	resp, _ := do(t, s, "POST", "/v1/chat/completions", chatReq, map[string]string{"Origin": "http://localhost:3000"})
	if resp.StatusCode != 200 {
		t.Fatalf("local origin refused: %d", resp.StatusCode)
	}
}

func TestAdminNeedsToken(t *testing.T) {
	s, n, _ := startNode(t, nil)
	for _, tok := range []string{"", "wrong"} {
		resp, _ := do(t, s, "GET", "/admin/status", "", map[string]string{"Authorization": "Bearer " + tok})
		if resp.StatusCode != 401 {
			t.Fatalf("admin with token %q: HTTP %d", tok, resp.StatusCode)
		}
	}
	tok, err := AdminToken(n.Cfg.DataDir)
	if err != nil {
		t.Fatal(err)
	}
	resp, body := do(t, s, "GET", "/admin/status", "", map[string]string{"Authorization": "Bearer " + tok})
	if resp.StatusCode != 200 || !strings.Contains(body, n.ID.ID.String()) {
		t.Fatalf("admin with the right token: %d %s", resp.StatusCode, body)
	}
}

func TestAPIKey(t *testing.T) {
	s, _, _ := startNode(t, func(c *config.Config) { c.API.APIKey = "sekrit" })
	resp, _ := do(t, s, "POST", "/v1/chat/completions", chatReq, nil)
	if resp.StatusCode != 401 {
		t.Fatalf("without key: %d", resp.StatusCode)
	}
	resp, _ = do(t, s, "POST", "/v1/chat/completions", chatReq, map[string]string{"Authorization": "Bearer sekrit"})
	if resp.StatusCode != 200 {
		t.Fatalf("with key: %d", resp.StatusCode)
	}
}

func TestNonLoopbackListenRequiresKey(t *testing.T) {
	c := config.Default()
	c.API.Listen = "0.0.0.0:8742"
	if err := c.Validate(); err == nil {
		t.Fatal("config accepted a public listen address without an API key")
	}
	c.API.APIKey = "k"
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestStreamingAndClientDisconnectCancels(t *testing.T) {
	s, _, fake := startNode(t, nil)
	req, _ := http.NewRequest("POST", "http://"+s.Addr()+"/v1/chat/completions",
		strings.NewReader(`{"model":"tiny","stream":true,"max_tokens":5000,"messages":[]}`))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("content type %q", ct)
	}
	r := bufio.NewReader(resp.Body)
	first := time.Now()
	for i := 0; i < 6; i++ {
		line, err := r.ReadString('\n')
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 && !strings.HasPrefix(line, "data: {") {
			t.Fatalf("first line: %q", line)
		}
	}
	if time.Since(first) > 2*time.Second {
		t.Fatal("tokens are not flushed as they are generated")
	}
	resp.Body.Close() // the client walks away
	deadline := time.Now().Add(3 * time.Second)
	for fake.Active.Load() != 0 {
		if time.Now().After(deadline) {
			t.Fatal("generation kept running after the client disconnected")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if fake.Cancelled.Load() != 1 {
		t.Fatalf("cancelled = %d", fake.Cancelled.Load())
	}
}

func TestOversizedRequestRefused(t *testing.T) {
	s, _, _ := startNode(t, func(c *config.Config) { c.Limits.MaxRequestBytes = 1024 })
	big := `{"model":"tiny","messages":[{"role":"user","content":"` + strings.Repeat("x", 4096) + `"}]}`
	resp, _ := do(t, s, "POST", "/v1/chat/completions", big, nil)
	if resp.StatusCode != 413 {
		t.Fatalf("got %d, want 413", resp.StatusCode)
	}
}
