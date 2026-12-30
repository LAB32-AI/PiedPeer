package api

import (
	"crypto/rand"
	"crypto/subtle"
	"embed"
	"encoding/hex"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/LAB32-AI/PiedPeer/internal/app"
)

// The web UI is a few static files compiled into the binary. They hold no
// secrets and load nothing from the network.
//
//go:embed ui
var uiFS embed.FS

// Content types are fixed here because some systems (Windows registry) map
// .js to text/plain, which browsers refuse to run.
var uiFiles = map[string]string{
	"index.html": "text/html; charset=utf-8",
	"app.css":    "text/css; charset=utf-8",
	"app.js":     "text/javascript; charset=utf-8",
	"chat.js":    "text/javascript; charset=utf-8",
	"icons.js":   "text/javascript; charset=utf-8",
	"stats.js":   "text/javascript; charset=utf-8",
	"notes.js":   "text/javascript; charset=utf-8",
	"groups.js":  "text/javascript; charset=utf-8",
	"md.js":      "text/javascript; charset=utf-8",
	"icon.svg":   "image/svg+xml",

	"fonts/bricolage-grotesque-latin.woff2": "font/woff2",
	"fonts/inter-tight-latin.woff2":         "font/woff2",
	"fonts/jetbrains-mono-latin.woff2":      "font/woff2",
}

// uiCSP lets the page load only its own files: no inline script, no other
// host, no framing. Text from peers is also never inserted as HTML. Pictures
// may come from the page's own files or be carried inline (data:), which is
// how a picture the user attached to a chat is shown; no picture is ever
// fetched from another host.
const uiCSP = "default-src 'none'; script-src 'self'; style-src 'self'; font-src 'self'; img-src 'self' data:; " +
	"connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'"

const (
	uiCodeTTL     = 2 * time.Minute
	uiMaxCodes    = 8
	uiMaxSessions = 8
	// A session ends after a day even if the node keeps running.
	uiSessionTTL = 24 * time.Hour
)

// uiAuth lets a browser sign in without the admin token ever being in a
// URL: the CLI asks the node for a short-lived, single-use code, the page
// trades it for a session token that lives until the node stops.
type uiAuth struct {
	mu       sync.Mutex
	codes    map[string]time.Time // code -> expiry
	sessions map[string]time.Time // token -> created
}

func randomHex(n int) (string, error) {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

// NewUICode returns a code that signs one browser in, once.
func (s *Server) NewUICode() (string, error) {
	code, err := randomHex(16)
	if err != nil {
		return "", err
	}
	a := &s.ui
	a.mu.Lock()
	defer a.mu.Unlock()
	now := time.Now()
	for c, exp := range a.codes {
		if now.After(exp) {
			delete(a.codes, c)
		}
	}
	if len(a.codes) >= uiMaxCodes {
		a.codes = map[string]time.Time{}
	}
	if a.codes == nil {
		a.codes = map[string]time.Time{}
	}
	a.codes[code] = now.Add(uiCodeTTL)
	return code, nil
}

// redeem trades a code for a session token. A code works once.
func (a *uiAuth) redeem(code string) (string, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	found := false
	for c, exp := range a.codes {
		if subtle.ConstantTimeCompare([]byte(c), []byte(code)) == 1 {
			delete(a.codes, c)
			found = time.Now().Before(exp)
			break
		}
	}
	if !found {
		return "", false
	}
	tok, err := randomHex(24)
	if err != nil {
		return "", false
	}
	if a.sessions == nil {
		a.sessions = map[string]time.Time{}
	}
	if len(a.sessions) >= uiMaxSessions {
		oldest, at := "", time.Now()
		for t, c := range a.sessions {
			if c.Before(at) {
				oldest, at = t, c
			}
		}
		delete(a.sessions, oldest)
	}
	a.sessions[tok] = time.Now()
	return tok, true
}

func (a *uiAuth) valid(tok string) bool {
	if tok == "" {
		return false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	ok := false
	for t, created := range a.sessions {
		if time.Since(created) > uiSessionTTL {
			delete(a.sessions, t)
			continue
		}
		if subtle.ConstantTimeCompare([]byte(t), []byte(tok)) == 1 {
			ok = true
		}
	}
	return ok
}

func (a *uiAuth) drop(tok string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.sessions, tok)
}

// isUIPath reports paths that are served without a credential: the static
// page and the sign-in call, whose credential is the code in its body.
func isUIPath(p string) bool {
	return p == "/" || p == "/ui" || strings.HasPrefix(p, "/ui/")
}

func (s *Server) uiRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/ui/", http.StatusFound)
	})
	mux.HandleFunc("GET /ui", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/ui/", http.StatusFound)
	})
	mux.HandleFunc("GET /ui/{file...}", func(w http.ResponseWriter, r *http.Request) {
		name := r.PathValue("file")
		if name == "" {
			name = "index.html"
		}
		ct, ok := uiFiles[name]
		if !ok {
			writeError(w, 404, "not_found", "no such page")
			return
		}
		b, err := uiFS.ReadFile("ui/" + name)
		if err != nil {
			writeError(w, 404, "not_found", "no such page")
			return
		}
		h := w.Header()
		h.Set("Content-Type", ct)
		h.Set("Content-Security-Policy", uiCSP)
		h.Set("Referrer-Policy", "no-referrer")
		h.Set("X-Frame-Options", "DENY")
		h.Set("Cache-Control", "no-store")
		_, _ = w.Write(b)
	})
	// What the page needs to know before it is signed in. No secrets.
	mux.HandleFunc("GET /ui/config.json", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		writeJSON(w, 200, map[string]string{"name": app.Name, "version": app.Version, "header_prefix": app.HeaderPrefix})
	})
	mux.HandleFunc("POST /ui/login", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Code string `json:"code"`
		}
		if !readJSON(w, r, &req) {
			return
		}
		tok, ok := s.ui.redeem(req.Code)
		if !ok {
			writeError(w, 401, "bad_code", "this sign-in link was already used or is older than two minutes")
			return
		}
		s.N.Log.Info("web UI session opened")
		w.Header().Set("Cache-Control", "no-store")
		writeJSON(w, 200, map[string]string{"token": tok})
	})
	mux.HandleFunc("POST /admin/ui/code", func(w http.ResponseWriter, r *http.Request) {
		code, err := s.NewUICode()
		if fail(w, err) {
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		writeJSON(w, 200, map[string]string{"code": code})
	})
	mux.HandleFunc("POST /admin/ui/logout", func(w http.ResponseWriter, r *http.Request) {
		s.ui.drop(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
		writeJSON(w, 200, map[string]bool{"ok": true})
	})
	mux.HandleFunc("GET /admin/files", s.listFiles)
}

type fileEntry struct {
	Name string `json:"name"`
	Dir  bool   `json:"dir"`
	Size int64  `json:"size,omitempty"`
}

const maxFileEntries = 1000

// listFiles lets the page pick a model file, because a browser cannot give
// a local path. It shows folders and .gguf files only, never file contents.
func (s *Server) listFiles(w http.ResponseWriter, r *http.Request) {
	dir := r.URL.Query().Get("dir")
	if dir == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			home = string(filepath.Separator)
		}
		dir = home
	}
	if len(dir) > 4096 || !filepath.IsAbs(dir) {
		writeError(w, 400, "bad_path", "the folder must be a full path")
		return
	}
	dir = filepath.Clean(dir)
	list, err := os.ReadDir(dir)
	if err != nil {
		writeError(w, 400, "unreadable", "cannot open this folder")
		return
	}
	entries := []fileEntry{}
	truncated := false
	for _, e := range list {
		name := e.Name()
		if strings.HasPrefix(name, ".") {
			continue
		}
		// Stat follows links, so a linked models folder still shows up.
		fi, err := os.Stat(filepath.Join(dir, name))
		if err != nil {
			continue
		}
		switch {
		case fi.IsDir():
			entries = append(entries, fileEntry{Name: name, Dir: true})
		case fi.Mode().IsRegular() && strings.EqualFold(filepath.Ext(name), ".gguf"):
			entries = append(entries, fileEntry{Name: name, Size: fi.Size()})
		}
		if len(entries) >= maxFileEntries {
			truncated = true
			break
		}
	}
	sort.SliceStable(entries, func(i, j int) bool {
		if entries[i].Dir != entries[j].Dir {
			return entries[i].Dir
		}
		return strings.ToLower(entries[i].Name) < strings.ToLower(entries[j].Name)
	})
	parent := filepath.Dir(dir)
	if parent == dir {
		parent = ""
	}
	writeJSON(w, 200, map[string]any{"dir": dir, "parent": parent, "sep": string(filepath.Separator),
		"entries": entries, "truncated": truncated})
}
