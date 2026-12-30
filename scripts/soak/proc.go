package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// Proc is one process the harness started and may stop.
type Proc struct {
	Name string
	mu   sync.Mutex
	cmd  *exec.Cmd
	pid  int
	seg  int // number of this start, from 1
	t    time.Time
	done chan struct{} // closed when the process has exited
	code int
	// expected is set before the harness stops the process itself.
	expected bool
	logPath  string
}

func (p *Proc) snapshot() (pid, seg int, started time.Time, alive bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.cmd == nil {
		return 0, p.seg, p.t, false
	}
	select {
	case <-p.done:
		return p.pid, p.seg, p.t, false
	default:
	}
	return p.pid, p.seg, p.t, true
}

// Person is one node and the person who uses it.
type Person struct {
	h         *Harness
	Idx       int
	Name      string
	Private   bool // cannot be dialled: reached through the relay only
	Server    bool // imports the model and serves it
	LongLived bool // never stopped during the run
	Late      bool // joins later in the run
	apiPort   int
	p2pPort   int
	dir       string
	proc      Proc

	act sync.Mutex // held for one action of the person, and for a stop or start

	mu           sync.Mutex
	up           bool
	upSince      time.Time
	ups          []span // times the API was up
	token        string
	client       *http.Client
	peerID       string
	started      bool // has been started at least once
	removed      bool // removed from the first group by its owner
	serving      bool
	servingSince time.Time
	paused       bool
	groupPaused  bool
	hasModel     bool
	pulls        int
	rms          int
	llamaPID     int
	pauseKind    string
	seenIDs      map[string]map[string]bool // conversation key -> note IDs seen with a harness marker
}

func (p *Person) api() string { return "http://127.0.0.1:" + strconv.Itoa(p.apiPort) }

func (p *Person) isUp() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.up
}

func (p *Person) env() []string {
	var env []string
	for _, e := range os.Environ() {
		if !strings.HasPrefix(e, "PIEDPEER_") {
			env = append(env, e)
		}
	}
	env = append(env, "PIEDPEER_API_LISTEN=127.0.0.1:"+strconv.Itoa(p.apiPort), "PIEDPEER_MDNS=false", "PIEDPEER_NODE_NAME="+p.Name)
	if p.Private {
		env = append(env, "PIEDPEER_P2P_LISTEN=", "PIEDPEER_P2P_REACHABILITY=private")
	} else {
		env = append(env, fmt.Sprintf("PIEDPEER_P2P_LISTEN=/ip4/127.0.0.1/tcp/%d,/ip4/127.0.0.1/udp/%d/quic-v1", p.p2pPort, p.p2pPort))
	}
	return env
}

func portFree(port int) error {
	l, err := net.Listen("tcp", "127.0.0.1:"+strconv.Itoa(port))
	if err != nil {
		return err
	}
	l.Close()
	u, err := net.ListenPacket("udp", "127.0.0.1:"+strconv.Itoa(port))
	if err != nil {
		return err
	}
	u.Close()
	return nil
}

// spawn starts a process with its output in a log file of its own.
func (h *Harness) spawn(p *Proc, env []string, args ...string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.seg++
	p.logPath = filepath.Join(h.out, "logs", fmt.Sprintf("%s.%d.log", p.Name, p.seg))
	lf, err := os.OpenFile(p.logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	cmd := exec.Command(h.bin, args...)
	cmd.Env = env
	cmd.Stdout, cmd.Stderr = lf, lf
	// A process group of its own: a Ctrl-C in the terminal reaches the
	// harness only, which then stops each process in order.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		lf.Close()
		return err
	}
	lf.Close()
	p.cmd, p.pid, p.t, p.expected, p.code = cmd, cmd.Process.Pid, time.Now(), false, 0
	p.done = make(chan struct{})
	h.allPIDs.Store(p.pid, p.Name)
	fmt.Fprintf(h.pidF, "%s start %s seg=%d pid=%d\n", time.Now().Format(time.RFC3339), p.Name, p.seg, p.pid)
	done, pid, seg := p.done, p.pid, p.seg
	go func() {
		err := cmd.Wait()
		code := 0
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			code = ee.ExitCode()
			if ws, ok := ee.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
				code = -int(ws.Signal())
			}
		}
		p.mu.Lock()
		p.code = code
		exp := p.expected
		p.mu.Unlock()
		fmt.Fprintf(h.pidF, "%s exit  %s seg=%d pid=%d code=%d expected=%v\n", time.Now().Format(time.RFC3339), p.Name, seg, pid, code, exp)
		close(done)
		if !exp {
			h.fail("unexpected_exit", p.Name, fmt.Sprintf("process %d (start %d) exited with code %d", pid, seg, code),
				map[string]any{"log": p.logPath, "last_lines": tailFile(p.logPath, 25)})
		}
	}()
	return nil
}

func tailFile(path string, n int) []string {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	if len(b) > 64<<10 {
		b = b[len(b)-64<<10:]
	}
	lines := strings.Split(strings.TrimRight(string(b), "\n"), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return lines
}

func pidAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	return syscall.Kill(pid, 0) == nil
}

// stopProc ends a process the harness started: SIGTERM (or SIGKILL), and
// SIGKILL after 20 s. It returns how long the process took to exit.
func (h *Harness) stopProc(p *Proc, kill bool) (time.Duration, bool) {
	p.mu.Lock()
	cmd, done := p.cmd, p.done
	p.expected = true
	p.mu.Unlock()
	if cmd == nil {
		return 0, true
	}
	select {
	case <-done:
		return 0, true
	default:
	}
	t := time.Now()
	sig := syscall.SIGTERM
	if kill {
		sig = syscall.SIGKILL
	}
	_ = cmd.Process.Signal(sig)
	select {
	case <-done:
		return time.Since(t), true
	case <-time.After(20 * time.Second):
	}
	_ = cmd.Process.Kill()
	<-done
	return time.Since(t), false
}

// llamaChildren returns the engine processes whose parent is pid.
func llamaChildren(pid int) []int {
	out, err := exec.Command("ps", "-axo", "pid=,ppid=,comm=").Output()
	if err != nil {
		return nil
	}
	var kids []int
	for _, line := range strings.Split(string(out), "\n") {
		f := strings.Fields(line)
		if len(f) < 3 {
			continue
		}
		if pp, _ := strconv.Atoi(f[1]); pp == pid && strings.Contains(f[2], "llama-server") {
			k, _ := strconv.Atoi(f[0])
			kids = append(kids, k)
		}
	}
	return kids
}

func procComm(pid int) string {
	out, _ := exec.Command("ps", "-o", "comm=", "-p", strconv.Itoa(pid)).Output()
	return strings.TrimSpace(string(out))
}

// start runs the person's node and waits for its API.
func (p *Person) start() error {
	h := p.h
	if err := h.spawn(&p.proc, p.env(), "--data-dir", p.dir, "run"); err != nil {
		return err
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		if _, _, _, alive := p.proc.snapshot(); !alive {
			return fmt.Errorf("%s exited while starting", p.Name)
		}
		c, cancel := context.WithTimeout(context.Background(), time.Second)
		req, _ := http.NewRequestWithContext(c, "GET", p.api()+"/health", nil)
		resp, err := http.DefaultClient.Do(req)
		cancel()
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == 200 {
				break
			}
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%s: API not up after 30 s", p.Name)
		}
		time.Sleep(100 * time.Millisecond)
	}
	tok, err := os.ReadFile(filepath.Join(p.dir, "admin.token"))
	if err != nil {
		return err
	}
	p.mu.Lock()
	p.token = strings.TrimSpace(string(tok))
	p.client = &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 8, IdleConnTimeout: 30 * time.Second}}
	p.up, p.upSince, p.started = true, time.Now(), true
	p.ups = append(p.ups, span{from: p.upSince})
	p.mu.Unlock()
	return nil
}

// markDown notes that the node is going away now.
func (p *Person) markDown() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.up {
		p.up = false
		p.ups[len(p.ups)-1].to = time.Now()
	}
	p.serving = false
	if p.client != nil {
		p.client.CloseIdleConnections()
	}
}

// stop closes the node as a person closes the app (SIGTERM), or as a crash
// (SIGKILL), and looks for an engine process that outlived it.
func (p *Person) stop(kill bool) {
	h := p.h
	pid, _, _, alive := p.proc.snapshot()
	if !alive {
		p.markDown()
		return
	}
	kids := llamaChildren(pid)
	p.markDown()
	t := time.Now()
	took, clean := h.stopProc(&p.proc, kill)
	kind := "stop_sigterm"
	if kill {
		kind = "crash_sigkill"
	}
	a := Action{Actor: p.Name, Kind: kind, Result: "ok", DurMs: float64(took.Milliseconds())}
	if !clean {
		a.Result = "slow"
		h.fail("slow_stop", p.Name, fmt.Sprintf("the node did not exit within 20 s of SIGTERM (pid %d); it was killed", pid), nil)
	}
	time.Sleep(1500 * time.Millisecond)
	for _, k := range kids {
		if pidAlive(k) && strings.Contains(procComm(k), "llama-server") {
			a.Detail = fmt.Sprintf("engine process %d outlived the node", k)
			// Reported first, then stopped: the harness started it.
			if !kill {
				h.fail("engine_orphan_after_clean_stop", p.Name, fmt.Sprintf("llama-server %d still ran 1.5 s after the node exited on SIGTERM", k), nil)
			} else {
				h.fail("engine_orphan_after_kill", p.Name, fmt.Sprintf("engine process %d outlived the killed node: llama-server still ran 1.5 s after SIGKILL of the node", k), nil)
			}
			_ = syscall.Kill(k, syscall.SIGTERM)
			time.Sleep(time.Second)
			if pidAlive(k) && strings.Contains(procComm(k), "llama-server") {
				_ = syscall.Kill(k, syscall.SIGKILL)
			}
		}
	}
	h.logAction(a, t)
}

// cli runs the node's command line for this person, as the person would.
func (p *Person) cli(timeout time.Duration, stdin string, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, p.h.bin, append([]string{"--data-dir", p.dir}, args...)...)
	cmd.Env = p.env()
	if stdin != "" {
		cmd.Stdin = strings.NewReader(stdin)
	}
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	err := cmd.Run()
	return out.String(), err
}

// apiErr is an answer of the node that is not 200.
type apiErr struct {
	Status int
	Code   string
	Msg    string
}

func (e *apiErr) Error() string { return fmt.Sprintf("HTTP %d %s: %s", e.Status, e.Code, e.Msg) }

func decodeErr(status int, body []byte) *apiErr {
	var e struct {
		Error struct {
			Message string `json:"message"`
			Code    string `json:"code"`
		} `json:"error"`
	}
	_ = json.Unmarshal(body, &e)
	return &apiErr{Status: status, Code: e.Error.Code, Msg: clip(e.Error.Message, 300)}
}

func clip(s string, n int) string {
	if len(s) > n {
		return s[:n] + "…"
	}
	return s
}

// admin calls the node's admin API with the token of its data directory.
func (p *Person) admin(timeout time.Duration, method, path string, in, out any) error {
	p.mu.Lock()
	tok, cl := p.token, p.client
	p.mu.Unlock()
	if cl == nil {
		return errors.New("node not started")
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	var body io.Reader
	if in != nil {
		b, _ := json.Marshal(in)
		body = bytes.NewReader(b)
	} else if method == "POST" {
		body = strings.NewReader("{}")
	}
	req, err := http.NewRequestWithContext(ctx, method, p.api()+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	if method == "POST" {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := cl.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode != 200 {
		return decodeErr(resp.StatusCode, b)
	}
	if out != nil {
		return json.Unmarshal(b, out)
	}
	return nil
}

// Status is the part of GET /admin/status the harness reads.
type Status struct {
	Name   string `json:"name"`
	PeerID string `json:"peer_id"`
	Paused bool   `json:"paused"`
	Groups []struct {
		ID      string `json:"group_id"`
		Name    string `json:"name"`
		Owned   bool   `json:"owned"`
		Online  int    `json:"online"`
		Active  int    `json:"active"`
		Unread  int    `json:"unread_notes"`
		Members []struct {
			ID        string `json:"peer_id"`
			Name      string `json:"name"`
			Connected bool   `json:"connected"`
			Relayed   bool   `json:"relayed"`
			Self      bool   `json:"self"`
		} `json:"members"`
		Settings struct {
			Paused bool `json:"paused"`
		} `json:"settings"`
	} `json:"groups"`
	Ended []struct {
		ID     string `json:"group_id"`
		Closed bool   `json:"closed"`
	} `json:"ended"`
	Relays []struct {
		Connected bool `json:"Connected"`
		Reserved  bool `json:"Reserved"`
	} `json:"relays"`
	Unread int `json:"unread_notes"`
}

// ModelView is the part of GET /admin/models the harness reads.
type ModelView struct {
	ID        string   `json:"model_id"`
	Names     []string `json:"names"`
	Where     string   `json:"where"`
	Complete  bool     `json:"complete"`
	Serving   bool     `json:"serving"`
	FreeSlots int      `json:"free_slots"`
	State     string   `json:"state"`
}

func (p *Person) status() (*Status, error) {
	var s Status
	err := p.admin(10*time.Second, "GET", "/admin/status", nil, &s)
	return &s, err
}

func (p *Person) models() ([]ModelView, error) {
	var v []ModelView
	err := p.admin(15*time.Second, "GET", "/admin/models", nil, &v)
	return v, err
}

// localModel returns this node's own copy of the model, if it has one.
func (p *Person) localModel() (*ModelView, error) {
	vs, err := p.models()
	if err != nil {
		return nil, err
	}
	for i := range vs {
		if vs[i].Where == "local" {
			return &vs[i], nil
		}
	}
	return nil, nil
}

var relayAddrRe = regexp.MustCompile(`/ip4/[^ \n]*/p2p/[A-Za-z0-9]+`)

// startRelay runs the relay server and reads its addresses from its output.
func (h *Harness) startRelay() error {
	dir := filepath.Join(h.out, "nodes", "relay")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	// Every node of this run has the address 127.0.0.1, so the relay's
	// limit of 16 reserved places for one address is raised. Everything
	// else is the relay's default.
	if err := os.WriteFile(filepath.Join(dir, "config.toml"), []byte("[relay]\nmax_reservations_per_ip = 64\n"), 0o600); err != nil {
		return err
	}
	port := h.basePort + 100
	if err := portFree(port); err != nil {
		return fmt.Errorf("relay port %d: %w", port, err)
	}
	h.relay = &Proc{Name: "relay"}
	var env []string
	for _, e := range os.Environ() {
		if !strings.HasPrefix(e, "PIEDPEER_") {
			env = append(env, e)
		}
	}
	env = append(env, fmt.Sprintf("PIEDPEER_P2P_LISTEN=/ip4/127.0.0.1/tcp/%d,/ip4/127.0.0.1/udp/%d/quic-v1", port, port), "PIEDPEER_MDNS=false")
	if err := h.spawn(h.relay, env, "--data-dir", dir, "relay"); err != nil {
		return err
	}
	for i := 0; i < 100; i++ {
		b, _ := os.ReadFile(h.relay.logPath)
		if ad := relayAddrRe.FindAllString(string(b), -1); len(ad) > 0 && strings.Contains(string(b), "passes encrypted traffic") {
			h.relayAd = ad
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	return errors.New("the relay printed no address within 10 s")
}

// relayAllow puts a group owner on the relay's list, as the relay's
// operator does with "relay allow": a relay serves only the groups it was
// told. The running relay reads its list every 3 seconds; this waits for
// that, so that the owner's node is not refused once before it is served.
func (h *Harness) relayAllow(ownerID string) error {
	dir := filepath.Join(h.out, "nodes", "relay")
	out, err := exec.Command(h.bin, "--data-dir", dir, "relay", "allow", ownerID).CombinedOutput()
	if err != nil {
		return fmt.Errorf("relay allow: %s", out)
	}
	if strings.Contains(string(out), "Added:") {
		time.Sleep(4 * time.Second)
	}
	return nil
}

// killAll stops every process the harness started, at once.
func (h *Harness) killAll() {
	h.allPIDs.Range(func(k, v any) bool {
		pid := k.(int)
		if pidAlive(pid) {
			c := procComm(pid)
			if strings.Contains(c, "piedpeer") || strings.Contains(c, "llama-server") {
				_ = syscall.Kill(pid, syscall.SIGKILL)
			}
		}
		return true
	})
}
