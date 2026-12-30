package engine

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// Llama runs llama-server (llama.cpp) as a child process bound to loopback,
// restarts it after a crash, and forwards requests to it.
type Llama struct {
	Binary    string // path to llama-server; looked up on PATH if empty
	ModelPath string
	Alias     string // name the engine reports; we use the ModelID so the host's file path never leaks
	Parallel  int
	Context   int
	GPULayers string
	ExtraArgs []string
	Sandbox   bool
	Log       *slog.Logger
	// RunDir is a directory of the node's data directory in which every
	// engine process is written down while it runs, so that a later start
	// of the node finds one that was left (orphan.go). Empty: not written.
	RunDir string

	// StartTimeout bounds model loading. Zero means 5 minutes.
	StartTimeout time.Duration

	// MemoryLimit bounds the resident memory of the engine process, in
	// bytes: above it the process is stopped and not started again (see
	// memory.go). Zero means the limit derived from the model file
	// (memoryLimitFor); negative means no limit.
	MemoryLimit int64
	// OnMemoryLimit, if set, is called each time the process was stopped
	// for its memory. serving: the model was answering, and the engine is
	// started again; else it was being loaded, and the engine stays
	// stopped.
	OnMemoryLimit func(err error, serving bool)
	// BeforeMemoryStop, if set, is called just before the process is
	// stopped for its memory while the model was answering: the stop
	// fails every request the engine works on, and the engine's owner
	// may want to know which those were. It must return at once.
	BeforeMemoryStop func()

	mu       sync.Mutex
	cmd      *exec.Cmd
	exited   chan struct{}
	http     *HTTP
	ready    atomic.Bool
	stopping atomic.Bool
	restarts atomic.Int64
	version  string
	tail     *tailBuffer
	supDone  chan struct{}
	limitErr error // why the process was stopped for its memory
	// limitTold is closed when OnMemoryLimit has returned: a Start that
	// fails for the limit returns after the engine's owner was told.
	limitTold chan struct{}
	memHit    atomic.Bool   // the process was stopped for its memory while it answered
	request   chan struct{} // tells watchMemory that a request was given to the engine
}

func (l *Llama) log() *slog.Logger {
	if l.Log != nil {
		return l.Log
	}
	return slog.Default()
}

// trusted is the look at the engine program before it is started
// (TrustedPath). A variable so that a test can stand in for it.
var trusted = TrustedPath

// binary returns the engine program to start: the one the config file
// names, as it is, or the first llama-server on the PATH. Either is
// started only when nobody but this user or root could have put another
// program in its place: the same check a service install makes, made
// again here, each time.
func (l *Llama) binary() (string, error) {
	p := l.Binary
	if p == "" {
		found, err := exec.LookPath("llama-server")
		if err != nil {
			return "", errors.New("llama-server not found on PATH; install llama.cpp (macOS: brew install llama.cpp) or set engine.llama_server_path")
		}
		if p, err = filepath.Abs(found); err != nil {
			return "", err
		}
	} else if st, err := os.Stat(p); err != nil || st.IsDir() {
		// A named file that is gone is said plainly (an upgrade of
		// llama.cpp moves it); no other engine is looked for.
		return "", fmt.Errorf("the engine named in the config file (engine.llama_server_path = %s) is not there; an upgrade of llama.cpp may have moved it. Run \"service install\" (or \"setup\") again to find it, or correct the path", p)
	}
	return checkedEngine(p)
}

// checkedEngine makes the check and returns the file to start: the real
// one, every link followed, so that what is started is what was checked.
func checkedEngine(p string) (string, error) {
	real, err := trusted(p, os.Getuid())
	if err != nil {
		return "", fmt.Errorf("the engine %s is not started: %w", p, err)
	}
	return real, nil
}

var versionRe = regexp.MustCompile(`version:\s*(\S+)\s*\(build\s*(\d+)`)

func (l *Llama) Start(ctx context.Context) error {
	if err := checkExtraArgs(l.ExtraArgs); err != nil {
		return err
	}
	bin, err := l.binary()
	if err != nil {
		return err
	}
	if out, err := exec.CommandContext(ctx, bin, "--version").CombinedOutput(); err == nil {
		if m := versionRe.FindSubmatch(out); m != nil {
			// Capabilities reads it from other goroutines.
			l.mu.Lock()
			l.version = string(m[1]) + "-b" + string(m[2])
			l.mu.Unlock()
		}
	}
	l.stopping.Store(false)
	l.mu.Lock()
	l.limitErr = nil
	l.mu.Unlock()
	if err := l.launch(bin); err != nil {
		return err
	}
	if err := l.waitReady(ctx); err != nil {
		if errors.Is(err, ErrMemoryLimit) {
			// Start returns after the engine's owner was told. Only here:
			// the supervisor uses waitReady too, and OnMemoryLimit may
			// call Stop, which waits for the supervisor.
			l.mu.Lock()
			told := l.limitTold
			l.mu.Unlock()
			<-told
		}
		_ = l.Stop()
		return err
	}
	done := make(chan struct{})
	l.mu.Lock()
	l.supDone = done
	l.mu.Unlock()
	go l.supervise(bin, done)
	return nil
}

// engineEnv is the environment llama-server is started with: the node's
// own (base) without the variables llama-server reads as options, and
// then the ones the node sets itself.
//
// llama-server takes every option from a variable named LLAMA_ARG_... as
// well as from its arguments. With LLAMA_ARG_TOOLS=all in the shell the
// node was started from, build 12359 came up with its server tools on
// (exec_shell_command, write_file); a serving node never executes tools
// for a remote user. So no LLAMA_ARG_ variable of the owner's shell
// reaches the engine: what the owner wants to set goes into
// engine.extra_args, where checkExtraArgs sees it. The two other
// variables `llama-server --help` of that build names for an option are
// dropped too: LLAMA_API_KEY (the node sets its own key) and HF_TOKEN (the
// engine runs with --offline and has no use for the owner's token).
//
// What the node sets:
//   - LLAMA_API_KEY: the key of this start.
//   - LLAMA_ARG_CACHE_RAM=0 switches off the engine's second prompt cache,
//     which keeps the state of earlier prompts in memory and puts the best
//     match back into a slot, whoever asked for it: with it, naming the
//     slot of a request ("id_slot") does not keep requesters apart. An
//     owner who sets --cache-ram in engine.extra_args switches it on again.
//   - LLAMA_ARG_AGENT=0 and LLAMA_ARG_UI_MCP_PROXY=0: the "off" of the
//     built-in tools and of the MCP proxy (both are off by default; with
//     the first, build 12359 lists no tools even with LLAMA_ARG_TOOLS=all).
//
// They are given in the environment because a build that does not know
// an option ignores it there and would not start with it in argv.
func engineEnv(base []string, key string) []string {
	env := make([]string, 0, len(base)+4)
	for _, kv := range base {
		name, _, _ := strings.Cut(kv, "=")
		if strings.HasPrefix(name, "LLAMA_ARG_") || name == "LLAMA_API_KEY" || name == "HF_TOKEN" {
			continue
		}
		env = append(env, kv)
	}
	return append(env, "LLAMA_API_KEY="+key, "LLAMA_ARG_CACHE_RAM=0", "LLAMA_ARG_AGENT=0", "LLAMA_ARG_UI_MCP_PROXY=0")
}

// deniedArgs are the arguments of llama-server that engine.extra_args
// must not hold: each switches on something a serving node never does for
// a remote user, or opens the engine to others. The list is exactly what
// `llama-server --help` of build 12359 shows; a flag of a later build is
// not in it.
var deniedArgs = map[string]string{
	"--tools":                       "built-in tools that run commands and read and write files",
	"--tools-runtime":               "built-in tools",
	"--allow-unauthenticated-tools": "built-in tools without a key",
	"--mcp-servers-config":          "MCP servers",
	"--mcp-servers-json":            "MCP servers",
	"-ag":                           "all built-in tools and the MCP proxy",
	"--agent":                       "all built-in tools and the MCP proxy",
	"--ui-mcp-proxy":                "the MCP proxy",
	"--webui-mcp-proxy":             "the MCP proxy",
	"--ui":                          "the engine's own web page",
	"--webui":                       "the engine's own web page",
	"--connect":                     "a tunnel from outside to the engine",
	"--connect-code":                "a tunnel from outside to the engine",
	"--media-path":                  "reading local files named in a request",
	"--media-allow-private-urls":    "fetching URLs in the owner's network named in a request",
}

// checkExtraArgs refuses engine.extra_args that hold one of deniedArgs.
func checkExtraArgs(args []string) error {
	for _, a := range args {
		name, _, _ := strings.Cut(a, "=")
		if what, bad := deniedArgs[name]; bad {
			return fmt.Errorf("engine: engine.extra_args holds %s, which switches on %s; a node that serves others does not start its engine with it", name, what)
		}
	}
	return nil
}

// launch starts the child process on a fresh loopback port with a fresh API key.
func (l *Llama) launch(bin string) error {
	// Looked at again right before every start, the first and each
	// restart: a file or folder that changed hands since is not run.
	bin, err := checkedEngine(bin)
	if err != nil {
		return err
	}
	port, err := freePort()
	if err != nil {
		return err
	}
	keyRaw := make([]byte, 24)
	if _, err := rand.Read(keyRaw); err != nil {
		return err
	}
	key := hex.EncodeToString(keyRaw)
	parallel := l.Parallel
	if parallel < 1 {
		parallel = 1
	}
	args := []string{
		"-m", l.ModelPath,
		"--host", "127.0.0.1",
		"--port", strconv.Itoa(port),
		"--no-webui",
		"--offline", // never download anything
		"-np", strconv.Itoa(parallel),
		"-a", l.Alias,
	}
	// llama-server divides -c between slots, so it is given for all of
	// them together. It is always given: without it the engine takes the
	// context length the file names for every slot, and what a file names
	// does not decide how much memory the engine takes (see memory.go).
	ctxTokens, limit := l.plan()
	args = append(args, "-c", strconv.Itoa(ctxTokens))
	if l.GPULayers != "" {
		args = append(args, "-ngl", l.GPULayers)
	}
	args = append(args, l.ExtraArgs...)

	name := bin
	if l.Sandbox {
		if wrapper, wargs, ok := sandboxWrap(filepath.Dir(l.ModelPath)); ok {
			args = append(append(wargs, bin), args...)
			name = wrapper
		} else {
			l.log().Warn("engine sandbox is not available on this OS; running llama-server unsandboxed", "os", runtime.GOOS)
		}
	}
	if limit > 0 {
		name, args = memWrap(name, args, limit)
	}
	cmd := exec.Command(name, args...)
	// The API key goes through the environment, not argv, so it is not
	// visible in the process list.
	cmd.Env = engineEnv(os.Environ(), key)
	tail := &tailBuffer{max: 40}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	cmd.Stderr = cmd.Stdout
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("engine: start llama-server: %w", err)
	}
	// From here on the process does not outlive this node (orphan.go).
	pid := cmd.Process.Pid
	release, err := startGuard(pid)
	if err != nil {
		l.log().Warn("no guard for the engine process: if this node is killed, its engine goes on running until the node is started again", "pid", pid, "err", err)
		release = func() {}
	}
	l.record(pid, bin, port)
	exited := make(chan struct{})
	go func() {
		// Engine output is kept only in a small in-memory ring for crash
		// diagnostics. It is never written to our log, because at higher
		// verbosity it can contain prompt text.
		sc := bufio.NewScanner(stdout)
		sc.Buffer(make([]byte, 64<<10), 1<<20)
		for sc.Scan() {
			tail.add(sc.Text())
		}
		_, _ = io.Copy(io.Discard, stdout)
		_ = cmd.Wait()
		release()
		l.unrecord(pid)
		close(exited)
	}()
	base := fmt.Sprintf("http://127.0.0.1:%d", port)
	l.mu.Lock()
	l.cmd, l.exited, l.tail = cmd, exited, tail
	l.http = &HTTP{BaseURL: base + "/v1", APIKey: key, HealthURL: base + "/health"}
	l.request = make(chan struct{}, 1)
	request := l.request
	l.mu.Unlock()
	if limit > 0 {
		go l.watchMemory(cmd.Process.Pid, exited, limit, request)
	}
	l.log().Info("engine process started", "pid", cmd.Process.Pid, "port", port)
	return nil
}

func (l *Llama) waitReady(ctx context.Context) error {
	timeout := l.StartTimeout
	if timeout == 0 {
		timeout = 5 * time.Minute
	}
	deadline := time.Now().Add(timeout)
	l.mu.Lock()
	h, exited, tail := l.http, l.exited, l.tail
	l.mu.Unlock()
	for {
		if err := h.Health(ctx); err == nil {
			l.ready.Store(true)
			return nil
		}
		select {
		case <-exited:
			l.mu.Lock()
			limitErr := l.limitErr
			l.mu.Unlock()
			if limitErr != nil {
				return limitErr
			}
			return fmt.Errorf("engine: llama-server exited during startup; last output:\n%s", tail.String())
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			return errors.New("engine: llama-server did not become ready in time")
		}
	}
}

// supervise restarts the child with exponential backoff when it dies.
func (l *Llama) supervise(bin string, done chan struct{}) {
	defer close(done)
	backoff := time.Second
	for {
		l.mu.Lock()
		exited := l.exited
		l.mu.Unlock()
		<-exited
		l.ready.Store(false)
		if l.stopping.Load() {
			return
		}
		wait := backoff
		if l.memHit.Swap(false) {
			wait = max(wait, memRestartWait)
		}
		l.log().Warn("engine process died; restarting", "backoff", wait.String())
		time.Sleep(wait)
		if l.stopping.Load() {
			return
		}
		l.restarts.Add(1)
		if err := l.launch(bin); err != nil {
			l.log().Error("engine restart failed", "err", err)
		} else if err := l.waitReady(context.Background()); err != nil {
			l.log().Error("engine not ready after restart", "err", err)
			l.kill()
		} else {
			l.log().Info("engine recovered")
			backoff = time.Second
			continue
		}
		// Either launch failed (the old, already closed, exit channel is still
		// in place) or the new process was killed: the loop tries again.
		if backoff < 30*time.Second {
			backoff *= 2
		}
	}
}

func (l *Llama) kill() {
	l.mu.Lock()
	cmd, exited := l.cmd, l.exited
	l.mu.Unlock()
	if cmd == nil || cmd.Process == nil {
		return
	}
	_ = cmd.Process.Signal(syscall.SIGTERM)
	select {
	case <-exited:
	case <-time.After(5 * time.Second):
		_ = cmd.Process.Kill()
		<-exited
	}
}

func (l *Llama) Stop() error {
	l.stopping.Store(true)
	l.ready.Store(false)
	l.kill()
	// Stop may run twice at the same moment (stopEngine and a startEngine
	// that finds its load was stopped): both wait for the supervisor of
	// this start, and supDone is read and written under the lock only
	// (finding R2-FILES-3).
	l.mu.Lock()
	done := l.supDone
	l.mu.Unlock()
	if done != nil {
		<-done
		l.mu.Lock()
		if l.supDone == done {
			l.supDone = nil
		}
		l.mu.Unlock()
	}
	return nil
}

func (l *Llama) Health(ctx context.Context) error {
	if !l.ready.Load() {
		return ErrNotReady
	}
	l.mu.Lock()
	h := l.http
	l.mu.Unlock()
	return h.Health(ctx)
}

func (l *Llama) Capabilities() Caps {
	p := l.Parallel
	if p < 1 {
		p = 1
	}
	l.mu.Lock()
	version := l.version
	l.mu.Unlock()
	return Caps{Name: "llama-server", Version: version, Slots: p, Context: l.Context,
		Features: []string{"streaming", "logprobs"}, PromptCache: true}
}

// Restarts reports how many times the child was restarted after a crash.
func (l *Llama) Restarts() int64 { return l.restarts.Load() }

// PID returns the child's process ID, or 0.
func (l *Llama) PID() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.cmd == nil || l.cmd.Process == nil {
		return 0
	}
	return l.cmd.Process.Pid
}

func (l *Llama) Do(ctx context.Context, ep Endpoint, body []byte) (*Response, error) {
	if !l.ready.Load() {
		return nil, ErrNotReady
	}
	l.mu.Lock()
	h, request := l.http, l.request
	l.mu.Unlock()
	select {
	case request <- struct{}{}:
	default:
	}
	return h.Do(ctx, ep, body)
}

func freePort() (int, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port, nil
}

// tailBuffer keeps the last few output lines of the child.
type tailBuffer struct {
	mu    sync.Mutex
	max   int
	lines []string
}

func (t *tailBuffer) add(s string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.lines = append(t.lines, s)
	if len(t.lines) > t.max {
		t.lines = t.lines[len(t.lines)-t.max:]
	}
}

func (t *tailBuffer) String() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := ""
	for _, l := range t.lines {
		out += "  " + l + "\n"
	}
	return out
}
