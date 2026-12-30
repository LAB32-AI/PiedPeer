// Command soak runs a long test of real node processes on one computer:
// a relay, some twenty nodes that behave like people (chat, messages,
// model files, going offline), and a monitor that samples memory, file
// descriptors, threads, database sizes and latency. Loopback only.
//
//	go run ./scripts/soak run --bin PATH --model FILE.gguf --out DIR --duration 2h --people 20 --seed N
//	go run ./scripts/soak analyze DIR      writes REPORT.md and charts.html into DIR
//
// It uses the product only through its command line and its HTTP API.
// Standard library only.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// Harness is the state of one run.
type Harness struct {
	bin, model, out string
	duration        time.Duration
	nPeople         int
	seed            int64
	scale           float64 // 1 for a run of 2 h or more; smaller for a short run
	basePort        int

	t0     time.Time // start of the activity (after setup)
	ctx    context.Context
	cancel context.CancelCauseFunc

	relay   *Proc
	relayAd []string
	people  []*Person // index 0 is the owner
	byPeer  sync.Map  // peer ID -> *Person

	mu      sync.Mutex
	groups  map[string]*Group // by name: "friends", "side"
	tokens  []string          // invite tokens issued; in memory only, for the search of the logs at the end
	modelID string

	actMu    sync.Mutex
	actF     *os.File
	failF    *os.File
	logF     *os.File
	pidF     *os.File
	nFail    atomic.Int64
	markN    atomic.Int64
	msgN     atomic.Int64
	convN    atomic.Int64
	track    *Tracker
	allPIDs  sync.Map // pid -> what it was
	wg       sync.WaitGroup
	phaseEnd atomic.Bool // activity is over: actors stop
}

// Group is what the harness knows about a group it made.
type Group struct {
	Name    string
	ID      string
	Owner   *Person
	mu      sync.Mutex
	members map[string][]span // person name -> times of membership
}

type span struct{ from, to time.Time } // to is zero while open

func (g *Group) join(name string, t time.Time) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.members[name] = append(g.members[name], span{from: t})
}

func (g *Group) end(name string, t time.Time) {
	g.mu.Lock()
	defer g.mu.Unlock()
	s := g.members[name]
	if len(s) > 0 && s[len(s)-1].to.IsZero() {
		s[len(s)-1].to = t
	}
}

// memberAt says whether name was a member at t; the end of that membership
// is returned too (zero: still a member).
func (g *Group) memberAt(name string, t time.Time) (bool, time.Time) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, s := range g.members[name] {
		if !t.Before(s.from) && (s.to.IsZero() || t.Before(s.to)) {
			return true, s.to
		}
	}
	return false, time.Time{}
}

func (g *Group) current() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	var out []string
	for n, s := range g.members {
		if len(s) > 0 && s[len(s)-1].to.IsZero() {
			out = append(out, n)
		}
	}
	return out
}

// Action is one line of actions.jsonl.
type Action struct {
	T       string  `json:"t"`
	TS      float64 `json:"t_s"` // seconds since the activity began
	Actor   string  `json:"actor"`
	Kind    string  `json:"kind"`
	Result  string  `json:"result"`
	Code    string  `json:"code,omitempty"`
	Status  int     `json:"status,omitempty"`
	DurMs   float64 `json:"dur_ms"`
	TTFBMs  float64 `json:"ttfb_ms,omitempty"`
	Stream  bool    `json:"stream,omitempty"`
	Auth    bool    `json:"auth,omitempty"`
	Served  string  `json:"served_by,omitempty"`
	Conv    int64   `json:"conv,omitempty"`
	Turn    int     `json:"turn,omitempty"`
	Marker  string  `json:"marker,omitempty"`
	Burst   bool    `json:"burst,omitempty"`
	Servers int     `json:"servers_avail"`
	Up      float64 `json:"since_start_s"`
	Expect  string  `json:"expect,omitempty"` // "refused" when the actor is not a member
	Group   string  `json:"group,omitempty"`
	Chars   int     `json:"chars,omitempty"`
	Detail  string  `json:"detail,omitempty"`
}

func (h *Harness) rel(t time.Time) float64 { return t.Sub(h.t0).Seconds() }

func (h *Harness) logAction(a Action, start time.Time) {
	a.T = start.Format(time.RFC3339Nano)
	a.TS = h.rel(start)
	if a.DurMs == 0 {
		a.DurMs = float64(time.Since(start).Microseconds()) / 1000
	}
	b, _ := json.Marshal(a)
	h.actMu.Lock()
	h.actF.Write(append(b, '\n'))
	h.actMu.Unlock()
}

// fail records a correctness failure.
func (h *Harness) fail(check, actor, detail string, extra map[string]any) {
	h.nFail.Add(1)
	m := map[string]any{"t": time.Now().Format(time.RFC3339Nano), "t_s": h.rel(time.Now()), "check": check, "actor": actor, "detail": detail}
	for k, v := range extra {
		m[k] = v
	}
	b, _ := json.Marshal(m)
	h.actMu.Lock()
	h.failF.Write(append(b, '\n'))
	h.actMu.Unlock()
	h.logf("FAILURE %s %s: %s", check, actor, detail)
}

func (h *Harness) logf(format string, a ...any) {
	line := fmt.Sprintf("%s [%7.0fs] %s\n", time.Now().Format("15:04:05.000"), h.rel(time.Now()), fmt.Sprintf(format, a...))
	h.actMu.Lock()
	h.logF.WriteString(line)
	h.actMu.Unlock()
	fmt.Print(line)
}

// safeGo runs fn in a goroutine; a panic in the harness is recorded and
// does not take the processes' supervisor down.
func (h *Harness) safeGo(name string, fn func()) {
	h.wg.Add(1)
	go func() {
		defer h.wg.Done()
		defer func() {
			if r := recover(); r != nil {
				h.fail("harness_panic", name, fmt.Sprint(r), map[string]any{"stack": string(debug.Stack())})
			}
		}()
		fn()
	}()
}

// sleep waits d, or less when the run is cancelled. It reports whether the
// whole time passed.
func (h *Harness) sleep(d time.Duration) bool {
	if d <= 0 {
		return h.ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-h.ctx.Done():
		return false
	}
}

// at waits until the given moment of the activity (a fraction of its
// duration). False when the run was cancelled before.
func (h *Harness) at(frac float64) bool {
	return h.sleep(time.Until(h.t0.Add(time.Duration(frac * float64(h.duration)))))
}

// scaled is a time of the 2-hour scenario, shortened for a short run.
func (h *Harness) scaled(d time.Duration) time.Duration {
	return time.Duration(float64(d) * h.scale)
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: soak run [flags] | soak analyze DIR")
		os.Exit(2)
	}
	switch os.Args[1] {
	case "run":
		os.Exit(runMain(os.Args[2:]))
	case "analyze":
		if len(os.Args) != 3 {
			fmt.Fprintln(os.Stderr, "usage: soak analyze DIR")
			os.Exit(2)
		}
		if err := analyze(os.Args[2]); err != nil {
			fmt.Fprintln(os.Stderr, "analyze:", err)
			os.Exit(1)
		}
	default:
		fmt.Fprintln(os.Stderr, "unknown command", os.Args[1])
		os.Exit(2)
	}
}

func runMain(args []string) int {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	h := &Harness{groups: map[string]*Group{}}
	fs.StringVar(&h.bin, "bin", "", "path of the node binary")
	fs.StringVar(&h.model, "model", "", "path of the GGUF model file")
	fs.StringVar(&h.out, "out", "", "directory of this run (created)")
	fs.DurationVar(&h.duration, "duration", 2*time.Hour, "length of the activity")
	fs.IntVar(&h.nPeople, "people", 20, "people at the start (two more join later)")
	fs.Int64Var(&h.seed, "seed", 0, "seed of the random generator (0: from the clock)")
	fs.IntVar(&h.basePort, "base-port", 21000, "first of the 300 ports used")
	minFree := fs.Float64("min-free-gb", 32, "stop the run when the disk has less free space")
	_ = fs.Parse(args)
	if h.bin == "" || h.model == "" || h.out == "" {
		fmt.Fprintln(os.Stderr, "run: --bin, --model and --out are required")
		return 2
	}
	if h.nPeople < 4 {
		fmt.Fprintln(os.Stderr, "run: at least 4 people")
		return 2
	}
	if h.seed == 0 {
		h.seed = time.Now().UnixNano() % 1_000_000_000
	}
	h.scale = float64(h.duration) / float64(2*time.Hour)
	if h.scale > 1 {
		h.scale = 1
	}
	if h.scale < 0.08 {
		h.scale = 0.08
	}
	for _, d := range []string{"", "logs", "csv", "nodes"} {
		if err := os.MkdirAll(filepath.Join(h.out, d), 0o700); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
	}
	open := func(name string) *os.File {
		f, err := os.OpenFile(filepath.Join(h.out, name), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
		if err != nil {
			panic(err)
		}
		return f
	}
	h.actF, h.failF, h.logF, h.pidF = open("actions.jsonl"), open("failures.jsonl"), open("harness.log"), open("pids.txt")
	h.track = newTracker(h)
	ctx, cancel := context.WithCancelCause(context.Background())
	h.ctx, h.cancel = ctx, cancel
	h.t0 = time.Now() // moved to the end of the setup below
	sig := make(chan os.Signal, 2)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	go func() {
		s := <-sig
		h.logf("signal %v: stopping everything", s)
		cancel(fmt.Errorf("signal %v", s))
		<-sig
		h.logf("second signal: killing every process now")
		h.killAll()
		os.Exit(130)
	}()
	h.logf("soak run: seed=%d people=%d duration=%s scale=%.3f out=%s", h.seed, h.nPeople, h.duration, h.scale, h.out)
	h.logf("command: %v", os.Args)
	code := 0
	if err := h.run(*minFree); err != nil {
		h.logf("run ended with an error: %v", err)
		code = 1
	}
	h.shutdown()
	h.finish()
	h.logf("done: failures=%d", h.nFail.Load())
	return code
}

// rng returns a generator of its own for one actor, so that the actors do
// not depend on each other's timing more than they must.
func (h *Harness) rng(salt int) *rand.Rand {
	return rand.New(rand.NewSource(h.seed*1000 + int64(salt)))
}
