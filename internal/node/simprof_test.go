package node

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"runtime/pprof"
	"sort"
	"strings"
	"sync"
	"testing"
)

// simProf writes profiles of a simulation, one set per step, into the
// directory that PIEDPEER_SIM_PROF names:
//
//	<nn>-<step>.cpu.prof     where the processors' time went during the step
//	<nn>-<step>.mutex.prof   waiting for locks, from the start up to the end of the step
//	<nn>-<step>.block.prof   waiting on channels, locks and conditions, likewise
//	end.heap.prof            memory in use at the end, and everything allocated (-sample_index=alloc_space)
//	end.goroutine.prof       what every goroutine was doing at the end
//
// Mutex and block profiles are cumulative: `go tool pprof -base` of the step
// before gives one step alone. The CPU profile of the older switches
// (PIEDPEER_SIM_PROFILE, PIEDPEER_SIM_PROFILE_JOIN) cannot run at the same time
// and stays empty when this one is on.
//
//	go test -c -o node.test ./internal/node
//	PIEDPEER_SIM=200 PIEDPEER_SIM_PROF=$PWD/tmp/perf/x ./node.test -test.run 'TestSimulation$' -test.v
//	go tool pprof -top node.test tmp/perf/x/05-copy.cpu.prof
type simProf struct {
	dir   string
	n     int
	step  string
	cpu   *os.File
	ended bool
}

func newSimProf(t *testing.T) *simProf {
	dir := os.Getenv("PIEDPEER_SIM_PROF")
	if dir == "" {
		return nil
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("PIEDPEER_SIM_PROF: %v", err)
	}
	// One lock wait in ten, and about one wait per 100 microseconds waited.
	runtime.SetMutexProfileFraction(10)
	runtime.SetBlockProfileRate(100_000)
	p := &simProf{dir: dir}
	t.Cleanup(func() {
		p.next("")
		runtime.SetMutexProfileFraction(0)
		runtime.SetBlockProfileRate(0)
	})
	return p
}

func (p *simProf) write(file, profile string) {
	if f, err := os.Create(filepath.Join(p.dir, file)); err == nil {
		_ = pprof.Lookup(profile).WriteTo(f, 0)
		f.Close()
	}
}

// next ends the step that is running and starts the one named ("" = none).
func (p *simProf) next(step string) {
	if p == nil {
		return
	}
	if p.cpu != nil {
		pprof.StopCPUProfile()
		p.cpu.Close()
		p.cpu = nil
		p.write(fmt.Sprintf("%02d-%s.mutex.prof", p.n, p.step), "mutex")
		p.write(fmt.Sprintf("%02d-%s.block.prof", p.n, p.step), "block")
	}
	if step == "" {
		// The end of the last step: the nodes are still running.
		if !p.ended {
			p.ended = true
			runtime.GC() // the heap profile shows what the last collection left
			p.write("end.heap.prof", "heap")
			p.write("end.goroutine.prof", "goroutine")
		}
		return
	}
	p.n++
	p.step = step
	if f, err := os.Create(filepath.Join(p.dir, fmt.Sprintf("%02d-%s.cpu.prof", p.n, step))); err == nil {
		if pprof.StartCPUProfile(f) == nil {
			p.cpu = f
		} else {
			f.Close()
		}
	}
}

var (
	tallyID   = regexp.MustCompile(`(12D3KooW|Qm)[1-9A-HJ-NP-Za-km-z]{20,}`)
	tallyPort = regexp.MustCompile(`(127\.0\.0\.1)(:|/tcp/|/udp/)[0-9]+`)
)

// tally counts messages, such as the reasons why something was tried again.
type tally struct {
	mu sync.Mutex
	m  map[string]int
}

func (c *tally) add(msg string) {
	// Peer IDs and port numbers differ in every message and hide the
	// reason, which stands at the end: they are taken out before the
	// messages are counted.
	msg = tallyPort.ReplaceAllString(tallyID.ReplaceAllString(msg, "<id>"), "$1")
	msg = strings.Join(strings.Fields(msg), " ")
	if len(msg) > 240 {
		msg = msg[:240]
	}
	c.mu.Lock()
	if c.m == nil {
		c.m = map[string]int{}
	}
	c.m[msg]++
	c.mu.Unlock()
}

// String lists the messages, the most frequent first, at most eight.
func (c *tally) String() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	type kv struct {
		k string
		v int
	}
	var all []kv
	for k, v := range c.m {
		all = append(all, kv{k, v})
	}
	sort.Slice(all, func(i, j int) bool { return all[i].v > all[j].v || all[i].v == all[j].v && all[i].k < all[j].k })
	var out []string
	for i, x := range all {
		if i == 8 {
			out = append(out, fmt.Sprintf("and %d other reasons", len(all)-8))
			break
		}
		out = append(out, fmt.Sprintf("%dx %s", x.v, x.k))
	}
	return strings.Join(out, "; ")
}
