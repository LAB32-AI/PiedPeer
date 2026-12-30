package engine

// The memory limit of the engine process (finding R2-FILES-4).

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/LAB32-AI/PiedPeer/internal/manifest"
)

func fix3FilesRealModel(t *testing.T) string {
	t.Helper()
	model := os.Getenv("PIEDPEER_TEST_GGUF")
	if model == "" {
		t.Skip("PIEDPEER_TEST_GGUF not set; skipping real llama-server test")
	}
	return model
}

// fix3FilesDoubling is a chat template that doubles a text of 16 bytes n
// times; with when it does so only for a request whose first message is
// that word, and not while the model is loaded.
func fix3FilesDoubling(n int, when string) string {
	tpl := "{%- set ns = namespace(s='aaaaaaaaaaaaaaaa') -%}\n"
	if when != "" {
		tpl += "{%- if messages[0]['content'] == '" + when + "' -%}"
	}
	tpl += fmt.Sprintf("{%%- for i in range(%d) -%%}{%%- set ns.s = ns.s + ns.s -%%}{%%- endfor -%%}", n)
	if when != "" {
		tpl += "{%- endif -%}"
	}
	return tpl + "\n{{ ns.s }}{{ messages[0]['content'] }}\n"
}

func fix3FilesAlive(pid int) bool { return pid > 0 && syscall.Kill(pid, 0) == nil }

// The node can measure a process on this OS: without that the limit
// cannot be kept, and an engine with a limit is stopped.
func TestFix3Files_ProcessMemoryIsMeasured(t *testing.T) {
	rss, err := processRSS(os.Getpid())
	if err != nil || rss < 1<<20 {
		t.Fatalf("the memory of this process: %d bytes, %v", rss, err)
	}
	if _, err := processRSS(1 << 30); err == nil {
		t.Fatal("a process that does not exist was measured")
	}
}

// The watch, without an engine: a process above its limit is ended at
// once, the reason is ErrMemoryLimit, and the engine's owner is told once.
func TestFix3Files_ProcessAboveItsLimitIsStopped(t *testing.T) {
	cmd := exec.Command("sleep", "60")
	if err := cmd.Start(); err != nil {
		t.Skip("no sleep command:", err)
	}
	exited := make(chan struct{})
	go func() { _ = cmd.Wait(); close(exited) }()
	var told atomic.Int32
	var why atomic.Value
	l := &Llama{cmd: cmd, OnMemoryLimit: func(err error, _ bool) { told.Add(1); why.Store(err) }}
	began := time.Now()
	go l.watchMemory(cmd.Process.Pid, exited, 4096, nil) // every process holds more than 4 kB
	select {
	case <-exited:
	case <-time.After(5 * time.Second):
		_ = cmd.Process.Kill()
		t.Fatal("a process above its memory limit was not stopped in 5 s")
	}
	for told.Load() == 0 && time.Since(began) < 5*time.Second {
		time.Sleep(5 * time.Millisecond)
	}
	err, _ := why.Load().(error)
	if told.Load() != 1 || !errors.Is(err, ErrMemoryLimit) || !l.stopping.Load() {
		t.Fatalf("told %d times, reason %v, stopping %v", told.Load(), err, l.stopping.Load())
	}
	t.Logf("stopped after %s: %v", time.Since(began).Round(time.Millisecond), err)

	// A process below its limit is left alone.
	cmd2 := exec.Command("sleep", "60")
	if err := cmd2.Start(); err != nil {
		t.Fatal(err)
	}
	exited2 := make(chan struct{})
	go func() { _ = cmd2.Wait(); close(exited2) }()
	l2 := &Llama{cmd: cmd2, OnMemoryLimit: func(error, bool) { t.Error("a process below its limit was stopped") }}
	go l2.watchMemory(cmd2.Process.Pid, exited2, 1<<40, nil)
	select {
	case <-exited2:
		t.Fatal("a process below its limit ended")
	case <-time.After(500 * time.Millisecond):
	}
	_ = cmd2.Process.Kill()
	<-exited2
}

// The limit comes from the file: its size and what its own numbers say a
// context takes. A file that is not read as GGUF gets its size once more.
func TestFix3Files_LimitFromTheFile(t *testing.T) {
	junk := filepath.Join(t.TempDir(), "junk.gguf")
	if err := os.WriteFile(junk, make([]byte, 1<<20), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, want := (&Llama{ModelPath: junk}).memoryLimit(), int64(1<<20)*5/2+memFixed; got != want {
		t.Fatalf("limit for a file that is not GGUF: %d, want %d", got, want)
	}
	if l := (&Llama{ModelPath: junk, MemoryLimit: -1}); l.memoryLimit() != 0 {
		t.Fatal("a negative limit is not 'no limit'")
	}
	if l := (&Llama{ModelPath: junk, MemoryLimit: 5 << 30}); l.memoryLimit() != 5<<30 {
		t.Fatal("a set limit is not used")
	}
	model := os.Getenv("PIEDPEER_TEST_GGUF")
	if model == "" || !strings.Contains(model, "SmolLM2-135M") {
		t.Skip("PIEDPEER_TEST_GGUF is not the SmolLM2-135M model; the numbers below are that model's")
	}
	st, _ := os.Stat(model)
	// 30 layers, width 576, 3 key-value heads of 9: 23,040 bytes a token.
	const perToken = 4 * 30 * 576 / 3
	for _, c := range []struct{ context, slots, wantCtx int }{
		{2048, 1, 2048},
		{2048, 2, 4096},
		{0, 1, 8192},  // no context given: the model's own, 8192 tokens
		{0, 2, 16384}, // for each slot, as llama-server does
	} {
		l := &Llama{ModelPath: model, Parallel: c.slots, Context: c.context}
		ctx, limit := l.plan()
		if want := st.Size()*3/2 + perToken*int64(c.wantCtx) + memFixed; ctx != c.wantCtx || limit != want {
			t.Errorf("context %d in %d slots: started with %d tokens and a limit of %d, want %d and %d", c.context, c.slots, ctx, limit, c.wantCtx, want)
		}
	}
}

// fix3FilesGGUF writes a GGUF file with the given numbers of an
// architecture "testarch", one tensor of the given shape (no data), and
// zeros up to size bytes.
func fix3FilesGGUF(t *testing.T, size int, nums map[string]uint64, shape ...uint64) string {
	t.Helper()
	le := binary.LittleEndian
	str := func(b []byte, s string) []byte { return append(le.AppendUint64(b, uint64(len(s))), s...) }
	b := append([]byte("GGUF"), le.AppendUint32(nil, 3)...)
	b = le.AppendUint64(b, 1)
	b = le.AppendUint64(b, uint64(len(nums))+1)
	b = le.AppendUint32(str(b, "general.architecture"), 8)
	b = str(b, "testarch")
	for k, v := range nums {
		b = le.AppendUint32(str(b, "testarch."+k), 10) // uint64
		b = le.AppendUint64(b, v)
	}
	b = le.AppendUint32(str(b, "w"), uint32(len(shape)))
	for _, d := range shape {
		b = le.AppendUint64(b, d)
	}
	b = le.AppendUint64(le.AppendUint32(b, 0), 0)
	if len(b) < size {
		b = append(b, make([]byte, size-len(b))...)
	}
	p := filepath.Join(t.TempDir(), "model.gguf")
	if err := os.WriteFile(p, b, 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

// A file does not set its own limit. One that names a context of 2^31
// tokens, a million layers and a width of 2^30 gets the limit of a file
// of its size that names nothing, and is started with the default
// context; numbers that are within bounds but more than the file's
// tensors and size can hold are not used either; and whatever the
// numbers, the limit is at most 4 x the file size + 1 GiB and 3/4 of the
// computer's memory.
func TestFix3Files_AFileDoesNotSetItsOwnLimit(t *testing.T) {
	const size = 1 << 20
	plain := int64(size)*5/2 + memFixed
	huge := fix3FilesGGUF(t, size, map[string]uint64{"context_length": 1 << 31, "block_count": 1000000, "embedding_length": 1 << 30,
		"attention.head_count": 1, "attention.head_count_kv": 1}, 1<<20, 1<<20)
	for _, slots := range []int{1, 4} {
		ctx, limit := (&Llama{ModelPath: huge, Parallel: slots}).plan()
		if ctx != DefaultContext*slots || limit != plain {
			t.Errorf("%d slots: a file that names huge numbers is started with %d tokens and a limit of %d MiB; want %d tokens and %d MiB",
				slots, ctx, limit>>20, DefaultContext*slots, plain>>20)
		}
	}
	// 64 layers of width 4096 need 2 x 64 x 4096 x 4096 parameters; the
	// file's one tensor has 1000.
	greedy := fix3FilesGGUF(t, size, map[string]uint64{"context_length": 32768, "block_count": 64, "embedding_length": 4096}, 1000)
	if _, limit := (&Llama{ModelPath: greedy}).plan(); limit != plain {
		t.Errorf("layers the file's tensors cannot hold: limit %d MiB, want %d", limit>>20, plain>>20)
	}
	// ... or a tensor list that names more parameters than the file has bits.
	greedy = fix3FilesGGUF(t, size, map[string]uint64{"context_length": 32768, "block_count": 64, "embedding_length": 4096}, 1<<20, 1<<20)
	if _, limit := (&Llama{ModelPath: greedy}).plan(); limit != plain {
		t.Errorf("more parameters than the file has bits: limit %d MiB, want %d", limit>>20, plain>>20)
	}
	// Numbers the file can hold are used: 4 layers of width 256 (524,288
	// parameters at least; the tensor has 600,000, the file 8,388,608 bits).
	honest := fix3FilesGGUF(t, size, map[string]uint64{"context_length": 2048, "block_count": 4, "embedding_length": 256}, 600, 1000)
	if ctx, limit := (&Llama{ModelPath: honest}).plan(); ctx != 2048 || limit != int64(size)*3/2+4*4*256*2048+memFixed {
		t.Errorf("a small honest file: %d tokens, limit %d", ctx, limit)
	}
	// The same file with a context of a million tokens for each of 64
	// slots, as an owner could set it: the limit ends at 4 x size + 1 GiB.
	if _, limit := (&Llama{ModelPath: honest, Context: 1 << 20, Parallel: 64}).plan(); limit != 4*size+1<<30 {
		t.Errorf("limit %d MiB, want 4 x the file size + 1 GiB", limit>>20)
	}
	// And at 3/4 of the computer's memory.
	info := &manifest.GGUFInfo{BlockCount: 32, EmbeddingLength: 4096, ParameterCount: 8e9, ContextLength: 8192}
	if got := memoryLimitFor(info, 40<<30, 8192, 16<<30); got != 12<<30 {
		t.Errorf("a model of 40 GiB on a computer with 16 GiB: limit %d MiB, want 12 GiB", got>>20)
	}
	if got := memoryLimitFor(info, 5<<30, 8192, 0); got != int64(5<<30)*3/2+4*32*4096*8192+memFixed {
		t.Errorf("memory not known: %d MiB", got>>20)
	}
	if ram := physicalMemory(); runtime.GOOS == "darwin" || runtime.GOOS == "linux" {
		if ram < 1<<30 {
			t.Errorf("the computer's memory is read as %d bytes", ram)
		}
		t.Logf("this computer: %d MiB", ram>>20)
	}
}

// macOS: the engine is started with a limit on its address space as
// well, which holds without the node.
func TestFix3Files_AddressSpaceLimitOnMacOS(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("the address space of the engine is limited on macOS only (Linux: not tested)")
	}
	const limit = 1 << 30
	name, args := memWrap("/bin/sh", []string{"-c", "ulimit -v; ps -o vsz= -p $$"}, limit)
	out, err := exec.Command(name, args...).Output()
	if err != nil {
		t.Fatal(err)
	}
	f := strings.Fields(string(out))
	if len(f) != 2 {
		t.Fatalf("output %q", out)
	}
	set, err1 := strconv.ParseInt(f[0], 10, 64) // kB; "unlimited" does not parse
	has, err2 := strconv.ParseInt(f[1], 10, 64)
	if err1 != nil || err2 != nil {
		t.Fatalf("the address space limit was not set: ulimit -v says %q", f[0])
	}
	room := int64(2*limit+4<<30) >> 10
	// What the shell has mapped moves by a few MB between the two looks.
	if set < has || set > has+room+(64<<10) || set < room {
		t.Fatalf("limit %d kB, mapped %d kB, room asked for %d kB", set, has, room)
	}
	t.Logf("address space: %d MiB mapped, limit %d MiB above it", has>>10, (set-has)>>10)
}

// The model as it is loads, answers and stays under its limit, with the
// real engine started the way the node starts it (limit from the file):
// with a context the owner set, and with the model's own.
func TestFix3Files_HonestModelStaysUnderItsLimit(t *testing.T) {
	model := fix3FilesRealModel(t)
	for _, context := range []int{2048, 0} {
		l := &Llama{ModelPath: model, Alias: "test-model", Parallel: 2, Context: context, Sandbox: true,
			OnMemoryLimit: func(err error, _ bool) { t.Errorf("the honest model was stopped: %v", err) }}
		ctx, cancel := context2min()
		tokens, limit := l.plan()
		var peak atomic.Int64
		stop := make(chan struct{})
		go func() {
			for {
				select {
				case <-stop:
					return
				case <-time.After(10 * time.Millisecond):
				}
				if rss, err := processRSS(l.PID()); err == nil {
					peak.Store(max(peak.Load(), rss))
				}
			}
		}()
		if err := l.Start(ctx); err != nil {
			t.Fatal(err)
		}
		loaded := peak.Load()
		for i := 0; i < 6; i++ {
			long := strings.Repeat("Tell me about the sea and the wind. ", 20*(i+1))
			resp, err := l.Do(ctx, ChatCompletions, []byte(`{"model":"x","max_tokens":48,"messages":[{"role":"user","content":"`+long+`"}]}`))
			if err != nil {
				t.Fatal(err)
			}
			b, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.Status != 200 {
				t.Fatalf("status %d: %.200s", resp.Status, b)
			}
		}
		close(stop)
		t.Logf("2 slots, %d tokens together: at most %d MiB while loading, %d MiB after 6 requests; the limit is %d MiB (%d%% used)",
			tokens, loaded>>20, peak.Load()>>20, limit>>20, peak.Load()*100/limit)
		if peak.Load() > limit*3/4 {
			t.Errorf("the honest model holds %d MiB, more than three quarters of its limit of %d MiB: the limit leaves too little room", peak.Load()>>20, limit>>20)
		}
		if l.Health(ctx) != nil || l.Restarts() != 0 {
			t.Fatalf("health %v, restarts %d", l.Health(ctx), l.Restarts())
		}
		_ = l.Stop()
		cancel()
	}
}

func context2min() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), 2*time.Minute)
}

// A chat template that doubles a text: the engine is stopped within 10 s
// of its start and held at most its limit and 512 MiB, whether the
// template asks for 64 MiB (22 doublings), 1 GiB (26) or 16 TiB (40).
// It is not started again.
func TestFix3Files_HostileTemplateIsStoppedAtLoad(t *testing.T) {
	model := fix3FilesRealModel(t)
	for _, n := range []int{22, 26, 40} {
		bad := filepath.Join(t.TempDir(), "model.gguf")
		rev2FilesWithTemplate(t, model, bad, fix3FilesDoubling(n, ""))
		var told atomic.Int32
		l := &Llama{ModelPath: bad, Alias: "test-model", Parallel: 1, Context: 2048, Sandbox: true,
			OnMemoryLimit: func(_ error, serving bool) {
				if serving {
					t.Error("a model that was never ready is said to have been answering")
				}
				told.Add(1)
			}}
		limit := l.memoryLimit()
		var peak atomic.Int64
		stop := make(chan struct{})
		go func() {
			for {
				select {
				case <-stop:
					return
				case <-time.After(10 * time.Millisecond):
				}
				if rss, err := processRSS(l.PID()); err == nil {
					peak.Store(max(peak.Load(), rss))
				}
			}
		}()
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		began := time.Now()
		err := l.Start(ctx)
		took := time.Since(began)
		cancel()
		close(stop)
		pid := l.PID()
		t.Logf("%d doublings: stopped after %s, at most %d MiB seen (limit %d MiB): %v", n, took.Round(10*time.Millisecond), peak.Load()>>20, limit>>20, err)
		if err == nil {
			_ = l.Stop()
			t.Fatalf("%d doublings: the model was loaded", n)
		}
		// On macOS the largest one may end by itself first: its
		// allocation is above the limit of the address space.
		if !errors.Is(err, ErrMemoryLimit) && !(runtime.GOOS == "darwin" && strings.Contains(err.Error(), "exited during startup")) {
			t.Errorf("%d doublings: the reason is not the memory limit: %v", n, err)
		}
		if errors.Is(err, ErrMemoryLimit) && told.Load() != 1 {
			t.Errorf("%d doublings: the owner of the engine was told %d times", n, told.Load())
		}
		if took > 10*time.Second {
			t.Errorf("%d doublings: stopped only after %s", n, took)
		}
		if peak.Load() > limit+512<<20 {
			t.Errorf("%d doublings: the engine held %d MiB, its limit is %d MiB", n, peak.Load()>>20, limit>>20)
		}
		time.Sleep(1500 * time.Millisecond) // longer than the supervisor's first wait
		if fix3FilesAlive(pid) || l.PID() != pid || l.Restarts() != 0 {
			t.Errorf("%d doublings: the engine runs again (pid %d then, %d now, %d restarts)", n, pid, l.PID(), l.Restarts())
		}
	}
}

// A template that behaves while the model is loaded and doubles a text
// for one request only: the engine is stopped at that request and the
// engine's owner is told that it was answering. It is started again (one
// request does not take a model away), after 5 s, and answers again.
func TestFix3Files_HostileTemplateIsStoppedAtARequest(t *testing.T) {
	model := fix3FilesRealModel(t)
	bad := filepath.Join(t.TempDir(), "model.gguf")
	rev2FilesWithTemplate(t, model, bad, fix3FilesDoubling(26, "boom"))
	type hit struct {
		err     error
		serving bool
	}
	told := make(chan hit, 4)
	l := &Llama{ModelPath: bad, Alias: "test-model", Parallel: 1, Context: 2048, Sandbox: true,
		OnMemoryLimit: func(err error, serving bool) { told <- hit{err, serving} }}
	ctx, cancel := context2min()
	defer cancel()
	if err := l.Start(ctx); err != nil {
		t.Fatalf("the model did not load: %v", err)
	}
	defer l.Stop()
	limit, pid := l.memoryLimit(), l.PID()
	ask := func(content string) (int, error) {
		resp, err := l.Do(ctx, ChatCompletions, []byte(`{"model":"x","max_tokens":8,"messages":[{"role":"user","content":"`+content+`"}]}`))
		if err != nil {
			return 0, err
		}
		defer resp.Body.Close()
		_, err = io.ReadAll(resp.Body)
		return resp.Status, err
	}
	if st, err := ask("hello"); err != nil || st != 200 {
		t.Fatalf("an ordinary request: status %d, %v", st, err)
	}
	var peak atomic.Int64
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(10 * time.Millisecond):
			}
			if rss, err := processRSS(pid); err == nil {
				peak.Store(max(peak.Load(), rss))
			}
		}
	}()
	began := time.Now()
	go func() { _, _ = ask("boom") }()
	select {
	case h := <-told:
		t.Logf("stopped %s after the request, at most %d MiB seen (limit %d MiB): %v", time.Since(began).Round(10*time.Millisecond), peak.Load()>>20, limit>>20, h.err)
		if !errors.Is(h.err, ErrMemoryLimit) || !h.serving {
			t.Errorf("reason %v, answering %v", h.err, h.serving)
		}
	case <-time.After(20 * time.Second):
		t.Fatalf("the engine was not stopped in 20 s; it holds %d MiB (limit %d MiB)", peak.Load()>>20, limit>>20)
	}
	if peak.Load() > limit+1<<30 {
		t.Errorf("the engine held %d MiB, its limit is %d MiB", peak.Load()>>20, limit>>20)
	}
	stopped := time.Now()
	time.Sleep(2 * time.Second)
	if fix3FilesAlive(pid) || l.Health(ctx) == nil || l.Restarts() != 0 {
		t.Errorf("2 s after the stop: the old process lives (%v), health %v, %d restarts; the engine waits %s", fix3FilesAlive(pid), l.Health(ctx), l.Restarts(), memRestartWait)
	}
	for l.Health(ctx) != nil {
		if time.Since(stopped) > 30*time.Second {
			t.Fatal("the engine did not come back in 30 s")
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Logf("the engine answers again %s after it was stopped", time.Since(stopped).Round(100*time.Millisecond))
	if st, err := ask("hello"); err != nil || st != 200 || l.Restarts() != 1 {
		t.Fatalf("an ordinary request after the engine came back: status %d, %v; %d restarts", st, err, l.Restarts())
	}
}

// The same with the stand-in engine (no model; runs everywhere and under
// the race detector): a hit while answering is not for good, a hit while
// loading again is.
func TestFix3Files_MemoryHitWhileAnsweringStartsTheEngineAgain(t *testing.T) {
	l, dir := fix3FakeEngine(t)
	type hit struct {
		err     error
		serving bool
	}
	told := make(chan hit, 4)
	l.OnMemoryLimit = func(err error, serving bool) { told <- hit{err, serving} }
	ctx, cancel := context2min()
	defer cancel()
	if err := l.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer l.Stop()
	ask := func(content string) error {
		resp, err := l.Do(ctx, ChatCompletions, []byte(`{"messages":[{"role":"user","content":"`+content+`"}]}`))
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		_, err = io.ReadAll(resp.Body)
		return err
	}
	if err := ask("hello"); err != nil {
		t.Fatal(err)
	}
	go func() { _ = ask("boom") }()
	select {
	case h := <-told:
		if !errors.Is(h.err, ErrMemoryLimit) || !h.serving {
			t.Fatalf("reason %v, answering %v", h.err, h.serving)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("not stopped in 20 s")
	}
	stopped := time.Now()
	for l.Health(ctx) != nil {
		if time.Since(stopped) > 30*time.Second {
			t.Fatal("the engine did not come back in 30 s")
		}
		time.Sleep(50 * time.Millisecond)
	}
	if back := time.Since(stopped); back < memRestartWait || l.Restarts() != 1 {
		t.Fatalf("back after %s (it waits %s), %d restarts", back, memRestartWait, l.Restarts())
	}
	if err := ask("hello"); err != nil {
		t.Fatal(err)
	}
	// Now it takes the memory when it is loaded: after the next hit
	// while answering it is loaded again, hits the limit there, and
	// stays stopped.
	if err := os.WriteFile(filepath.Join(dir, "grow-at-load"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	go func() { _ = ask("boom") }()
	for i, want := range []bool{true, false} {
		select {
		case h := <-told:
			if h.serving != want {
				t.Fatalf("hit %d: answering %v, want %v", i, h.serving, want)
			}
		case <-time.After(40 * time.Second):
			t.Fatalf("hit %d did not come", i)
		}
	}
	time.Sleep(memRestartWait + 2*time.Second)
	if p := l.PID(); fix3FilesAlive(p) || l.Health(ctx) == nil {
		t.Fatalf("the engine that takes memory while it loads runs again (pid %d)", p)
	}
}

// The engine's owner may stop the engine from OnMemoryLimit (the node
// does: it switches the model off). That must not hang, neither when the
// limit is hit while Start loads the model, nor when it is hit while the
// supervisor loads it again after a crash: the supervisor does not wait
// for OnMemoryLimit, which waits for the supervisor in Stop.
func TestFix3Files_StopFromOnMemoryLimitDoesNotHang(t *testing.T) {
	within := func(what string, d time.Duration, f func()) {
		t.Helper()
		done := make(chan struct{})
		go func() { defer close(done); f() }()
		select {
		case <-done:
		case <-time.After(d):
			t.Fatalf("%s: not done after %s (a deadlock)", what, d)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	// While Start loads the model.
	l, dir := fix3FakeEngine(t)
	told := make(chan error, 4)
	l.OnMemoryLimit = func(err error, _ bool) { _ = l.Stop(); told <- err }
	if err := os.WriteFile(filepath.Join(dir, "grow-at-load"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	var err error
	within("Start of an engine that takes memory while it loads", 30*time.Second, func() { err = l.Start(ctx) })
	if !errors.Is(err, ErrMemoryLimit) || len(told) != 1 {
		t.Fatalf("Start: %v; the owner was told %d times", err, len(told))
	}
	within("Stop after it", 10*time.Second, func() { _ = l.Stop() })

	// While the supervisor loads it again.
	l, dir = fix3FakeEngine(t)
	l.OnMemoryLimit = func(err error, _ bool) { _ = l.Stop(); told <- err }
	<-told
	within("Start", 30*time.Second, func() { err = l.Start(ctx) })
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "grow-at-load"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	pid := l.PID()
	if err := syscall.Kill(pid, syscall.SIGKILL); err != nil { // a crash
		t.Fatal(err)
	}
	select {
	case err := <-told:
		if !errors.Is(err, ErrMemoryLimit) {
			t.Fatalf("reason: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the engine that takes memory when it is loaded again was not stopped in 30 s, or its owner's Stop hangs")
	}
	within("Stop after it", 10*time.Second, func() { _ = l.Stop() })
	time.Sleep(1500 * time.Millisecond)
	if p := l.PID(); fix3FilesAlive(p) {
		t.Fatalf("the engine runs again (pid %d)", p)
	}
}
