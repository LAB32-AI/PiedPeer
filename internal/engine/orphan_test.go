package engine

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// TestMain: the test binary is also the "node" of the tests below, a
// process that starts an engine the way a node does, says the engine's
// PID and then waits to be killed.
func TestMain(m *testing.M) {
	if mode := os.Getenv("PIEDPEER_ENGINE_TEST_NODE"); mode != "" {
		orphanTestNode(mode)
		return
	}
	os.Exit(m.Run())
}

func orphanTestNode(mode string) {
	l := &Llama{ModelPath: os.Getenv("PIEDPEER_ENGINE_TEST_MODEL"), Alias: "test-model", Parallel: 1,
		RunDir: os.Getenv("PIEDPEER_ENGINE_TEST_RUNDIR"), Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	var err error
	switch mode {
	case "script": // launch, with a program that takes the engine's arguments and waits
		err = l.launch(os.Getenv("PIEDPEER_ENGINE_TEST_BINARY"))
	case "llama": // the whole start, with the real llama-server
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		err = l.Start(ctx)
	default:
		err = errors.New("unknown mode")
	}
	if err != nil {
		fmt.Println("error", err)
		os.Exit(1)
	}
	fmt.Println("pid", l.PID())
	select {}
}

// startOrphanTestNode starts such a process and returns it with the PID
// of its engine.
func startOrphanTestNode(t *testing.T, mode, runDir string, env ...string) (*exec.Cmd, int) {
	t.Helper()
	node := exec.Command(os.Args[0], "-test.run=^$")
	node.Env = append(append(os.Environ(), "PIEDPEER_ENGINE_TEST_NODE="+mode, "PIEDPEER_ENGINE_TEST_RUNDIR="+runDir), env...)
	out, err := node.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = node.Process.Kill(); _ = node.Wait() })
	line, _ := bufio.NewReader(out).ReadString('\n')
	pid, err := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(line, "pid ")))
	if err != nil || pid <= 1 {
		t.Fatalf("the test's node did not start its engine: %q", line)
	}
	// Whatever the test finds: the engine it started does not stay.
	began, _, err := procIdent(pid)
	if err != nil {
		t.Fatalf("the engine process %d: %v", pid, err)
	}
	t.Cleanup(func() {
		if now, _, err := procIdent(pid); err == nil && now == began {
			_ = syscall.Kill(pid, syscall.SIGKILL)
		}
	})
	return node, pid
}

func processGone(pid int) bool {
	_, _, err := procIdent(pid)
	return err != nil
}

func waitGone(pid int, d time.Duration) bool {
	for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		if processGone(pid) {
			return true
		}
	}
	return processGone(pid)
}

// fakeEngineBinary is a program that takes any arguments and waits, as an
// engine process that does nothing.
func fakeEngineBinary(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "fake-engine")
	if err := os.WriteFile(path, []byte("#!/bin/sh\nexec sleep 600\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	return path
}

// Finding 4 of the 2-hour run: after SIGKILL of a serving node its
// llama-server went on running. Here the node is a process that started
// an engine process through Llama.launch; it is killed, and the engine
// process must be gone within a few seconds.
func TestEngineProcessDoesNotOutliveAKilledNode(t *testing.T) {
	runDir := t.TempDir()
	node, pid := startOrphanTestNode(t, "script", runDir, "PIEDPEER_ENGINE_TEST_BINARY="+fakeEngineBinary(t))

	// It is written down while it runs, with the node that started it.
	b, err := os.ReadFile(recordPath(runDir, pid))
	if err != nil {
		t.Fatal(err)
	}
	var r engineRecord
	if err := json.Unmarshal(b, &r); err != nil || r.PID != pid || r.Start == "" || r.NodePID != node.Process.Pid || r.NodeStart == "" || r.Port == 0 {
		t.Fatalf("record %s (%v)", b, err)
	}
	if kill, keep, why := leftEngine(r, procIdent); kill || !keep {
		t.Fatalf("while its node runs the engine is not a left one: kill=%v keep=%v (%s)", kill, keep, why)
	}

	if err := node.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = node.Wait()
	if !waitGone(pid, 5*time.Second) {
		t.Fatalf("the engine process %d still runs 5 s after its node was killed (SIGKILL)", pid)
	}
	// The record of a process that is gone is cleared by the next start.
	if n := StopLeftEngines(runDir, slog.New(slog.NewTextHandler(io.Discard, nil))); n != 0 {
		t.Fatalf("StopLeftEngines killed %d processes, want 0: the engine was gone", n)
	}
	if _, err := os.Stat(recordPath(runDir, pid)); !os.IsNotExist(err) {
		t.Fatalf("the record is still there: %v", err)
	}
}

// The same with the real llama-server and the whole Start, sandbox and
// memory limit as a node has them by default.
func TestLlamaRealDoesNotOutliveAKilledNode(t *testing.T) {
	model := os.Getenv("PIEDPEER_TEST_GGUF")
	if model == "" {
		t.Skip("PIEDPEER_TEST_GGUF not set; skipping real llama-server test")
	}
	node, pid := startOrphanTestNode(t, "llama", t.TempDir(), "PIEDPEER_ENGINE_TEST_MODEL="+model)
	if _, command, err := procIdent(pid); err != nil || !strings.Contains(command, "llama-server") {
		t.Fatalf("process %d is not llama-server: %q %v", pid, command, err)
	}
	if err := node.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = node.Wait()
	if !waitGone(pid, 5*time.Second) {
		t.Fatalf("llama-server %d still runs 5 s after its node was killed (SIGKILL)", pid)
	}
}

// The guard does nothing to an engine that ended while its node lives:
// by then the PID may be another program's.
func TestGuardLeavesTheProcessWhenReleased(t *testing.T) {
	p := exec.Command("sleep", "600")
	if err := p.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Process.Kill(); _ = p.Wait() }()
	release, err := startGuard(p.Process.Pid)
	if err != nil {
		t.Fatal(err)
	}
	release()
	time.Sleep(time.Second)
	if processGone(p.Process.Pid) {
		t.Fatal("the guard killed a process after it was told that the engine had ended")
	}
}

// An engine that ends takes its record with it.
func TestEngineRecordEndsWithTheProcess(t *testing.T) {
	l := &Llama{ModelPath: "none", Alias: "test-model", RunDir: t.TempDir(), MemoryLimit: -1, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	if err := l.launch(fakeEngineBinary(t)); err != nil {
		t.Fatal(err)
	}
	pid := l.PID()
	if _, err := os.Stat(recordPath(l.RunDir, pid)); err != nil {
		t.Fatal(err)
	}
	l.kill()
	if _, err := os.Stat(recordPath(l.RunDir, pid)); !os.IsNotExist(err) {
		t.Fatalf("the record of an engine that was stopped is still there: %v", err)
	}
}

// What a starting node kills: only a process that is still the engine
// that was written down, and only when the node that started it is gone.
func TestLeftEngineIsOnlyTheRecordedProcess(t *testing.T) {
	rec := engineRecord{PID: 4000, Start: "Tue Dec 29 15:41:06 2026", Binary: "/opt/homebrew/bin/llama-server", Port: 61885,
		NodePID: 3000, NodeStart: "Tue Dec 29 15:40:00 2026"}
	engineCmd := "/opt/homebrew/bin/llama-server -m /data/models/x.gguf --host 127.0.0.1 --port 61885 --no-webui"
	type proc struct{ start, command string }
	for _, c := range []struct {
		name  string
		rec   func(r *engineRecord)
		procs map[int]proc
		kill  bool
		keep  bool
	}{
		{"the engine, its node gone", nil, map[int]proc{4000: {rec.Start, engineCmd}}, true, false},
		{"the engine, its node running", nil, map[int]proc{4000: {rec.Start, engineCmd}, 3000: {rec.NodeStart, "piedpeer run"}}, false, true},
		{"the node's number has gone to another program", nil, map[int]proc{4000: {rec.Start, engineCmd}, 3000: {"Tue Dec 29 16:00:00 2026", "vim"}}, true, false},
		{"the process is gone", nil, map[int]proc{}, false, false},
		{"another start time", nil, map[int]proc{4000: {"Tue Dec 29 15:41:07 2026", engineCmd}}, false, false},
		{"another program", nil, map[int]proc{4000: {rec.Start, "/usr/bin/vim --port 61885"}}, false, false},
		{"another engine binary", nil, map[int]proc{4000: {rec.Start, "/usr/local/bin/llama-server --port 61885"}}, false, false},
		{"another port", nil, map[int]proc{4000: {rec.Start, strings.Replace(engineCmd, "61885", "61886", 1)}}, false, false},
		{"a port that begins the same", nil, map[int]proc{4000: {rec.Start, strings.Replace(engineCmd, "61885", "618855", 1)}}, false, false},
		{"no start time in the record", func(r *engineRecord) { r.Start = "" }, map[int]proc{4000: {"", engineCmd}}, false, false},
		{"no binary in the record", func(r *engineRecord) { r.Binary = "" }, map[int]proc{4000: {rec.Start, engineCmd}}, false, false},
		{"PID 1", func(r *engineRecord) { r.PID = 1 }, map[int]proc{1: {rec.Start, engineCmd}}, false, false},
		{"an empty record", func(r *engineRecord) { *r = engineRecord{} }, map[int]proc{0: {"", ""}}, false, false},
	} {
		r := rec
		if c.rec != nil {
			c.rec(&r)
		}
		kill, keep, why := leftEngine(r, func(pid int) (string, string, error) {
			p, ok := c.procs[pid]
			if !ok {
				return "", "", errors.New("no such process")
			}
			return p.start, p.command, nil
		})
		if kill != c.kill || keep != c.keep {
			t.Errorf("%s: kill=%v keep=%v (%s), want kill=%v keep=%v", c.name, kill, keep, why, c.kill, c.keep)
		}
	}
}

// StopLeftEngines with real processes: one that is the recorded engine
// of a node that is gone, one whose record names another start time, and
// one whose node (this test) runs.
func TestStopLeftEngines(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	bin := fakeEngineBinary(t)
	// A node that is gone: a process that has ended.
	gone := exec.Command("true")
	if err := gone.Run(); err != nil {
		t.Fatal(err)
	}
	self, _, err := procIdent(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	start := func() (int, string) {
		t.Helper()
		// A shell that waits for a line that never comes, with the
		// engine's binary and port in its command line as the engine has
		// them, and no process of its own that would stay.
		p := exec.Command("/bin/sh", "-c", `read x`, bin, "--host", "127.0.0.1", "--port", "4242")
		in, err := p.StdinPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := p.Start(); err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{})
		go func() { _ = p.Wait(); close(done) }()
		t.Cleanup(func() { in.Close(); _ = p.Process.Kill(); <-done })
		s, command, err := procIdent(p.Process.Pid)
		if err != nil || !strings.Contains(command, bin) {
			t.Fatalf("procIdent: %q %q %v", s, command, err)
		}
		return p.Process.Pid, s
	}
	write := func(dir string, r engineRecord) {
		t.Helper()
		b, _ := json.Marshal(r)
		if err := os.WriteFile(recordPath(dir, r.PID), b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	dir := t.TempDir()
	left, leftStart := start()
	other, _ := start()
	mine, mineStart := start()
	write(dir, engineRecord{PID: left, Start: leftStart, Binary: bin, Port: 4242, NodePID: gone.Process.Pid, NodeStart: "Tue Dec 29 00:00:00 2026"})
	write(dir, engineRecord{PID: other, Start: "Mon Jan  1 00:00:00 2001", Binary: bin, Port: 4242, NodePID: gone.Process.Pid, NodeStart: "Tue Dec 29 00:00:00 2026"})
	write(dir, engineRecord{PID: mine, Start: mineStart, Binary: bin, Port: 4242, NodePID: os.Getpid(), NodeStart: self})
	if err := os.WriteFile(filepath.Join(dir, "junk.json"), []byte(strings.Repeat("{", 100)), 0o600); err != nil {
		t.Fatal(err)
	}

	if n := StopLeftEngines(dir, log); n != 1 {
		t.Fatalf("StopLeftEngines killed %d processes, want 1", n)
	}
	if !waitGone(left, 3*time.Second) {
		t.Error("the engine left by a node that is gone still runs")
	}
	if processGone(other) {
		t.Error("a process that began at another time than the record says was killed")
	}
	if processGone(mine) {
		t.Error("the engine of a node that runs was killed")
	}
	names := []string{}
	entries, _ := os.ReadDir(dir)
	for _, e := range entries {
		names = append(names, e.Name())
	}
	if want := strconv.Itoa(mine) + ".json"; len(names) != 1 || names[0] != want {
		t.Errorf("records after the start: %v, want only %s (the engine of the node that runs)", names, want)
	}
}

// The start time of a Linux process is read from a line like this one
// (the program's name may hold spaces and brackets).
func TestStatStart(t *testing.T) {
	line := "4242 (llama) server)) S 1 4242 4242 0 -1 4194560 1234 0 0 0 12 3 0 0 20 0 9 0 987654 123456789 2345 18446744073709551615 1 1 0 0 0 0 0 0 0 0 0 0 17 3 0 0 0 0 0"
	if got, err := statStart(line); err != nil || got != "987654" {
		t.Fatalf("statStart = %q, %v; want 987654", got, err)
	}
	if _, err := statStart("4242 (x) S 1"); err == nil {
		t.Fatal("a short line gave a start time")
	}
}
