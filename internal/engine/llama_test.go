package engine

import (
	"context"
	"io"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"
)

// Runs against a real llama-server if PIEDPEER_TEST_GGUF points to a model.
func TestLlamaRealModel(t *testing.T) {
	model := os.Getenv("PIEDPEER_TEST_GGUF")
	if model == "" {
		t.Skip("PIEDPEER_TEST_GGUF not set; skipping real llama-server test")
	}
	l := &Llama{ModelPath: model, Alias: "test-model", Parallel: 2, Sandbox: true}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	if err := l.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer l.Stop()
	t.Logf("caps: %+v", l.Capabilities())

	ask := func() string {
		resp, err := l.Do(ctx, ChatCompletions, []byte(`{"model":"x","stream":true,"max_tokens":12,"messages":[{"role":"user","content":"Say hello"}]}`))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		if resp.Status != 200 || !strings.Contains(string(b), "[DONE]") {
			t.Fatalf("status %d body %.300s", resp.Status, b)
		}
		sc := NewUsageScanner(resp.ContentType)
		sc.Write(b)
		p, c := sc.Tokens()
		t.Logf("tokens: prompt=%d completion=%d speed=%.0f tok/s", p, c, sc.Speed())
		if c == 0 {
			t.Fatal("no completion tokens counted")
		}
		if strings.Contains(string(b), model) {
			t.Fatal("response leaks the local model path")
		}
		return string(b)
	}
	ask()

	// Kill the engine: the supervisor must bring it back.
	pid := l.PID()
	if err := syscall.Kill(pid, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(60 * time.Second)
	for l.Health(ctx) != nil || l.PID() == pid {
		if time.Now().After(deadline) {
			t.Fatal("engine did not recover after kill")
		}
		time.Sleep(200 * time.Millisecond)
	}
	if l.Restarts() != 1 {
		t.Fatalf("restarts = %d, want 1", l.Restarts())
	}
	ask()
}

// Stop while the model is being loaded, twice at the same moment (finding
// R2-FILES-3; run with -race): Start returns, and no process is left.
func TestLlamaRealModelStopDuringLoad(t *testing.T) {
	model := os.Getenv("PIEDPEER_TEST_GGUF")
	if model == "" {
		t.Skip("PIEDPEER_TEST_GGUF not set; skipping real llama-server test")
	}
	for i := 0; i < 3; i++ {
		l := &Llama{ModelPath: model, Alias: "test-model", Parallel: 1, Sandbox: true}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		started := make(chan error, 1)
		go func() { started <- l.Start(ctx) }()
		deadline := time.Now().Add(30 * time.Second)
		for l.PID() == 0 {
			if time.Now().After(deadline) {
				t.Fatal("no engine process")
			}
			time.Sleep(time.Millisecond)
		}
		pid := l.PID()
		time.Sleep(time.Duration(i) * 50 * time.Millisecond)
		stopped := make(chan struct{}, 2)
		for k := 0; k < 2; k++ {
			go func() { _ = l.Stop(); stopped <- struct{}{} }()
		}
		for k := 0; k < 3; k++ {
			select {
			case err := <-started:
				t.Logf("round %d: Start returned: %v", i, err != nil)
			case <-stopped:
			case <-time.After(60 * time.Second):
				t.Fatal("Start or Stop did not return")
			}
		}
		_ = l.Stop()
		cancel()
		deadline = time.Now().Add(10 * time.Second)
		for syscall.Kill(pid, 0) == nil {
			if time.Now().After(deadline) {
				t.Fatalf("round %d: the engine process %d is still there", i, pid)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
}

// llama-server closes a connection after its 100th answer without saying
// so in that answer (build 12359, measured: "Keep-Alive: timeout=5,
// max=100", and the 101st request on the connection gets EOF). Requests
// that follow each other at once must all be answered. (This passed before
// the fix of http.go as well, 3 runs of 3: net/http mostly learns of the
// close before the next request. The test that fails without the fix is
// TestHTTPKeptConnectionClosedByEngine.)
func TestLlamaRealKeptConnections(t *testing.T) {
	model := os.Getenv("PIEDPEER_TEST_GGUF")
	if model == "" {
		t.Skip("PIEDPEER_TEST_GGUF not set; skipping real llama-server test")
	}
	l := &Llama{ModelPath: model, Alias: "test-model", Parallel: 1}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	if err := l.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer l.Stop()
	for i := 1; i <= 230; i++ {
		resp, err := l.Do(ctx, ChatCompletions, []byte(`{"model":"x","max_tokens":1,"messages":[{"role":"user","content":"hi"}]}`))
		if err != nil {
			t.Fatalf("request %d: %v", i, err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.Status != 200 {
			t.Fatalf("request %d: status %d", i, resp.Status)
		}
	}
}
