package testutil

import (
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// FakeEngineEnv names the variable that makes a test binary act as a
// stand-in for llama-server (FakeEngine). Its value is a directory.
const FakeEngineEnv = "PIEDPEER_TEST_FAKE_ENGINE"

var fakeEngineHeld [][]byte

func fakeEngineGrow() {
	for i := 0; i < 64; i++ { // 1 GiB in steps of 16 MiB, every page written
		b := make([]byte, 16<<20)
		for k := 0; k < len(b); k += 4096 {
			b[k] = 1
		}
		fakeEngineHeld = append(fakeEngineHeld, b)
		time.Sleep(20 * time.Millisecond)
	}
}

// FakeEngine is called from the init of a test package. It returns at
// once unless FakeEngineEnv is set; then the process is a stand-in for
// llama-server, so that the engine's memory limit can be tested without a
// model, on every OS and under the race detector, with the test binary
// itself as the engine's program. It answers /health and chat requests,
// and takes 1 GiB of memory when it is told to:
//   - while it "loads", if the directory holds a file "grow-at-load";
//   - at a request whose body holds "boom" (after 1 s if it also holds
//     "wait", after 12 s if it holds "late"), whether or not the requester
//     is still there.
//
// A request whose body holds "hang" is not answered until the requester
// goes away.
func FakeEngine() {
	dir := os.Getenv(FakeEngineEnv)
	if dir == "" {
		return
	}
	port := ""
	for i, a := range os.Args {
		if a == "--version" {
			fmt.Println("version: 0 (build 1, commit fake)")
			os.Exit(0)
		}
		if a == "--port" && i+1 < len(os.Args) {
			port = os.Args[i+1]
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "grow-at-load")); err == nil {
		fakeEngineGrow()
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(`{"status":"ok"}`)) })
	mux.HandleFunc("/v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if strings.Contains(string(b), "hang") { // a long request: until the requester goes away
			select {
			case <-r.Context().Done():
			case <-time.After(2 * time.Minute):
			}
		}
		if strings.Contains(string(b), "late") { // long after the request began
			time.Sleep(12 * time.Second)
		}
		if strings.Contains(string(b), "wait") { // the work goes on when the requester has gone
			time.Sleep(time.Second)
		}
		if strings.Contains(string(b), "boom") {
			fakeEngineGrow()
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`))
	})
	_ = http.ListenAndServe("127.0.0.1:"+port, mux)
	os.Exit(1)
}
