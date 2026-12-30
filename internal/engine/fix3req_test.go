package engine

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"
)

// Start wrote the engine's version without the lock while Capabilities
// read it without one. A node asks a loaded or loading engine for its
// capabilities from other goroutines (Caps for a member, the model list
// of the local API) while Start runs again after a stop. Run with -race:
// the engine here is a script that gives a version and then exits, so
// Start goes as far as the write and fails.
func TestFix3ReqLlamaVersionUnderTheLock(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("needs a shell script as the engine")
	}
	bin := filepath.Join(t.TempDir(), "llama-server")
	if err := os.WriteFile(bin, []byte("#!/bin/sh\nif [ \"$1\" = \"--version\" ]; then echo 'version: 12359 (build 12359)'; fi\nexit 0\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	l := &Llama{Binary: bin, ModelPath: filepath.Join(t.TempDir(), "m.gguf"), Alias: "x", StartTimeout: 5 * time.Second}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				_ = l.Capabilities()
			}
		}
	}()
	for i := 0; i < 3; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		if err := l.Start(ctx); err == nil {
			t.Fatal("an engine that exits at once has started")
		}
		cancel()
	}
	close(stop)
	wg.Wait()
	if v := l.Capabilities().Version; v != "12359-b12359" {
		t.Fatalf("version %q", v)
	}
}
