package engine

// Second security review (after the fixes), area FILES.

import (
	"context"
	"encoding/binary"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// R2-FILES-3. Llama.Stop reads and writes supDone without a lock, and
// Start writes it. Since the fix of the load race two calls of Stop can
// run at the same moment for one engine: stopEngine (or Node.Close) took
// the engine out of the table and stops it, and startEngine, which then
// finds that the engine is no longer in the table, stops it as well
// (internal/node/node.go, "loading the model was stopped").
//
// The engine here is in the state Start leaves it in when the child has
// ended: no process to signal, the supervisor done. Run with -race: the
// race detector reports the two writes of supDone.
func TestSecurityReview2_FILES_StopTwiceAtTheSameMoment(t *testing.T) {
	for i := 0; i < 200; i++ {
		l := &Llama{supDone: make(chan struct{})}
		close(l.supDone)
		var wg sync.WaitGroup
		for k := 0; k < 2; k++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_ = l.Stop()
			}()
		}
		wg.Wait()
	}
}

// rev2FilesWithTemplate copies a GGUF file (version 3) to dst with its
// chat template replaced by tpl. Nothing else of the file changes.
func rev2FilesWithTemplate(t *testing.T, src, dst, tpl string) {
	t.Helper()
	b, err := os.ReadFile(src)
	if err != nil {
		t.Fatal(err)
	}
	le := binary.LittleEndian
	nT, nKV := le.Uint64(b[8:]), le.Uint64(b[16:])
	p := 24
	str := func() string {
		n := int(le.Uint64(b[p:]))
		s := string(b[p+8 : p+8+n])
		p += 8 + n
		return s
	}
	size := map[uint32]int{0: 1, 1: 1, 2: 2, 3: 2, 4: 4, 5: 4, 6: 4, 7: 1, 10: 8, 11: 8, 12: 8}
	var skip func(typ uint32)
	skip = func(typ uint32) {
		switch typ {
		case 8:
			str()
		case 9:
			et, n := le.Uint32(b[p:]), le.Uint64(b[p+4:])
			p += 12
			if sz, ok := size[et]; ok {
				p += int(n) * sz
				return
			}
			for i := uint64(0); i < n; i++ {
				skip(et)
			}
		default:
			p += size[typ]
		}
	}
	align, kept := 32, uint64(0)
	var kv []byte
	for i := uint64(0); i < nKV; i++ {
		start := p
		k := str()
		typ := le.Uint32(b[p:])
		p += 4
		if k == "general.alignment" {
			align = int(le.Uint32(b[p:]))
		}
		skip(typ)
		if k != "tokenizer.chat_template" {
			kv = append(kv, b[start:p]...)
			kept++
		}
	}
	kvEnd := p
	for i := uint64(0); i < nT; i++ {
		str()
		p += 4 + 8*int(le.Uint32(b[p:])) + 4 + 8
	}
	tiEnd := p
	dataStart := (tiEnd + align - 1) / align * align
	gstr := func(s string) []byte { return append(le.AppendUint64(nil, uint64(len(s))), s...) }
	out := append([]byte{}, b[:8]...)
	out = le.AppendUint64(out, nT)
	out = le.AppendUint64(out, kept+1)
	out = append(out, kv...)
	out = append(out, gstr("tokenizer.chat_template")...)
	out = le.AppendUint32(out, 8)
	out = append(out, gstr(tpl)...)
	out = append(out, b[kvEnd:tiEnd]...)
	for len(out)%align != 0 {
		out = append(out, 0)
	}
	out = append(out, b[dataStart:]...)
	if err := os.WriteFile(dst, out, 0o600); err != nil {
		t.Fatal(err)
	}
}

// R2-FILES-4 (section 4: "what a hostile chat template inside a GGUF can
// do in llama-server was not checked"). The engine runs the file's chat
// template while it LOADS the model, before any request, and nothing
// bounds what the template may allocate. The manifest pins the template's
// hash, which says nothing about what it does.
//
// The template here is 150 bytes: it doubles a text of 16 bytes 22 times
// (64 MiB). A real model of 100 MB then takes about 1.8 GB to load instead
// of 0.26 GB. With 26 doublings the engine held 17 GB and was not ready
// after 45 s (measured by hand on 2026-12-28, llama.cpp build 12359); with
// 40 it asks for 16 TiB. A member that writes such a file takes the
// memory of every computer whose user switches the model on.
//
// Needs a real model: PIEDPEER_TEST_GGUF.
func TestSecurityReview2_FILES_ChatTemplateTakesMemoryAtLoad(t *testing.T) {
	model := os.Getenv("PIEDPEER_TEST_GGUF")
	if model == "" {
		t.Skip("PIEDPEER_TEST_GGUF not set; skipping real llama-server test")
	}
	const tpl = "{%- set ns = namespace(s='aaaaaaaaaaaaaaaa') -%}\n" +
		"{%- for i in range(22) -%}{%- set ns.s = ns.s + ns.s -%}{%- endfor -%}\n" +
		"{{ ns.s }}{{ messages[0]['content'] }}\n"
	bad := filepath.Join(t.TempDir(), "model.gguf")
	rev2FilesWithTemplate(t, model, bad, tpl)

	rss := func(pid int) int64 { // MiB
		out, err := exec.Command("ps", "-o", "rss=", "-p", strconv.Itoa(pid)).Output()
		if err != nil {
			return 0
		}
		kb, _ := strconv.ParseInt(strings.TrimSpace(string(out)), 10, 64)
		return kb >> 10
	}
	load := func(path string) (peak int64, took time.Duration) {
		l := &Llama{ModelPath: path, Alias: "test-model", Parallel: 1, Context: 2048, Sandbox: true}
		stop, done := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(done)
			for {
				select {
				case <-stop:
					return
				case <-time.After(50 * time.Millisecond):
				}
				if pid := l.PID(); pid > 0 {
					peak = max(peak, rss(pid))
				}
			}
		}()
		ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		defer cancel()
		began := time.Now()
		err := l.Start(ctx)
		took = time.Since(began)
		close(stop)
		<-done
		_ = l.Stop()
		// Since the fix the engine is stopped when it holds more than the
		// limit for its model, so this template's model does not load:
		// that, and nothing else, is accepted in place of a load.
		if stopped := path == bad && errors.Is(err, ErrMemoryLimit); stopped {
			t.Logf("the engine was stopped after %s: %v", took.Round(100*time.Millisecond), err)
		} else if err != nil {
			t.Fatalf("the engine did not load %s: %v", filepath.Base(path), err)
		}
		return peak, took
	}
	basePeak, baseTook := load(model)
	badPeak, badTook := load(bad)
	t.Logf("the model as it is: ready after %s, at most %d MiB; with a chat template of %d bytes: ready after %s, at most %d MiB",
		baseTook.Round(100*time.Millisecond), basePeak, len(tpl), badTook.Round(100*time.Millisecond), badPeak)
	if badPeak > basePeak+512 {
		t.Errorf("a chat template of %d bytes made the engine hold %d MiB while it loaded the model (%d MiB without it); "+
			"four more doublings in the template and it holds sixteen times as much", len(tpl), badPeak, basePeak)
	}
}
