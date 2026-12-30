package api

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Left over from the second review: nothing but the number of connections
// (128) bounded the requests that programs of this computer without a
// credential had running or waiting on the engine: 128 were seen in flight
// on 2 slots. Now such a caller is refused with 429 when the engine has
// its slots (2) plus limits.queue_length (8) requests of the local API. A
// caller with the admin token is served all the same, and so is the next
// caller without one when there is room again.
func TestFix3ReqCallersWithoutACredentialDoNotFillTheEngine(t *testing.T) {
	s, n, fake := startNode(t, nil)
	fake.TokenDelay = 100 * time.Millisecond // 2 s for a request of 20 tokens
	const bound, callers = 2 + 8, 40
	const body = `{"model":"tiny","max_tokens":20,"messages":[{"role":"user","content":"hi"}]}`
	id, err := n.Store.ResolveAlias("tiny")
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: time.Minute}
	ask := func(token string) (int, string) {
		req, _ := http.NewRequest("POST", "http://"+s.Addr()+"/v1/chat/completions", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		resp, err := client.Do(req)
		if err != nil {
			return 0, err.Error()
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	var served, refused, other, peak atomic.Int64
	stop := make(chan struct{})
	watched := make(chan struct{})
	go func() {
		defer close(watched)
		for {
			if local, _ := n.Limits.Active(id); int64(local) > peak.Load() {
				peak.Store(int64(local))
			}
			select {
			case <-stop:
				return
			case <-time.After(time.Millisecond):
			}
		}
	}()
	var wg sync.WaitGroup
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			switch status, answer := ask(""); {
			case status == 200:
				served.Add(1)
			case status == 429 && strings.Contains(answer, "local_queue_full"):
				refused.Add(1)
			default:
				other.Add(1)
				t.Errorf("a caller got %d: %.200s", status, answer)
			}
		}()
	}
	// While the engine is full for callers without a credential, the
	// owner's own program is served.
	deadline := time.Now().Add(10 * time.Second)
	for refused.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("no caller was refused")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if status, answer := ask(s.adminToken); status != 200 {
		t.Fatalf("a caller with the admin token got %d: %.200s", status, answer)
	}
	wg.Wait()
	close(stop)
	<-watched
	if served.Load() > bound || served.Load()+refused.Load() != callers || peak.Load() > bound+1 {
		t.Fatalf("of %d callers without a credential %d were served and %d refused; at most %d requests of the local API were on the engine at once (bound %d, and one with the admin token)",
			callers, served.Load(), refused.Load(), peak.Load(), bound)
	}
	if served.Load() == 0 {
		t.Fatal("no caller without a credential was served")
	}
	if status, answer := ask(""); status != 200 {
		t.Fatalf("with room again, a caller without a credential got %d: %.200s", status, answer)
	}
}

// A request counts as many as the tasks it gives the engine: several
// answers ("n"), several prompts, several inputs. A caller without a
// credential is refused with 400 when one request alone is more than the
// bound (10 here), and with 429 when it does not fit beside what is
// there; with the admin token the same requests are served.
func TestFix3ReqARequestWithoutACredentialIsWeighed(t *testing.T) {
	s, n, fake := startNode(t, nil)
	id, err := n.Store.ResolveAlias("tiny")
	if err != nil {
		t.Fatal(err)
	}
	ask := func(path, body, token string) (int, string) {
		hdr := map[string]string{}
		if token != "" {
			hdr["Authorization"] = "Bearer " + token
		}
		resp, answer := do(t, s, "POST", path, body, hdr)
		return resp.StatusCode, answer
	}
	many := func(k int) string {
		items := make([]string, k)
		for i := range items {
			items[i] = "one text"
		}
		b, _ := json.Marshal(items)
		return string(b)
	}
	for _, c := range []struct{ name, path, body string }{
		{"n of 64", "/v1/chat/completions", `{"model":"tiny","max_tokens":2,"n":64,"messages":[{"role":"user","content":"hi"}]}`},
		{"n_cmpl of 64", "/v1/chat/completions", `{"model":"tiny","max_tokens":2,"n_cmpl":64,"messages":[{"role":"user","content":"hi"}]}`},
		{"64 prompts", "/v1/completions", `{"model":"tiny","max_tokens":2,"prompt":` + many(64) + `}`},
		{"8 prompts, 2 answers each", "/v1/completions", `{"model":"tiny","max_tokens":2,"n":2,"prompt":` + many(8) + `}`},
		{"64 inputs", "/v1/embeddings", `{"model":"tiny","input":` + many(64) + `}`},
		{"64 inputs under the engine's other name", "/v1/embeddings", `{"model":"tiny","content":` + many(64) + `}`},
		{"one input and 64 under the other name", "/v1/embeddings", `{"model":"tiny","input":"a","content":` + many(64) + `}`},
		{"best_of of 64", "/v1/completions", `{"model":"tiny","max_tokens":2,"prompt":"hi","best_of":64}`},
		{"n_choices of 64", "/v1/chat/completions", `{"model":"tiny","max_tokens":2,"n_choices":64,"messages":[{"role":"user","content":"hi"}]}`},
	} {
		if status, answer := ask(c.path, c.body, ""); status != 400 || !strings.Contains(answer, "local_request_too_wide") {
			t.Errorf("%s, without a credential: %d %.200s", c.name, status, answer)
		}
		if status, answer := ask(c.path, c.body, s.adminToken); status != 200 {
			t.Errorf("%s, with the admin token: %d %.200s", c.name, status, answer)
		}
	}
	// A count that is not a whole number from 1 is refused, not counted
	// as one: an engine may read it as more (llama-server takes 2.5 as 2).
	// With the admin token the body is the owner's and goes on as it is.
	for _, count := range []string{`"64"`, `2.5`, `true`, `[64]`, `0`, `-1`, `{}`} {
		for _, field := range []string{"n", "n_cmpl", "best_of", "n_choices"} {
			body := `{"model":"tiny","max_tokens":2,"` + field + `":` + count + `,"messages":[{"role":"user","content":"hi"}]}`
			if status, answer := ask("/v1/chat/completions", body, ""); status != 400 || !strings.Contains(answer, "must be a whole number from 1") {
				t.Errorf("%s of %s, without a credential: %d %.200s", field, count, status, answer)
			}
			if status, answer := ask("/v1/chat/completions", body, s.adminToken); status != 200 {
				t.Errorf("%s of %s, with the admin token: %d %.200s", field, count, status, answer)
			}
		}
	}
	// An ordinary client without a credential is served as before, with
	// what it sends beyond the fields this node knows, and streams.
	stream := `{"model":"tiny","max_tokens":3,"stream":true,"stream_options":{"include_usage":true},"n":1,"temperature":0.2,"top_k":40,` +
		`"user":"u","tools":[],"response_format":{"type":"text"},"messages":[{"role":"user","content":"hi"}]}`
	if status, answer := ask("/v1/chat/completions", stream, ""); status != 200 || !strings.Contains(answer, "data: [DONE]") || !strings.Contains(answer, "tok2") {
		t.Errorf("an ordinary streamed request without a credential: %d %.300s", status, answer)
	}
	// What fits is served: one request, a few answers, a prompt given as
	// tokens (an array of numbers is one prompt), ten inputs.
	for _, c := range []struct{ name, path, body string }{
		{"an ordinary request", "/v1/chat/completions", chatReq},
		{"n of 10", "/v1/chat/completions", `{"model":"tiny","max_tokens":2,"n":10,"messages":[{"role":"user","content":"hi"}]}`},
		{"n of null", "/v1/chat/completions", `{"model":"tiny","max_tokens":2,"n":null,"messages":[{"role":"user","content":"hi"}]}`},
		{"n of 2.0", "/v1/chat/completions", `{"model":"tiny","max_tokens":2,"n":2.0,"messages":[{"role":"user","content":"hi"}]}`},
		{"a prompt of 64 tokens", "/v1/completions", `{"model":"tiny","max_tokens":2,"prompt":[` + strings.TrimSuffix(strings.Repeat("7,", 64), ",") + `]}`},
		{"10 inputs", "/v1/embeddings", `{"model":"tiny","input":` + many(10) + `}`},
	} {
		if status, answer := ask(c.path, c.body, ""); status != 200 {
			t.Errorf("%s, without a credential: %d %.200s", c.name, status, answer)
		}
	}
	// Beside what is there: two requests of 4 answers run (2 s each);
	// a third of 4 does not fit in 10, one of 2 does.
	fake.TokenDelay = 100 * time.Millisecond
	const four = `{"model":"tiny","max_tokens":20,"n":4,"messages":[{"role":"user","content":"hi"}]}`
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if status, answer := ask("/v1/chat/completions", four, ""); status != 200 {
				t.Errorf("a request of 4 answers: %d %.200s", status, answer)
			}
		}()
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		if local, _ := n.Limits.Active(id); local == 8 {
			break
		} else if time.Now().After(deadline) {
			t.Fatalf("two requests of 4 answers count as %d, want 8", local)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if status, answer := ask("/v1/chat/completions", four, ""); status != 429 || !strings.Contains(answer, "local_queue_full") {
		t.Errorf("a third request of 4 answers beside 8 of 10: %d %.200s", status, answer)
	}
	if status, answer := ask("/v1/chat/completions", `{"model":"tiny","max_tokens":2,"n":2,"messages":[{"role":"user","content":"hi"}]}`, ""); status != 200 {
		t.Errorf("a request of 2 answers beside 8 of 10: %d %.200s", status, answer)
	}
	wg.Wait()
	if local, _ := n.Limits.Active(id); local != 0 {
		t.Fatalf("%d counted when all have ended", local)
	}
}
